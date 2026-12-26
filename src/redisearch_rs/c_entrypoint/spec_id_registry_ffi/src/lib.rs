/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The registry of indexes by spec id, safe to read from any thread.
//!
//! Key-metadata callbacks look indexes up from server I/O threads while the main thread creates
//! and drops them, so every access goes through one mutex.

use std::{
    cell::RefCell,
    collections::{BTreeMap, btree_map::Entry},
    ffi::c_void,
    sync::{Mutex, MutexGuard, Once, PoisonError},
};

/// The value C registers for a spec id: its `RefManager *`, which Rust never dereferences.
struct SpecRef(*mut c_void);

// SAFETY: Rust only stores the pointer and hands it back. C owns the referent and decides on
// which thread it is used.
unsafe impl Send for SpecRef {}

type Registry = BTreeMap<u64, SpecRef>;

static REGISTRY: Mutex<Registry> = Mutex::new(BTreeMap::new());
static FORK_HANDLERS: Once = Once::new();

thread_local! {
    /// The lock taken by [`lock_before_fork`], released by [`unlock_after_fork`]. All three fork
    /// handlers run on the forking thread.
    static HELD_ACROSS_FORK: RefCell<Option<MutexGuard<'static, Registry>>> =
        const { RefCell::new(None) };
}

fn lock() -> MutexGuard<'static, Registry> {
    REGISTRY.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A fork child, such as a background save, can read the registry. Holding the lock across the
/// fork keeps the child from inheriting it locked by a thread that does not exist there.
extern "C" fn lock_before_fork() {
    HELD_ACROSS_FORK.with(|held| *held.borrow_mut() = Some(lock()));
}

extern "C" fn unlock_after_fork() {
    HELD_ACROSS_FORK.with(|held| drop(held.borrow_mut().take()));
}

fn registry() -> MutexGuard<'static, Registry> {
    FORK_HANDLERS.call_once(|| {
        // SAFETY: the handlers are plain functions that live for the whole process.
        let rc = unsafe {
            libc::pthread_atfork(
                Some(lock_before_fork),
                Some(unlock_after_fork),
                Some(unlock_after_fork),
            )
        };
        assert_eq!(rc, 0, "pthread_atfork failed");
    });
    lock()
}

/// Register `spec_ref` under `spec_id`.
///
/// Returns `false`, and leaves the registry unchanged, if `spec_id` is already registered.
#[unsafe(no_mangle)]
pub extern "C" fn SpecIdRegistry_Insert(spec_id: u64, spec_ref: *mut c_void) -> bool {
    match registry().entry(spec_id) {
        Entry::Vacant(entry) => {
            entry.insert(SpecRef(spec_ref));
            true
        }
        Entry::Occupied(_) => false,
    }
}

/// Unregister `spec_id`. A no-op if it is not registered.
#[unsafe(no_mangle)]
pub extern "C" fn SpecIdRegistry_Remove(spec_id: u64) {
    registry().remove(&spec_id);
}

/// The value registered under `spec_id`, or null if there is none.
///
/// The registry does not keep the referent alive: a caller on a thread other than the one that
/// unregisters specs must not use it.
#[unsafe(no_mangle)]
pub extern "C" fn SpecIdRegistry_Get(spec_id: u64) -> *mut c_void {
    registry()
        .get(&spec_id)
        .map_or(std::ptr::null_mut(), |spec_ref| spec_ref.0)
}

/// Whether `spec_id` is registered.
#[unsafe(no_mangle)]
pub extern "C" fn SpecIdRegistry_Contains(spec_id: u64) -> bool {
    registry().contains_key(&spec_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    // The registry is process-wide and tests run in parallel, so each test uses its own ids.

    #[test]
    fn insert_then_get_returns_the_registered_value() {
        let mut value = 0u8;
        let spec_ref = (&raw mut value).cast::<c_void>();

        assert!(SpecIdRegistry_Insert(101, spec_ref));

        assert!(SpecIdRegistry_Contains(101));
        assert_eq!(SpecIdRegistry_Get(101), spec_ref);
        SpecIdRegistry_Remove(101);
    }

    #[test]
    fn insert_of_a_registered_id_keeps_the_first_value() {
        let (mut first, mut second) = (0u8, 0u8);
        let first_ref = (&raw mut first).cast::<c_void>();

        assert!(SpecIdRegistry_Insert(201, first_ref));
        assert!(!SpecIdRegistry_Insert(201, (&raw mut second).cast()));

        assert_eq!(SpecIdRegistry_Get(201), first_ref);
        SpecIdRegistry_Remove(201);
    }

    #[test]
    fn remove_unregisters_the_id() {
        let mut value = 0u8;
        assert!(SpecIdRegistry_Insert(301, (&raw mut value).cast()));

        SpecIdRegistry_Remove(301);

        assert!(!SpecIdRegistry_Contains(301));
        assert!(SpecIdRegistry_Get(301).is_null());
        // Removing an unregistered id is a no-op.
        SpecIdRegistry_Remove(301);
    }
}
