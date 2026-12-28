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
//!
//! A fork child, such as a background save or a Lua debugger session, may inherit that mutex
//! locked by a thread that does not exist there, and POSIX allows it no `pthread_mutex_unlock`.
//! It switches to an unlocked copy taken just before the fork instead, which it can read and
//! change like the rest of its private memory.

use std::{
    collections::{HashMap, hash_map::Entry},
    ffi::c_void,
    ptr,
    sync::{
        Mutex, MutexGuard, Once, PoisonError,
        atomic::{AtomicPtr, Ordering},
    },
};

/// The value C registers for a spec id: its `RefManager *`, which Rust never dereferences.
#[derive(Clone, Copy)]
struct SpecRef(*mut c_void);

// SAFETY: Rust only stores the pointer and hands it back. C owns the referent and decides on
// which thread it is used.
unsafe impl Send for SpecRef {}

type Registry = HashMap<u64, SpecRef>;

/// The registry this process uses: allocated by [`active`] on first use, and replaced by
/// [`FORK_COPY`] in a fork child. Never freed, since a fork child may inherit it locked.
static ACTIVE: AtomicPtr<Mutex<Registry>> = AtomicPtr::new(ptr::null_mut());

/// The copy the next fork child switches to, owned by the parent between [`copy_before_fork`]
/// and [`free_copy_in_parent`].
static FORK_COPY: AtomicPtr<Mutex<Registry>> = AtomicPtr::new(ptr::null_mut());

static INIT: Once = Once::new();

fn active() -> &'static Mutex<Registry> {
    let mut registry = ACTIVE.load(Ordering::Acquire);
    // Skipping `INIT` once `ACTIVE` is set keeps a child forked mid-initialization from waiting
    // on a `Once` whose initializing thread it does not have.
    if registry.is_null() {
        INIT.call_once(|| {
            ACTIVE.store(Box::into_raw(Box::default()), Ordering::Release);
            // SAFETY: the handlers are plain functions that live for the whole process.
            let rc = unsafe {
                libc::pthread_atfork(
                    Some(copy_before_fork),
                    Some(free_copy_in_parent),
                    Some(switch_to_copy_in_child),
                )
            };
            // Without the handlers a fork child could block forever on a mutex it inherited locked.
            assert_eq!(rc, 0, "pthread_atfork failed");
        });
        registry = ACTIVE.load(Ordering::Acquire);
    }
    // SAFETY: `ACTIVE` only ever holds leaked, never-freed boxes, and `INIT` set it.
    unsafe { &*registry }
}

fn lock() -> MutexGuard<'static, Registry> {
    active().lock().unwrap_or_else(PoisonError::into_inner)
}

/// Only the main thread creates and drops indexes, and it is the thread that forks, so the
/// copy matches the C-side state the child inherits.
extern "C" fn copy_before_fork() {
    let copy = Box::new(Mutex::new(lock().clone()));
    FORK_COPY.store(Box::into_raw(copy), Ordering::Release);
}

extern "C" fn free_copy_in_parent() {
    let copy = FORK_COPY.swap(ptr::null_mut(), Ordering::AcqRel);
    if !copy.is_null() {
        // SAFETY: `copy` came from `Box::into_raw` in `copy_before_fork`, and the swap made this
        // the only owner left in this process.
        drop(unsafe { Box::from_raw(copy) });
    }
}

/// Runs in the child of a multithreaded fork, so it only touches atomics. The registry it
/// leaves behind may be locked and is never used again.
extern "C" fn switch_to_copy_in_child() {
    let copy = FORK_COPY.swap(ptr::null_mut(), Ordering::AcqRel);
    if !copy.is_null() {
        ACTIVE.store(copy, Ordering::Release);
    }
}

/// Register `spec_ref` under `spec_id`.
///
/// Returns `false`, and leaves the registry unchanged, if `spec_id` is already registered.
#[unsafe(no_mangle)]
pub extern "C" fn SpecIdRegistry_Insert(spec_id: u64, spec_ref: *mut c_void) -> bool {
    match lock().entry(spec_id) {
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
    lock().remove(&spec_id);
}

/// The value registered under `spec_id`, or null if there is none.
///
/// The registry does not keep the referent alive: a caller on a thread other than the one that
/// unregisters specs must not use it.
#[unsafe(no_mangle)]
pub extern "C" fn SpecIdRegistry_Get(spec_id: u64) -> *mut c_void {
    lock()
        .get(&spec_id)
        .map_or(ptr::null_mut(), |spec_ref| spec_ref.0)
}

/// Whether `spec_id` is registered.
#[unsafe(no_mangle)]
pub extern "C" fn SpecIdRegistry_Contains(spec_id: u64) -> bool {
    lock().contains_key(&spec_id)
}

#[cfg(test)]
mod tests {
    use std::{
        sync::atomic::AtomicBool,
        thread,
        time::{Duration, Instant},
    };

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

    /// Waits for `pid` to exit and returns its exit status, killing it if `deadline` passes.
    fn wait_for_exit(pid: libc::pid_t, deadline: Duration) -> i32 {
        let start = Instant::now();
        let mut status = 0;
        loop {
            // SAFETY: `pid` is our own child and `status` is a valid out-pointer.
            let reaped = unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) };
            assert!(reaped >= 0, "waitpid failed");
            if reaped == pid {
                assert!(libc::WIFEXITED(status), "child did not exit normally");
                return libc::WEXITSTATUS(status);
            }
            if start.elapsed() > deadline {
                // SAFETY: as above; the child is ours and still running.
                unsafe { libc::kill(pid, libc::SIGKILL) };
                // SAFETY: as above.
                unsafe { libc::waitpid(pid, &mut status, 0) };
                panic!("fork child still running after {deadline:?}");
            }
            thread::sleep(Duration::from_millis(10));
        }
    }

    static HOLD_LOCK_AT_FORK: AtomicBool = AtomicBool::new(false);
    static LOCK_HELD: AtomicBool = AtomicBool::new(false);

    /// Runs after the registry's own prepare handler has taken its copy, so the child inherits
    /// the original registry locked by the holder thread, which does not exist there.
    extern "C" fn hold_lock_before_fork() {
        HOLD_LOCK_AT_FORK.store(true, Ordering::Release);
        while !LOCK_HELD.load(Ordering::Acquire) {
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri does not support fork")]
    fn lookups_complete_in_both_processes_when_forking_while_another_thread_holds_the_lock() {
        // Prepare handlers run in reverse registration order, so registering this one before the
        // registry's (on its first use, below) makes it run after them. That needs a fresh
        // process, which nextest gives each test.
        // SAFETY: the handler is a plain function that lives for the whole process.
        let rc = unsafe { libc::pthread_atfork(Some(hold_lock_before_fork), None, None) };
        assert_eq!(rc, 0);
        let mut value = 0u8;
        let spec_ref = (&raw mut value).cast::<c_void>();
        assert!(SpecIdRegistry_Insert(401, spec_ref));

        let holder = thread::spawn(|| {
            while !HOLD_LOCK_AT_FORK.load(Ordering::Acquire) {
                thread::sleep(Duration::from_millis(1));
            }
            let _guard = lock();
            LOCK_HELD.store(true, Ordering::Release);
            thread::sleep(Duration::from_millis(100));
        });

        // SAFETY: the child only reads the registry and calls `_exit`.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "fork failed");
        if pid == 0 {
            let found = SpecIdRegistry_Contains(401) && SpecIdRegistry_Get(401) == spec_ref;
            // SAFETY: `_exit` skips the test harness's atexit work, which a fork child must not run.
            unsafe { libc::_exit(if found { 0 } else { 1 }) };
        }

        assert_eq!(wait_for_exit(pid, Duration::from_secs(5)), 0);
        holder.join().unwrap();
        assert_eq!(SpecIdRegistry_Get(401), spec_ref);
        SpecIdRegistry_Remove(401);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri does not support fork")]
    fn a_fork_child_changes_only_its_own_copy() {
        let (mut kept, mut added) = (0u8, 0u8);
        let kept_ref = (&raw mut kept).cast::<c_void>();
        let added_ref = (&raw mut added).cast::<c_void>();
        assert!(SpecIdRegistry_Insert(501, kept_ref));

        // SAFETY: the child only uses the registry and calls `_exit`.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "fork failed");
        if pid == 0 {
            SpecIdRegistry_Remove(501);
            let changed = !SpecIdRegistry_Contains(501)
                && SpecIdRegistry_Insert(502, added_ref)
                && SpecIdRegistry_Get(502) == added_ref;
            // SAFETY: `_exit` skips the test harness's atexit work, which a fork child must not run.
            unsafe { libc::_exit(if changed { 0 } else { 1 }) };
        }

        assert_eq!(wait_for_exit(pid, Duration::from_secs(5)), 0);
        assert_eq!(SpecIdRegistry_Get(501), kept_ref);
        assert!(!SpecIdRegistry_Contains(502));
        SpecIdRegistry_Remove(501);
    }
}
