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
//! and drops them, so every access in the server process goes through one mutex.
//!
//! A fork child, such as a background save, also reads the registry, but may inherit the mutex
//! locked by a thread that does not exist there, and POSIX allows it no `pthread_mutex_unlock`.
//! It reads a copy taken just before the fork instead, without locking.

use std::{
    collections::{HashMap, hash_map::Entry},
    ffi::c_void,
    ptr,
    sync::{
        LazyLock, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, AtomicPtr, Ordering},
    },
};

/// The value C registers for a spec id: its `RefManager *`, which Rust never dereferences.
#[derive(Clone, Copy)]
struct SpecRef(*mut c_void);

// SAFETY: Rust only stores the pointer and hands it back. C owns the referent and decides on
// which thread it is used.
unsafe impl Send for SpecRef {}

type Registry = HashMap<u64, SpecRef>;

static REGISTRY: LazyLock<Mutex<Registry>> = LazyLock::new(|| {
    // SAFETY: the handlers are plain functions that live for the whole process.
    let rc = unsafe {
        libc::pthread_atfork(
            Some(copy_before_fork),
            Some(free_copy_in_parent),
            Some(enter_fork_child),
        )
    };
    // Without the handlers a fork child could block forever on a mutex it inherited locked.
    assert_eq!(rc, 0, "pthread_atfork failed");
    Mutex::new(HashMap::new())
});

/// The copy a fork child reads, owned by the parent between [`copy_before_fork`] and
/// [`free_copy_in_parent`]. The child's image of it is never freed.
static FORK_COPY: AtomicPtr<Registry> = AtomicPtr::new(ptr::null_mut());

/// Set in a fork child, where every read goes to [`FORK_COPY`].
static IN_FORK_CHILD: AtomicBool = AtomicBool::new(false);

fn lock() -> MutexGuard<'static, Registry> {
    REGISTRY.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Only the main thread creates and drops indexes, and it is the thread that forks, so the
/// copy matches the C-side state the child inherits.
extern "C" fn copy_before_fork() {
    // A child that forks again hands its own copy down unchanged.
    if IN_FORK_CHILD.load(Ordering::Acquire) {
        return;
    }
    let copy = Box::into_raw(Box::new(lock().clone()));
    FORK_COPY.store(copy, Ordering::Release);
}

extern "C" fn free_copy_in_parent() {
    if IN_FORK_CHILD.load(Ordering::Acquire) {
        return;
    }
    let copy = FORK_COPY.swap(ptr::null_mut(), Ordering::AcqRel);
    if !copy.is_null() {
        // SAFETY: `copy` came from `Box::into_raw` in `copy_before_fork`, and the swap made this
        // the only owner left in this process.
        drop(unsafe { Box::from_raw(copy) });
    }
}

/// Runs in the child of a multithreaded fork, so it only stores to an atomic.
extern "C" fn enter_fork_child() {
    IN_FORK_CHILD.store(true, Ordering::Release);
}

fn read<R>(f: impl FnOnce(&Registry) -> R) -> R {
    if IN_FORK_CHILD.load(Ordering::Acquire) {
        let copy = FORK_COPY.load(Ordering::Acquire);
        // SAFETY: the child handler only runs after `copy_before_fork` stored a live copy, and
        // nothing in the child frees or mutates it.
        return f(unsafe { &*copy });
    }
    f(&lock())
}

fn write<R>(f: impl FnOnce(&mut Registry) -> R) -> R {
    assert!(
        !IN_FORK_CHILD.load(Ordering::Acquire),
        "a fork child must not change the spec-id registry"
    );
    f(&mut lock())
}

/// Register `spec_ref` under `spec_id`.
///
/// Returns `false`, and leaves the registry unchanged, if `spec_id` is already registered.
#[unsafe(no_mangle)]
pub extern "C" fn SpecIdRegistry_Insert(spec_id: u64, spec_ref: *mut c_void) -> bool {
    write(|registry| match registry.entry(spec_id) {
        Entry::Vacant(entry) => {
            entry.insert(SpecRef(spec_ref));
            true
        }
        Entry::Occupied(_) => false,
    })
}

/// Unregister `spec_id`. A no-op if it is not registered.
#[unsafe(no_mangle)]
pub extern "C" fn SpecIdRegistry_Remove(spec_id: u64) {
    write(|registry| registry.remove(&spec_id));
}

/// The value registered under `spec_id`, or null if there is none.
///
/// The registry does not keep the referent alive: a caller on a thread other than the one that
/// unregisters specs must not use it.
#[unsafe(no_mangle)]
pub extern "C" fn SpecIdRegistry_Get(spec_id: u64) -> *mut c_void {
    read(|registry| {
        registry
            .get(&spec_id)
            .map_or(ptr::null_mut(), |spec_ref| spec_ref.0)
    })
}

/// Whether `spec_id` is registered.
#[unsafe(no_mangle)]
pub extern "C" fn SpecIdRegistry_Contains(spec_id: u64) -> bool {
    read(|registry| registry.contains_key(&spec_id))
}

#[cfg(test)]
mod tests {
    use std::{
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
                unsafe {
                    libc::kill(pid, libc::SIGKILL);
                    libc::waitpid(pid, &mut status, 0);
                }
                panic!("fork child still running after {deadline:?}");
            }
            thread::sleep(Duration::from_millis(10));
        }
    }

    static HOLD_LOCK_AT_FORK: AtomicBool = AtomicBool::new(false);
    static LOCK_HELD: AtomicBool = AtomicBool::new(false);

    /// Runs after the registry's own prepare handler has taken its copy, so the child inherits
    /// the lock held by the holder thread, which does not exist there.
    extern "C" fn hold_lock_before_fork() {
        HOLD_LOCK_AT_FORK.store(true, Ordering::Release);
        while !LOCK_HELD.load(Ordering::Acquire) {
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn lookups_complete_in_both_processes_when_forking_while_another_thread_holds_the_lock() {
        // Prepare handlers run in reverse registration order, so registering this one before the
        // registry's (on its first use, below) makes it run after them. That needs a fresh
        // process, which nextest gives each test.
        // SAFETY: the handler is a plain function that lives for the whole process.
        assert_eq!(
            unsafe { libc::pthread_atfork(Some(hold_lock_before_fork), None, None) },
            0
        );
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
}
