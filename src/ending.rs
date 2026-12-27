// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! The end of the process.
//!
//! A process that ends inside a DAOS call leaves the reply of the servers
//! behind. The servers try to deliver it for up to two minutes, and a new
//! process of the node that got the same port takes it for the reply of a
//! request of its own. It then reads wrong data, or crashes.
//!
//! So [`install`] registers a function that runs when `main` returns or
//! `exit` is called. It lets no other thread begin a native call, and waits
//! for the calls in progress and the operations of the event queues, at most
//! [`WAIT`]. Nothing runs in a process that is killed or calls `abort` or
//! `_exit`.
//!
//! A thread that wants to begin a call then is held in place instead of
//! getting an error, as if the process had ended already: an error could make
//! it panic, and with `panic = "abort"` change how the process ends. It is
//! held for [`HOLD`] at most, because what still runs at the end of the
//! process may wait for something that this thread has. Functions registered
//! before [`install`] run later and can close handles: that lets the threads
//! go on at once ([`release`]), since they are in calls that use the handles,
//! and one of them is the helper thread, which does part of the closing.
//!
//! The thread that ends the process only looks and sleeps. It takes no lock
//! that it would have to wait for, and runs neither a native call nor code of
//! the user: it may have been interrupted anywhere, or hold anything.

use std::cell::Cell;
use std::ffi::c_void;
use std::marker::PhantomData;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::conn::Registry;
use crate::fork::{OwnerView, OWNER};

/// How long the end of the process waits for the work in progress.
const WAIT: Duration = Duration::from_secs(5);
/// How long a thread is held, counted from the beginning of the end.
const HOLD: Duration = Duration::from_secs(10);

/// Native calls in progress, but for those [`passes`] names.
static CALLS: AtomicUsize = AtomicUsize::new(0);
/// Set once, after [`BEGAN`].
static ENDING: AtomicBool = AtomicBool::new(false);
static BEGAN: OnceLock<Began> = OnceLock::new();
/// Set when the wait is over.
static OVER: AtomicBool = AtomicBool::new(false);
/// Whether held threads go on ([`release`]), and the wait for it.
static RELEASED: Mutex<bool> = Mutex::new(false);
static RELEASE: Condvar = Condvar::new();

/// The beginning of the end.
struct Began {
    at: Instant,
    /// The thread that ends the process, see [`this_thread`].
    by: usize,
}

thread_local! {
    /// Native calls of this thread in progress: above 0 at the end of the
    /// process only when a signal handler called `exit` inside one.
    static DEPTH: Cell<usize> = const { Cell::new(0) };
}

/// A number no other living thread has.
fn this_thread() -> usize {
    DEPTH.with(|d| d as *const Cell<usize> as usize)
}

/// Whether the native function `name` goes on at the end of the process and
/// is not waited for: the functions that make the operations of a queue
/// complete.
#[cfg_attr(
    not(all(target_os = "linux", target_pointer_width = "64")),
    allow(dead_code)
)]
pub(crate) const fn passes(name: &str) -> bool {
    same(name, "daos_eq_poll") || same(name, "daos_event_test") || same(name, "daos_event_fini")
}

const fn same(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

/// A native call in progress, or a sequence of them that the end of the
/// process waits for as one. Ends on the thread that began it.
pub(crate) struct Call {
    counted: bool,
    _thread: PhantomData<*const ()>,
}

impl Call {
    /// Begin a call. `passes`: see [`passes`]. A call inside another one of
    /// this thread is not held.
    #[inline]
    pub(crate) fn begin(passes: bool) -> Call {
        if !passes {
            DEPTH.with(|d| d.set(d.get() + 1));
            // Counted before the flag is read; the end sets the flag before
            // it reads the count. One of the two sees the other.
            CALLS.fetch_add(1, Ordering::SeqCst);
            if ENDING.load(Ordering::SeqCst) {
                hold();
            }
        }
        Call {
            counted: !passes,
            _thread: PhantomData,
        }
    }
}

impl Drop for Call {
    #[inline]
    fn drop(&mut self) {
        if self.counted {
            CALLS.fetch_sub(1, Ordering::SeqCst);
            DEPTH.with(|d| d.set(d.get() - 1));
        }
    }
}

/// Hold this thread, whose call is counted, unless it may go on.
#[cold]
fn hold() {
    let Some(began) = BEGAN.get() else { return };
    if DEPTH.with(Cell::get) > 1 || began.by == this_thread() {
        return;
    }
    CALLS.fetch_sub(1, Ordering::SeqCst);
    until_released(began);
    CALLS.fetch_add(1, Ordering::SeqCst);
}

/// Wait until the held threads go on.
fn until_released(began: &Began) {
    let mut released = RELEASED.lock().unwrap_or_else(|e| e.into_inner());
    while !*released {
        let left = HOLD.saturating_sub(began.at.elapsed());
        if left.is_zero() {
            break;
        }
        released = RELEASE
            .wait_timeout(released, left)
            .unwrap_or_else(|e| e.into_inner())
            .0;
    }
}

/// Whether this thread ends the process and is past [`install`]'s function,
/// or in it.
fn by_this_thread() -> bool {
    ENDING.load(Ordering::SeqCst) && BEGAN.get().map(|b| b.by) == Some(this_thread())
}

/// Let the held threads go on, when the thread that ends the process closes
/// something: it may wait for one of them.
pub(crate) fn release() {
    if by_this_thread() {
        *RELEASED.lock().unwrap_or_else(|e| e.into_inner()) = true;
        RELEASE.notify_all();
    }
}

/// Run [`at_exit`] at the end of the process. Called after every successful
/// `init`; the functions registered last run first, so this one runs before
/// what the DAOS libraries registered while they were initialised.
pub(crate) fn install() {
    static DONE: AtomicBool = AtomicBool::new(false);
    if !DONE.swap(true, Ordering::SeqCst) {
        // SAFETY: a function without arguments that does not unwind. When
        // there is no room for it the process ends as it did without.
        let _ = unsafe { libc::atexit(at_exit) };
    }
}

extern "C" fn at_exit() {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let Some(rt) = crate::runtime::published_runtime() else {
            return;
        };
        // A fork child has none of the threads whose calls it sees counted.
        if OWNER.view() == OwnerView::Refused || rt.stamp.is_foreign() {
            return;
        }
        end(rt.backend.registry());
        OVER.store(true, Ordering::SeqCst);
    }));
}

/// Hold the other threads and wait for the work in progress.
fn end(registry: &'static Registry) {
    let began = BEGAN.get_or_init(|| Began {
        at: Instant::now(),
        by: this_thread(),
    });
    ENDING.store(true, Ordering::SeqCst);
    let own = DEPTH.with(Cell::get);
    let mut pause = Duration::from_micros(20);
    #[cfg(feature = "eq")]
    let mut driven = false;
    loop {
        let seen = look(registry, own);
        if seen == Seen::Settled {
            return;
        }
        let left = WAIT.saturating_sub(began.at.elapsed());
        if left.is_zero() {
            return;
        }
        // Whoever polled the queues can be held now. The new thread polls
        // them until the wait is over: a submit in progress can put another
        // operation in an empty queue. Wakers and buffers have to wait as the
        // held threads do.
        #[cfg(feature = "eq")]
        if seen == Seen::Queued && !driven {
            driven = true;
            spawn(Box::new(move || {
                let mut later = crate::eq::Later::default();
                while !OVER.load(Ordering::SeqCst) {
                    crate::eq::drive(registry, &mut later);
                    std::thread::sleep(Duration::from_micros(200));
                }
                until_released(began);
                later.run();
            }));
        }
        std::thread::sleep(pause.min(left));
        pause = (pause * 2).min(Duration::from_millis(5));
    }
}

/// What the thread that ends the process sees.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Seen {
    /// Nothing is in progress.
    Settled,
    /// Something is, or a lock was taken.
    Busy,
    /// An operation of a queue is in flight.
    #[cfg(feature = "eq")]
    Queued,
}

/// Whether nothing is in progress but `own` calls of this thread.
///
/// The count is read before the queues are looked at. When it shows no call,
/// no thread can put an operation in a queue later: a submit is counted from
/// before its operation is in the table, and one that begins now is held.
pub(crate) fn look(registry: &Registry, own: usize) -> Seen {
    let calls = CALLS.load(Ordering::SeqCst) > own;
    #[cfg(all(test, feature = "mock"))]
    registry.hook("EndBetweenLooks", &());
    #[cfg(feature = "eq")]
    let queues = crate::eq::look(registry);
    #[cfg(not(feature = "eq"))]
    let (_, queues) = (registry, Seen::Settled);
    #[cfg(all(test, feature = "mock"))]
    registry.hook("EndLooked", &());
    if queues != Seen::Settled {
        return queues;
    }
    if calls {
        Seen::Busy
    } else {
        Seen::Settled
    }
}

/// Start a thread that runs `f`, from any thread at any time; `None` when
/// there is none.
fn thread(f: Box<dyn FnOnce() + Send>) -> Option<libc::pthread_t> {
    extern "C" fn run(f: *mut c_void) -> *mut c_void {
        // SAFETY: the box that `thread` gave away, once.
        let f = unsafe { Box::from_raw(f.cast::<Box<dyn FnOnce() + Send>>()) };
        let _ = catch_unwind(AssertUnwindSafe(f));
        std::ptr::null_mut()
    }
    let f = Box::into_raw(Box::new(f)).cast::<c_void>();
    let mut thread = std::mem::MaybeUninit::<libc::pthread_t>::uninit();
    // SAFETY: a place for the result, no attributes, and a function that
    // takes the box over.
    let rc = unsafe { libc::pthread_create(thread.as_mut_ptr(), std::ptr::null(), run, f) };
    if rc != 0 {
        // SAFETY: no thread took the box.
        drop(unsafe { Box::from_raw(f.cast::<Box<dyn FnOnce() + Send>>()) });
        return None;
    }
    // SAFETY: written by the call that succeeded.
    Some(unsafe { thread.assume_init() })
}

/// [`thread`] without a name, which nobody waits for.
#[cfg(feature = "eq")]
fn spawn(f: Box<dyn FnOnce() + Send>) {
    if let Some(t) = thread(f) {
        // SAFETY: the thread that was just made, which nobody joins.
        unsafe { libc::pthread_detach(t) };
    }
}

/// Start a thread of `std` with a name, from any thread at any time; false
/// when it could not be started.
///
/// With Rust 1.84 to 1.86 `std::thread` panics on a thread that runs functions
/// registered with `atexit`: it uses a thread local that is destroyed by then.
/// So a new thread starts the one that is wanted.
pub(crate) fn spawn_named(name: String, f: impl FnOnce() + Send + 'static) -> bool {
    let started = Arc::new(AtomicBool::new(false));
    let result = Arc::clone(&started);
    let Some(t) = thread(Box::new(move || {
        let ok = std::thread::Builder::new().name(name).spawn(f).is_ok();
        result.store(ok, Ordering::SeqCst);
    })) else {
        return false;
    };
    // SAFETY: the thread that was just made, joined once.
    let rc = unsafe { libc::pthread_join(t, std::ptr::null_mut()) };
    rc == 0 && started.load(Ordering::SeqCst)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Only the functions that let a queue make progress go on.
    #[test]
    fn functions_that_go_on() {
        for name in ["daos_eq_poll", "daos_event_test", "daos_event_fini"] {
            assert!(passes(name), "{name}");
        }
        for name in ["dfs_read", "daos_event_init", "daos_eq_destroy", ""] {
            assert!(!passes(name), "{name}");
        }
    }

    #[test]
    fn spawned_function_runs() {
        let (tx, rx) = std::sync::mpsc::channel();
        assert!(spawn_named("a name".into(), move || {
            let name = std::thread::current().name().map(str::to_string);
            tx.send((this_thread(), name)).unwrap();
        }));
        let (other, name) = rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_ne!(other, this_thread());
        assert_eq!(name.as_deref(), Some("a name"));
    }
}
