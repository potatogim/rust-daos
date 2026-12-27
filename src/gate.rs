// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! The close gate shared by DFS mounts and container connections.
//!
//! Every operation that passes a handle to libdaos or libdfs holds the gate
//! shared and checks the closed flag. A close takes the gate exclusively
//! (polling with backoff up to a deadline, never blocking on it), marks it
//! closed and runs the teardown while it holds it. A handle therefore never
//! reaches the library after the teardown has released it.
//!
//! While a close waits for the gate, new operations are refused with
//! [`Error::Closed`]; a close that ends with an error leaves the gate open
//! again once the last waiting close has returned.
//!
//! Work that is admitted by an operation but ends on another thread holds a
//! [`Lease`]: issued from the pass of that operation while it still holds
//! the gate shared, it keeps the gate from being taken for a close after
//! the pass was given back. A close sees the leases in the same way as the
//! operations that hold the gate (`Busy` with `async_in_flight`). A lease
//! owns its owner, so the gate and its handle stay alive until the lease is
//! dropped.

use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{
    Arc, Condvar, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard, TryLockError,
};
use std::time::{Duration, Instant};

use crate::error::{Error, Result};

thread_local! {
    /// Gates this thread holds shared. A nested entry (a handle released
    /// while an operation of the same thread runs) must not take the read
    /// lock a second time.
    static HELD: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
}

/// The current time, as deadlines see it.
pub(crate) fn now() -> Instant {
    #[cfg(all(test, feature = "mock"))]
    if let Some(t) = testing::clock() {
        return t;
    }
    Instant::now()
}

/// A point in time after which a close stops waiting. `None` inside means
/// never: the timeout did not fit an `Instant`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Deadline {
    at: Option<Instant>,
    #[cfg(all(test, feature = "mock"))]
    pub(crate) id: u64,
}

impl Deadline {
    fn make(at: Option<Instant>) -> Deadline {
        Deadline {
            at,
            #[cfg(all(test, feature = "mock"))]
            id: testing::next_id(),
        }
    }

    /// `timeout` from now; never, when that does not fit an `Instant`.
    pub(crate) fn after(timeout: Duration) -> Deadline {
        Deadline::make(now().checked_add(timeout))
    }

    /// A deadline that has passed already: one try, no waiting.
    pub(crate) fn passed() -> Deadline {
        Deadline::make(Some(now()))
    }

    /// True once the deadline has been reached.
    pub(crate) fn expired(&self) -> bool {
        match self.at {
            None => false,
            Some(at) => now() >= at,
        }
    }

    /// Time left, at most `cap`.
    pub(crate) fn left(&self, cap: Duration) -> Duration {
        match self.at {
            None => cap,
            Some(at) => cap.min(at.saturating_duration_since(now())),
        }
    }

    /// Wait on `cv` with `guard` until `done` is true or this deadline has
    /// passed; returns the guard. Test builds wake up every millisecond, so
    /// that a test clock moved by another thread ends the wait.
    #[cfg_attr(not(all(test, feature = "mock")), allow(dead_code))]
    pub(crate) fn wait<'a, T>(
        &self,
        cv: &Condvar,
        mut guard: MutexGuard<'a, T>,
        mut done: impl FnMut(&mut T) -> bool,
    ) -> MutexGuard<'a, T> {
        loop {
            if done(&mut guard) || self.expired() {
                return guard;
            }
            #[cfg(all(test, feature = "mock"))]
            let step = self.left(Duration::from_millis(1));
            #[cfg(not(all(test, feature = "mock")))]
            let step = self.left(Duration::from_secs(3600));
            guard = cv
                .wait_timeout(guard, step)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }
}

/// Outcome of the check a closing call runs with the gate held exclusively.
#[derive(Debug)]
pub(crate) enum Check {
    /// Close now.
    Ready,
    /// Not yet: release the gate, wait and check again until the deadline.
    Wait(Error),
    /// Give up at once with this error; nothing is closed.
    Fail(Error),
}

/// How the last round before the deadline ended.
#[derive(Debug)]
pub(crate) enum Last {
    /// The gate was held by others; the gate's own `Busy` with its running
    /// calls.
    Contended(Error),
    /// The gate was taken and the check asked to wait, with this reason.
    Waiting(Error),
}

impl Last {
    /// The error this round stands for.
    pub(crate) fn reason(self) -> Error {
        match self {
            Last::Contended(e) | Last::Waiting(e) => e,
        }
    }
}

/// What a close returns at its deadline.
pub(crate) enum Final {
    /// Return this error.
    Error(Error),
    /// Nothing stands in the way now: try once more, without sleeping.
    Retry,
}

/// Close gate.
pub(crate) struct Gate {
    /// `true` once closed (the same value as `closed`, written under the
    /// exclusive lock).
    lock: RwLock<bool>,
    /// The closed flag for readers that must not wait for a running close
    /// (registry lookups, `is_closed`).
    closed: AtomicBool,
    /// Number of closes waiting for the gate, and of holds that refuse new
    /// operations for a close (see [`Gate::raise_closers`]); while non-zero,
    /// new operations are refused with `Closed`.
    closers: AtomicUsize,
    in_flight: AtomicUsize,
    /// Leases issued and not dropped (see [`Lease`]). Raised only while the
    /// issuing pass holds the gate shared, so it reads the same for as long
    /// as the gate is held exclusively.
    leases: AtomicUsize,
    /// Sleeps of closes on this gate.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) waits: AtomicUsize,
    /// Raises of `closers`.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) raises: AtomicUsize,
}

/// Permission to use the handles behind a gate; held for one operation.
pub(crate) struct Pass<'a> {
    gate: &'a Gate,
    guard: Option<RwLockReadGuard<'a, bool>>,
    /// Taken to release a handle; such a pass admits no new work.
    for_release: bool,
}

impl Drop for Pass<'_> {
    fn drop(&mut self) {
        if self.guard.take().is_some() {
            self.gate.in_flight.fetch_sub(1, Ordering::SeqCst);
            let key = self.gate.key();
            // try_with: during thread teardown the TLS slot may be gone.
            let _ = HELD.try_with(|h| {
                let mut h = h.borrow_mut();
                if let Some(i) = h.iter().rposition(|k| *k == key) {
                    h.remove(i);
                }
            });
        }
    }
}

/// Lowers the count of waiting closes when dropped, also on a panic.
struct Closer<'a>(&'a Gate);

impl Drop for Closer<'_> {
    fn drop(&mut self) {
        self.0.lower_closers();
    }
}

/// Something that has a close gate.
pub(crate) trait Gated: Send + Sync + 'static {
    /// The close gate.
    fn gate(&self) -> &Gate;
}

/// Keeps a gate from being taken for a close after the pass that admitted
/// the work was given back. Owns its owner, so the gate and the handle
/// behind it stay alive while the lease lives.
#[cfg_attr(
    not(any(feature = "eq", all(test, feature = "mock"))),
    allow(dead_code)
)]
pub(crate) struct Lease<O: Gated> {
    /// Taken out only by [`Lease::into_owner`], which lowers the count
    /// itself.
    owner: Option<Arc<O>>,
}

#[cfg_attr(
    not(any(feature = "eq", all(test, feature = "mock"))),
    allow(dead_code)
)]
impl<O: Gated> Lease<O> {
    /// A lease of `owner`'s gate. `None` unless `pass` is a pass of that
    /// gate that holds its own shared guard and admits new work: a nested
    /// pass, a pass taken for a release and a pass of another gate issue
    /// none. The count is raised while that guard is held.
    pub(crate) fn new(owner: &Arc<O>, pass: &Pass<'_>) -> Option<Lease<O>> {
        let gate = owner.gate();
        if !std::ptr::eq(gate, pass.gate) || pass.guard.is_none() || pass.for_release {
            return None;
        }
        gate.leases.fetch_add(1, Ordering::SeqCst);
        Some(Lease {
            owner: Some(Arc::clone(owner)),
        })
    }

    /// The owner of the gate.
    #[cfg_attr(not(all(test, feature = "mock")), allow(dead_code))]
    pub(crate) fn owner(&self) -> &Arc<O> {
        self.owner
            .as_ref()
            .expect("a lease has its owner until it ends")
    }

    /// End the lease and keep its owner: the count is lowered before the
    /// owner is returned, so a close that runs after this call does not
    /// see the lease, while the caller decides where the owner is
    /// dropped.
    pub(crate) fn into_owner(mut self) -> Arc<O> {
        let owner = self
            .owner
            .take()
            .expect("a lease has its owner until it ends");
        owner.gate().leases.fetch_sub(1, Ordering::SeqCst);
        owner
    }
}

impl<O: Gated> Drop for Lease<O> {
    fn drop(&mut self) {
        // The count first; the owner goes with the field afterwards.
        if let Some(owner) = &self.owner {
            owner.gate().leases.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

/// A gate taken exclusively by [`Gate::try_begin`]. Dropped without
/// [`Begun::commit`], it gives the gate back unchanged.
pub(crate) struct Begun<'a> {
    gate: &'a Gate,
    guard: RwLockWriteGuard<'a, bool>,
}

impl Begun<'_> {
    /// Mark the gate closed and run `teardown` while it is still held.
    #[cfg_attr(not(all(test, feature = "mock")), allow(dead_code))]
    pub(crate) fn commit<T>(mut self, teardown: impl FnOnce() -> T) -> T {
        *self.guard = true;
        self.gate.closed.store(true, Ordering::SeqCst);
        teardown()
    }
}

/// Outcome of [`Gate::try_begin`].
#[cfg_attr(not(all(test, feature = "mock")), allow(dead_code))]
pub(crate) enum TryBegin<'a> {
    /// The gate is held exclusively.
    Begun(Begun<'a>),
    /// Others hold the gate, or leases are left: the gate's own `Busy`.
    Busy(Error),
    /// A close marked the gate closed before.
    Closed,
}

impl Default for Gate {
    fn default() -> Self {
        Self::new()
    }
}

impl Gate {
    pub(crate) fn new() -> Gate {
        Gate {
            lock: RwLock::new(false),
            closed: AtomicBool::new(false),
            closers: AtomicUsize::new(0),
            in_flight: AtomicUsize::new(0),
            leases: AtomicUsize::new(0),
            #[cfg(all(test, feature = "mock"))]
            waits: AtomicUsize::new(0),
            #[cfg(all(test, feature = "mock"))]
            raises: AtomicUsize::new(0),
        }
    }

    pub(crate) fn key(&self) -> usize {
        self as *const Gate as usize
    }

    /// Enter an operation. `for_release`: releasing a handle is still allowed
    /// while a close waits (it only shortens the work of that close).
    pub(crate) fn enter(&self, for_release: bool) -> Result<Pass<'_>> {
        let key = self.key();
        // try_with: during thread teardown the TLS slot may be gone; treat
        // that as "not nested".
        let nested = HELD
            .try_with(|h| h.borrow().contains(&key))
            .unwrap_or(false);
        if nested {
            // This thread already holds the gate, so it cannot close
            // underneath; the outer operation checked the flag.
            return Ok(Pass {
                gate: self,
                guard: None,
                for_release,
            });
        }
        let closing = || !for_release && self.closers.load(Ordering::SeqCst) > 0;
        if closing() {
            return Err(Error::Closed);
        }
        #[cfg(all(test, feature = "mock"))]
        testing::run("BeforeSharedLock", key, &());
        let guard = self.lock.read().unwrap_or_else(|e| e.into_inner());
        if *guard || closing() {
            return Err(Error::Closed);
        }
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        let _ = HELD.try_with(|h| h.borrow_mut().push(key));
        Ok(Pass {
            gate: self,
            guard: Some(guard),
            for_release,
        })
    }

    /// Leases of this gate that are not dropped.
    #[cfg_attr(not(all(test, feature = "mock")), allow(dead_code))]
    pub(crate) fn leases(&self) -> usize {
        self.leases.load(Ordering::SeqCst)
    }

    /// One try of the gate for a close, without waiting and without
    /// refusing new operations: [`TryBegin::Begun`] holds the gate
    /// exclusively until it is committed or dropped, [`TryBegin::Busy`]
    /// carries the gate's own `Busy`, [`TryBegin::Closed`] means a close got
    /// there first.
    #[cfg_attr(not(all(test, feature = "mock")), allow(dead_code))]
    pub(crate) fn try_begin(&self) -> TryBegin<'_> {
        match self.try_take() {
            Some(guard) if *guard => TryBegin::Closed,
            Some(guard) => TryBegin::Begun(Begun { gate: self, guard }),
            None => TryBegin::Busy(self.busy()),
        }
    }

    /// True once a close has marked the gate closed. Never waits: a close
    /// that is still waiting or tearing down does not block the caller.
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// True while a close waits for the gate.
    pub(crate) fn closing(&self) -> bool {
        self.closers.load(Ordering::SeqCst) > 0
    }

    /// The number of waiting closes and holds.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn closers(&self) -> usize {
        self.closers.load(Ordering::SeqCst)
    }

    /// Hold the gate exclusively until the guard drops.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn hold(&self) -> RwLockWriteGuard<'_, bool> {
        self.lock.write().unwrap_or_else(|e| e.into_inner())
    }

    /// Refuse new operations (as a waiting close does) until
    /// [`Gate::lower_closers`] is called once for this call. Takes no lock.
    pub(crate) fn raise_closers(&self) {
        self.closers.fetch_add(1, Ordering::SeqCst);
        #[cfg(all(test, feature = "mock"))]
        self.raises.fetch_add(1, Ordering::SeqCst);
    }

    /// Undo one [`Gate::raise_closers`].
    pub(crate) fn lower_closers(&self) {
        self.closers.fetch_sub(1, Ordering::SeqCst);
    }

    /// Wait until no close waits for the gate any more. Every close has a
    /// deadline, so this ends.
    pub(crate) fn wait_closers(&self) {
        let mut backoff = Duration::from_micros(200);
        while self.closing() {
            std::thread::sleep(backoff);
            backoff = (backoff * 2).min(Duration::from_millis(20));
        }
    }

    /// The exclusive guard, if no one holds the gate and no lease is
    /// left. A poisoned lock is taken as it is: the flag it guards is a
    /// plain `bool`. The leases are read with the guard held: no pass
    /// exists then, so no lease can be issued while the guard lives.
    fn try_take(&self) -> Option<RwLockWriteGuard<'_, bool>> {
        let guard = match self.lock.try_write() {
            Ok(g) => g,
            Err(TryLockError::Poisoned(p)) => p.into_inner(),
            Err(TryLockError::WouldBlock) => return None,
        };
        if self.leases.load(Ordering::SeqCst) > 0 {
            return None;
        }
        Some(guard)
    }

    /// The gate's own `Busy`: the operations that hold it now and the
    /// leases left.
    fn busy(&self) -> Error {
        Error::Busy {
            in_flight: self.in_flight.load(Ordering::SeqCst),
            transactions: 0,
            open_connections: 0,
            async_in_flight: self.leases.load(Ordering::SeqCst),
        }
    }

    fn expired(&self, deadline: &Deadline) -> bool {
        let expired = deadline.expired();
        #[cfg(all(test, feature = "mock"))]
        testing::note_check(self.key(), deadline.id, expired);
        expired
    }

    /// Refuse new operations, wait until `deadline` for the gate, then mark
    /// it closed and run `teardown` while holding it exclusively.
    ///
    /// Each round tries the gate once. A round that cannot take it asks
    /// `standing()`, and an error from it ends the call. A round that takes
    /// it runs `precheck`: [`Check::Ready`] closes, [`Check::Fail`] ends the
    /// call, [`Check::Wait`] ends the round. When the deadline has passed
    /// after a round, `at_deadline(last, false)` decides, with no guard of
    /// this gate held: [`Final::Error`] is returned; [`Final::Retry`] tries
    /// the gate once more at once (taken: the precheck decides, and a wait
    /// returns its reason; not taken: `at_deadline(Contended, true)` gives
    /// the error). Nothing sleeps after the deadline.
    ///
    /// Returns `Ok(None)` when the gate was already closed and `Ok(Some(_))`
    /// with the result of `teardown` otherwise.
    pub(crate) fn close_by<T>(
        &self,
        deadline: Deadline,
        standing: impl Fn() -> Option<Error>,
        mut precheck: impl FnMut(Deadline) -> Check,
        mut at_deadline: impl FnMut(Last, bool) -> Final,
        teardown: impl FnOnce() -> T,
    ) -> Result<Option<T>> {
        #[cfg(all(test, feature = "mock"))]
        testing::run("InnerGateEntered", 0, &deadline);
        // A thread held at the end of the process can be in a call behind
        // this gate.
        crate::ending::release();
        self.raise_closers();
        let _closer = Closer(self);
        let mut backoff = Duration::from_micros(200);
        loop {
            let last = match self.try_take() {
                Some(mut guard) => {
                    if *guard {
                        return Ok(None);
                    }
                    match precheck(deadline) {
                        Check::Ready => {
                            *guard = true;
                            self.closed.store(true, Ordering::SeqCst);
                            return Ok(Some(teardown()));
                        }
                        Check::Wait(e) => Last::Waiting(e),
                        Check::Fail(e) => return Err(e),
                    }
                }
                None => {
                    if let Some(e) = standing() {
                        return Err(e);
                    }
                    let busy = self.busy();
                    #[cfg(all(test, feature = "mock"))]
                    testing::run("GateRoundBlocked", self.key(), &busy);
                    Last::Contended(busy)
                }
            };
            if self.expired(&deadline) {
                #[cfg(all(test, feature = "mock"))]
                testing::run("BeforeDeadlineVerdict", self.key(), &());
                match at_deadline(last, false) {
                    Final::Error(e) => return Err(e),
                    Final::Retry => {}
                }
                #[cfg(all(test, feature = "mock"))]
                testing::run("BeforeLastAcquire", self.key(), &());
                return match self.try_take() {
                    Some(mut guard) => {
                        if *guard {
                            return Ok(None);
                        }
                        match precheck(deadline) {
                            Check::Ready => {
                                *guard = true;
                                self.closed.store(true, Ordering::SeqCst);
                                Ok(Some(teardown()))
                            }
                            Check::Wait(e) | Check::Fail(e) => Err(e),
                        }
                    }
                    None => {
                        let busy = self.busy();
                        match at_deadline(Last::Contended(busy.clone()), true) {
                            Final::Error(e) => Err(e),
                            Final::Retry => Err(busy),
                        }
                    }
                };
            }
            #[cfg(all(test, feature = "mock"))]
            {
                testing::run("BeforeSleep", self.key(), &());
                self.waits.fetch_add(1, Ordering::SeqCst);
            }
            std::thread::sleep(deadline.left(backoff));
            backoff = (backoff * 2).min(Duration::from_millis(20));
        }
    }
}

/// Test instrumentation: hooks run at named points, a clock that stands
/// still, deadline ids and a recorder of expiry checks.
#[cfg(all(test, feature = "mock"))]
pub(crate) mod testing {
    use std::any::Any;
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Instant;

    type HookFn = Rc<RefCell<dyn FnMut(&dyn Any)>>;

    struct Hook {
        name: &'static str,
        key: Option<usize>,
        once: bool,
        f: HookFn,
    }

    /// One note of the deadline recorder.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Note {
        /// A public close made the deadline with this id.
        Made(&'static str, u64),
        /// A gate (its key) checked the deadline with this id.
        Check(usize, u64, bool),
        /// A container close handed the deadline with this id to the gate of
        /// a mount.
        Handed(u64),
    }

    type SharedClock = Arc<Mutex<Option<Instant>>>;
    type SharedNotes = Arc<Mutex<Option<Vec<Note>>>>;

    thread_local! {
        static HOOKS: RefCell<Vec<Hook>> = const { RefCell::new(Vec::new()) };
        /// The clock of this thread; a helper thread adopts the clock of
        /// the thread whose job it runs.
        static CLOCK: RefCell<SharedClock> = RefCell::new(Arc::new(Mutex::new(None)));
        /// The deadline recorder of this thread, shared in the same way.
        static NOTES: RefCell<SharedNotes> = RefCell::new(Arc::new(Mutex::new(None)));
        /// A gate whose expiry check must find the deadline passed.
        static MUST_EXPIRE: Cell<Option<usize>> = const { Cell::new(None) };
    }

    static IDS: AtomicU64 = AtomicU64::new(1);

    pub(crate) fn next_id() -> u64 {
        IDS.fetch_add(1, Ordering::SeqCst)
    }

    fn add(name: &'static str, key: Option<usize>, once: bool, f: HookFn) {
        HOOKS.with(|h| {
            h.borrow_mut().push(Hook { name, key, once, f });
        });
    }

    /// Run `f` once at the next point `name` (for `key`, when given) of this
    /// thread.
    pub(crate) fn set(name: &'static str, key: Option<usize>, f: impl FnMut(&dyn Any) + 'static) {
        add(name, key, true, Rc::new(RefCell::new(f)));
    }

    /// Run `f` at every point `name` (for `key`, when given) of this thread.
    pub(crate) fn record(
        name: &'static str,
        key: Option<usize>,
        f: impl FnMut(&dyn Any) + 'static,
    ) {
        add(name, key, false, Rc::new(RefCell::new(f)));
    }

    /// Remove every hook of this thread, and give it a clock and a
    /// recorder of its own again.
    pub(crate) fn clear() {
        HOOKS.with(|h| h.borrow_mut().clear());
        CLOCK.with(|c| *c.borrow_mut() = Arc::new(Mutex::new(None)));
        NOTES.with(|n| *n.borrow_mut() = Arc::new(Mutex::new(None)));
        MUST_EXPIRE.with(|m| m.set(None));
    }

    /// The clock and the deadline recorder of a thread.
    pub(crate) struct Context {
        clock: SharedClock,
        notes: SharedNotes,
    }

    /// The clock and recorder of this thread, to be adopted by another.
    pub(crate) fn context() -> Context {
        Context {
            clock: CLOCK.with(|c| Arc::clone(&c.borrow())),
            notes: NOTES.with(|n| Arc::clone(&n.borrow())),
        }
    }

    /// Use `ctx` on this thread; returns what was used before.
    pub(crate) fn adopt(ctx: Context) -> Context {
        Context {
            clock: CLOCK.with(|c| std::mem::replace(&mut *c.borrow_mut(), ctx.clock)),
            notes: NOTES.with(|n| std::mem::replace(&mut *n.borrow_mut(), ctx.notes)),
        }
    }

    /// The point `name` with `key`: run the first matching hook.
    pub(crate) fn run(name: &'static str, key: usize, arg: &dyn Any) {
        let f = HOOKS.with(|h| {
            let mut h = h.borrow_mut();
            let i = h
                .iter()
                .position(|x| x.name == name && x.key.map_or(true, |k| k == key))?;
            if h[i].once {
                Some(h.remove(i).f)
            } else {
                Some(h[i].f.clone())
            }
        });
        if let Some(f) = f {
            (f.borrow_mut())(arg);
        }
    }

    /// Runs the point named by it when dropped. As the first field of a
    /// struct it runs once the struct's own `Drop::drop` has returned, before
    /// any other field is dropped.
    pub(crate) struct DropPoint(pub(crate) &'static str);

    impl Drop for DropPoint {
        fn drop(&mut self) {
            // Not while the hooks of this thread are being torn down.
            if HOOKS.try_with(|_| ()).is_ok() {
                run(self.0, 0, &());
            }
        }
    }

    /// Stand the clock of this thread still at `t` (`None`: the real one).
    pub(crate) fn set_clock(t: Option<Instant>) {
        CLOCK.with(|c| *c.borrow().lock().unwrap() = t);
    }

    pub(crate) fn clock() -> Option<Instant> {
        CLOCK
            .try_with(|c| *c.borrow().lock().unwrap())
            .ok()
            .flatten()
    }

    /// Start recording deadline notes on this thread.
    pub(crate) fn start_notes() {
        NOTES.with(|n| *n.borrow().lock().unwrap() = Some(Vec::new()));
    }

    /// The notes recorded since [`start_notes`]; recording stops.
    pub(crate) fn take_notes() -> Vec<Note> {
        NOTES.with(|n| n.borrow().lock().unwrap().take().unwrap_or_default())
    }

    /// Panic at once when gate `key` finds a deadline not passed.
    pub(crate) fn must_expire(key: Option<usize>) {
        MUST_EXPIRE.with(|m| m.set(key));
    }

    pub(crate) fn note(n: Note) {
        let _ = NOTES.try_with(|v| {
            if let Some(v) = v.borrow().lock().unwrap().as_mut() {
                v.push(n);
            }
        });
    }

    pub(crate) fn note_check(gate: usize, id: u64, expired: bool) {
        if !expired && MUST_EXPIRE.with(Cell::get) == Some(gate) {
            panic!("gate {gate:#x} found deadline {id} not passed");
        }
        note(Note::Check(gate, id, expired));
    }
}

#[cfg(all(test, feature = "mock"))]
mod tests {
    use super::testing::{self, Note};
    use super::*;
    use crate::conn::support::*;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::sync::Arc;

    /// The checks of gate `key`, as (deadline id, expired).
    fn checks(notes: &[Note], key: usize) -> Vec<(u64, bool)> {
        notes
            .iter()
            .filter_map(|n| match *n {
                Note::Check(g, id, expired) if g == key => Some((id, expired)),
                _ => None,
            })
            .collect()
    }

    fn made(notes: &[Note], what: &str) -> u64 {
        let ids: Vec<u64> = notes
            .iter()
            .filter_map(|n| match *n {
                Note::Made(w, id) if w == what => Some(id),
                _ => None,
            })
            .collect();
        assert_eq!(ids.len(), 1, "{notes:?}");
        ids[0]
    }

    /// A plain owner of a gate.
    struct Owner {
        gate: Gate,
    }

    impl Gated for Owner {
        fn gate(&self) -> &Gate {
            &self.gate
        }
    }

    fn owner() -> Arc<Owner> {
        Arc::new(Owner { gate: Gate::new() })
    }

    /// The counts of a `Busy`: in flight, leases.
    fn counts(e: &Error) -> (usize, usize) {
        match e {
            Error::Busy {
                in_flight,
                transactions: 0,
                open_connections: 0,
                async_in_flight,
            } => (*in_flight, *async_in_flight),
            other => panic!("not the gate's Busy: {other:?}"),
        }
    }

    #[test]
    fn lease_keeps_a_gate_from_closing() {
        let o = owner();
        let pass = o.gate.enter(false).unwrap();
        let lease = Lease::new(&o, &pass).unwrap();
        drop(pass);
        assert_eq!(o.gate.leases(), 1);
        match o.gate.try_begin() {
            TryBegin::Busy(e) => assert_eq!(counts(&e), (0, 1)),
            _ => panic!("the gate was taken while a lease lives"),
        }
        drop(o.gate.enter(false).unwrap());
        assert!(Arc::ptr_eq(lease.owner(), &o));
        drop(lease);
        assert_eq!(o.gate.leases(), 0);
        assert!(matches!(o.gate.try_begin(), TryBegin::Begun(_)));
    }

    #[test]
    fn lease_into_owner_lowers_the_count_once() {
        let o = owner();
        let pass = o.gate.enter(false).unwrap();
        let lease = Lease::new(&o, &pass).unwrap();
        drop(pass);
        assert_eq!(Arc::strong_count(&o), 2);
        let back = lease.into_owner();
        assert_eq!(o.gate.leases(), 0);
        assert!(Arc::ptr_eq(&back, &o));
        assert_eq!(Arc::strong_count(&o), 2);
        drop(back);
        assert_eq!(o.gate.leases(), 0);
        assert!(matches!(o.gate.try_begin(), TryBegin::Begun(_)));
    }

    #[test]
    fn lease_is_refused_without_an_admitting_guard() {
        let o = owner();
        let other = owner();

        // A pass taken for a release.
        let release = o.gate.enter(true).unwrap();
        assert!(Lease::new(&o, &release).is_none());
        // A pass nested in it.
        let nested = o.gate.enter(false).unwrap();
        assert!(Lease::new(&o, &nested).is_none());
        drop(nested);
        drop(release);

        // A pass of another gate.
        let pass = other.gate.enter(false).unwrap();
        assert!(Lease::new(&o, &pass).is_none());
        drop(pass);

        // A nested pass while its outer pass lives, and after it was
        // dropped.
        let outer = o.gate.enter(false).unwrap();
        let nested = o.gate.enter(false).unwrap();
        assert!(Lease::new(&o, &nested).is_none());
        drop(outer);
        assert!(Lease::new(&o, &nested).is_none());
        match o.gate.try_begin() {
            TryBegin::Begun(b) => {
                assert_eq!(o.gate.leases(), 0);
                drop(b);
            }
            _ => panic!("the gate was not free"),
        }
        drop(nested);

        // An ordinary outer pass.
        let pass = o.gate.enter(false).unwrap();
        let lease = Lease::new(&o, &pass);
        assert!(lease.is_some());
        assert_eq!(o.gate.leases(), 1);
        drop(pass);
        drop(lease);
        assert_eq!(o.gate.leases(), 0);
        assert_eq!(other.gate.leases(), 0);
    }

    #[test]
    fn begun_guard_commit_closes_and_drop_does_not() {
        let g = Gate::new();
        match g.try_begin() {
            TryBegin::Begun(b) => drop(b),
            _ => panic!("not begun"),
        }
        assert!(!g.is_closed());
        assert!(g.enter(false).is_ok());
        let r = match g.try_begin() {
            TryBegin::Begun(b) => b.commit(|| 7),
            _ => panic!("not begun"),
        };
        assert_eq!(r, 7);
        assert!(g.is_closed());
        assert!(matches!(g.enter(false), Err(Error::Closed)));
        assert!(matches!(g.try_begin(), TryBegin::Closed));
    }

    #[test]
    fn lease_blocks_the_first_and_the_last_acquire() {
        use std::cell::RefCell;
        use std::rc::Rc;

        // A lease that stays: both acquires are refused.
        testing::clear();
        let o = owner();
        let pass = o.gate.enter(false).unwrap();
        let lease = Lease::new(&o, &pass).unwrap();
        drop(pass);
        let base = Instant::now();
        let later = base + Duration::from_secs(10);
        testing::set_clock(Some(base));
        let blocked = Rc::new(RefCell::new(None));
        {
            let blocked = blocked.clone();
            testing::set("GateRoundBlocked", Some(o.gate.key()), move |a| {
                let e = a.downcast_ref::<Error>().unwrap().clone();
                *blocked.borrow_mut() = Some(counts(&e));
                testing::set_clock(Some(later));
            });
        }
        let reached = Rc::new(RefCell::new(false));
        {
            let reached = reached.clone();
            testing::set("BeforeLastAcquire", Some(o.gate.key()), move |_| {
                *reached.borrow_mut() = true;
            });
        }
        let calls = RefCell::new(Vec::new());
        let r = o.gate.close_by(
            Deadline::after(Duration::from_secs(5)),
            || None,
            |_| Check::Ready,
            |last, last_try| {
                let contended = matches!(last, Last::Contended(_));
                calls
                    .borrow_mut()
                    .push((contended, last_try, counts(&last.reason())));
                Final::Retry
            },
            || (),
        );
        assert_eq!(*blocked.borrow(), Some((0, 1)));
        assert!(*reached.borrow());
        assert_eq!(
            *calls.borrow(),
            [(true, false, (0, 1)), (true, true, (0, 1))]
        );
        match r {
            Err(e) => assert_eq!(counts(&e), (0, 1)),
            Ok(_) => panic!("closed while a lease lives"),
        }
        assert!(!o.gate.is_closed());

        // The lease goes right before the last acquire: that one closes.
        testing::clear();
        testing::set_clock(Some(base));
        testing::set("GateRoundBlocked", Some(o.gate.key()), move |_| {
            testing::set_clock(Some(later));
        });
        let lease = RefCell::new(Some(lease));
        testing::set("BeforeLastAcquire", Some(o.gate.key()), move |_| {
            drop(lease.borrow_mut().take());
        });
        let r = o.gate.close_by(
            Deadline::after(Duration::from_secs(5)),
            || None,
            |_| Check::Ready,
            |_, _| Final::Retry,
            || 3,
        );
        testing::clear();
        assert_eq!(r.unwrap(), Some(3));
        assert!(o.gate.is_closed());
    }

    #[test]
    fn lease_is_send_and_holds_a_user() {
        fn send<T: Send>() {}
        send::<Lease<crate::dfs::MountRef>>();
        let f = fixture();
        let dfs = f.mount();
        let pass = dfs.mount.gate().enter(false).unwrap();
        let lease = Lease::new(&dfs.mount, &pass).unwrap();
        drop(pass);
        let (go_tx, go_rx) = signal();
        let (moved_tx, moved_rx) = signal();
        let t = std::thread::spawn(move || {
            let lease = lease;
            moved_tx.send(()).unwrap();
            wait(&go_rx);
            drop(lease);
        });
        wait(&moved_rx);
        drop(dfs);
        assert_eq!(f.calls("dfs_umount"), 0);
        go_tx.send(()).unwrap();
        t.join().unwrap();
        assert_eq!(f.calls("dfs_umount"), 1);
    }

    #[test]
    fn deadline_is_one_and_absolute() {
        // No end.
        let d = Deadline::after(Duration::MAX);
        assert!(!d.expired());
        let f = fixture();
        f.cont.close(Duration::MAX).unwrap();

        // A clock that stands still until the test moves it.
        let t = Duration::from_secs(5);
        let f = fixture();
        let b = f.mount();
        let m = core(&b);
        let file = Arc::new(b.create("/f").unwrap());
        let pause = f.mem.pause_next("dfs_get_size");
        let size = {
            let file = file.clone();
            std::thread::spawn(move || file.size())
        };
        assert!(pause.wait_entered(LIMIT));
        let base = Instant::now();
        let later = base + t + Duration::from_secs(1);
        let (mg, cg) = (m.gate().key(), f.conn().gate.key());
        let waits = |g: &Gate| g.waits.load(Ordering::SeqCst);

        // The close of the mount.
        testing::set_clock(Some(base));
        testing::set("BeforeSleep", Some(mg), move |_| {
            testing::set_clock(Some(later))
        });
        testing::start_notes();
        let before = waits(m.gate());
        assert!(matches!(b.close(t), Err(Error::Busy { .. })));
        let notes = testing::take_notes();
        let id = made(&notes, "mount");
        let seen = checks(&notes, mg);
        assert!(!seen.is_empty());
        assert!(seen.iter().all(|(i, _)| *i == id), "{notes:?}");
        assert_eq!(waits(m.gate()), before + 1);

        // The close of the container: the mount gate is tried once per
        // pass with a deadline that has passed.
        testing::set_clock(Some(base));
        testing::set("BeforeSleep", Some(cg), move |_| {
            testing::set_clock(Some(later))
        });
        testing::must_expire(Some(mg));
        testing::start_notes();
        let (before_c, before_m) = (waits(&f.conn().gate), waits(m.gate()));
        assert!(matches!(f.cont.close(t), Err(Error::Busy { .. })));
        let notes = testing::take_notes();
        testing::must_expire(None);
        testing::set_clock(None);
        let id = made(&notes, "cont");
        let seen = checks(&notes, cg);
        assert!(!seen.is_empty());
        assert!(seen.iter().all(|(i, _)| *i == id), "{notes:?}");
        let mut handed = 0;
        for (i, n) in notes.iter().enumerate() {
            if let Note::Handed(h) = *n {
                handed += 1;
                let next = notes[i + 1..].iter().find_map(|n| match *n {
                    Note::Check(g, id, expired) if g == mg => Some((id, expired)),
                    _ => None,
                });
                assert_eq!(next, Some((h, true)), "{notes:?}");
            }
        }
        assert!(handed >= 2, "{notes:?}");
        assert_eq!(waits(&f.conn().gate), before_c + 1);
        assert_eq!(waits(m.gate()), before_m);
        pause.release();
        size.join().unwrap().unwrap();

        // A teardown that panics.
        let g = Gate::new();
        let r = catch_unwind(AssertUnwindSafe(|| {
            g.close_by(
                Deadline::after(Duration::from_secs(1)),
                || None,
                |_| Check::Ready,
                |last, _| Final::Error(last.reason()),
                || -> () { panic!("teardown") },
            )
        }));
        assert!(r.is_err());
        assert_eq!(g.closers(), 0);
        assert!(g.is_closed());

        // A check that panics.
        let g = Gate::new();
        let r = catch_unwind(AssertUnwindSafe(|| {
            g.close_by(
                Deadline::after(Duration::from_secs(1)),
                || None,
                |_| -> Check { panic!("check") },
                |last, _| Final::Error(last.reason()),
                || (),
            )
        }));
        assert!(r.is_err());
        assert_eq!(g.closers(), 0);
        assert!(g.enter(false).is_ok());
    }
}
