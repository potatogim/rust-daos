// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! [`close_all`] and [`shutdown`]: close every pool and container handle of
//! the process that can be closed, within a timeout.
//!
//! A call closes admission (new connects, opens and mounts get
//! [`Error::ShuttingDown`]), waits for creations in progress, copies the
//! registry's list of native handles, and gives one job to the helper
//! thread of the backend: it tries every container, then every pool, once
//! without waiting, and then once more, waiting until the deadline, those
//! that were busy. The caller waits for the job until the deadline and then
//! reports from the records of the handles. A `close_all` gives admission
//! back when it returns; a `shutdown` keeps it closed.
//!
//! Each handle is one item. Before an item is tried its generation is
//! taken (cleanup state "being cleaned"), so it is not shared and gets no
//! child meanwhile, and two calls never close one generation at once. A
//! close that panics leaves the generation "unknown": its handle is kept
//! open for good and nothing closes it again.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;

use crate::conn::{cleanup, life, ContConn, Deferred, Native, PoolConn, Registry, Weakly};
use crate::error::{Error, Result, HELPER_THREAD};
use crate::fork::{OwnerView, Stamp, OWNER};
use crate::gate::Deadline;
use crate::helper::HelperStats;

/// What [`close_all`] or [`shutdown`] did, read from the records of the
/// native handles that existed when the call copied the registry's list.
#[non_exhaustive]
#[derive(Debug, Clone, Default)]
pub struct CloseReport {
    /// DFS mounts whose `dfs_umount` succeeded during the call (by any
    /// thread), counted on the containers of the list.
    pub mounts_closed: usize,
    /// Container handles that were open at the start and closed at the end.
    pub containers_closed: usize,
    /// Pool handles that were open at the start and closed at the end.
    pub pools_closed: usize,
    /// Handles of the list that were still open at the end, and the DFS
    /// mounts of those containers not unmounted.
    pub remaining: Remaining,
    /// Creations (connects, opens, mounts) still in progress when the call
    /// stopped waiting for them.
    pub pending_creations: usize,
    /// Handles whose close had started and had not ended when the report
    /// was made (the deadline came first); they end on the helper thread.
    pub teardown_unfinished: usize,
    /// The deadline had passed when the report was made while a handle was
    /// still to be tried, being tried or to be tried again, or creations
    /// were pending.
    pub timed_out: bool,
    /// The first error of this call that is not a [`Error::Busy`], else
    /// the first `Busy`. [`Error::Unsupported`] with `what` "the helper
    /// thread" when no thread could run the closes (nothing was closed;
    /// the next call tries again).
    pub first_error: Option<Error>,
}

/// Handles that stayed open, see [`CloseReport::remaining`].
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Remaining {
    /// DFS mounts not unmounted, on the remaining containers and the
    /// closed ones of the list.
    pub mounts: usize,
    /// Container handles still open, closing or kept open for good.
    pub containers: usize,
    /// Pool handles still open, closing or kept open for good.
    pub pools: usize,
    /// Native event queues the crate tracks that are not destroyed, read
    /// once when the report is made (the counter
    /// [`Stats::queues_open`](crate::Stats::queues_open)): open queues,
    /// queues with work in flight, queues whose destroy is still to come or
    /// failed, and queues of a failed creation that are not cleaned up yet.
    /// A call neither closes nor destroys a queue. 0 without feature `eq`.
    pub queues: usize,
}

/// Close every pool and container handle of the loaded library that can be
/// closed, waiting at most `timeout`; then accept new connects again.
///
/// While the call runs, pool connects, container opens, DFS mounts, new event
/// queues and submits to queues are not admitted: they return
/// [`Error::ShuttingDown`], or the error of an argument check made before.
/// That includes connects, opens and mounts that began before it and finish
/// after it began (what they had made is closed again). A submit admitted
/// before the call goes on. Handles that are open go on working, also for
/// opening files, objects and transactions. The call waits for creations in
/// progress, then the helper thread of the library tries every container
/// handle and then every pool handle once without waiting, and the ones that
/// were busy once more, waiting until the deadline. A handle that is used at
/// the deadline (a running call, an open transaction, a DFS mount with a
/// call), or kept open for good (see
/// [`Container::close`](crate::Container::close)), stays open and is counted
/// in [`CloseReport::remaining`]. Retired connections are closed as well.
///
/// The timeout bounds the wait for creations, the wait for the helper
/// thread, and inside each close the waits for gates, calls, transactions
/// and unmounts of other threads. A native call that has begun is not cut
/// short: a close that started goes on on the helper thread after the call
/// returned ([`CloseReport::teardown_unfinished`]). Trying every handle
/// once before any waiting keeps one busy handle from using the whole
/// timeout; it does not help when a native call hangs. A started close of a
/// container includes the disconnect of its pool when it held the pool's
/// last reference. `Duration::ZERO` closes nothing and only reports. A
/// call with nothing to close, or whose job no thread can run, returns at
/// once.
///
/// Releases of files that were closed while still in use, and unmounts
/// handed to the helper thread, that have not run yet run in the job of a
/// call with time left, after every handle was tried once; such work alone
/// is reason enough for a job. It is not part of the report:
/// [`Stats::deferred_pending`](crate::Stats::deferred_pending) shows what is
/// left.
///
/// The helper thread ("daos-helper") is started at the first call that has
/// work for it. When it cannot be started, the result is `Ok` with
/// [`CloseReport::first_error`] set and nothing closed.
///
/// `Ok` means that the report was made, not that everything is closed. Event
/// queues are not closed (see [`Remaining::queues`]).
///
/// Not for signal handlers. Nothing is forced: no handle is closed under a
/// running call.
///
/// ```no_run
/// # fn main() -> daos::Result<()> {
/// let report = daos::close_all(std::time::Duration::from_secs(30))?;
/// if let Some(e) = &report.first_error {
///     eprintln!("daos: {e}");
/// }
/// if report.timed_out || report.remaining != daos::Remaining::default() {
///     eprintln!("daos: not everything is closed: {report:?}");
/// }
/// # Ok(()) }
/// ```
///
/// # Errors
///
/// [`Error::Forked`] in a refused fork child, [`Error::NotInitialized`]
/// before [`init`](crate::init). Neither takes a lock or claims anything.
pub fn close_all(timeout: Duration) -> Result<CloseReport> {
    let (registry, stamp) = loaded()?;
    Ok(close_all_on(registry, stamp, timeout, false))
}

/// [`close_all`], and new connects are refused for the rest of the process.
///
/// No later pool connect, container open or DFS mount of the loaded library,
/// no new event queue and no submit to one is admitted: they return
/// [`Error::ShuttingDown`], or the error of an argument check made before.
/// Handles that stayed open keep working, also for opening files, objects and
/// transactions. Before [`init`](crate::init) and in a refused fork child it
/// returns an empty report and changes nothing; `init` works afterwards as
/// before in a process that was not refused.
///
/// # At the end of the process
///
/// A process that ends inside a DAOS call leaves the reply of the servers
/// behind. The servers try to deliver it for up to two minutes, and a new
/// process of the same node that gets the same port takes it for a reply to
/// itself: it can find existing keys missing, get errors such as
/// `DER_CANCELED`, or crash.
///
/// When `main` returns or [`std::process::exit`] is called after a successful
/// [`init`](crate::init), the crate therefore lets no other thread begin a DAOS
/// call: the thread stops where it is. The crate waits for the calls and the
/// operations of event queues in progress, at most five seconds, and then the
/// process ends. A function registered with `atexit` before `init` runs after
/// that wait and can still use DAOS. When such a function closes a pool,
/// container, mount or event queue or calls [`close_all`] or `shutdown`, or when
/// the process still runs ten seconds later, the stopped threads go on. Nothing
/// waits in a process that is killed, aborts or calls `_exit`.
///
/// To wait longer, or to learn whether everything ended, stop the threads that
/// use DAOS, or wait for them, and call `shutdown`. When, after a successful
/// [`init`](crate::init), [`CloseReport::timed_out`] is false,
/// [`CloseReport::remaining`] equals `Remaining::default()` and
/// [`CloseReport::first_error`] is `None`, no call that uses a pool, container or
/// mount handle of the crate runs any more, and none is made later. Calls that
/// need no handle, such as [`ObjectClass::name`](crate::ObjectClass::name),
/// still go to libdaos.
///
/// When a call does not end in time, for example because a server does not
/// answer, the cleanup stays incomplete and the process ends beside the call.
/// Destructors of the C libraries then run while it goes on. The crate tries
/// to keep the network plugins of mercury loaded, whose code such a call can be
/// running; another destructor may still free what the call uses.
pub fn shutdown(timeout: Duration) -> CloseReport {
    match loaded() {
        Ok((registry, stamp)) => close_all_on(registry, stamp, timeout, true),
        Err(_) => CloseReport::default(),
    }
}

/// The registry and stamp of the loaded library, read from the published
/// runtime without a claim.
fn loaded() -> Result<(&'static Registry, Stamp)> {
    let rt = crate::runtime::published_runtime();
    if OWNER.view() == OwnerView::Refused {
        let fallback = Error::Forked {
            created_pid: 0,
            current_pid: crate::fork::pid(),
        };
        return Err(match rt {
            Some(rt) => rt.stamp.check_cold().err().unwrap_or(fallback),
            None => fallback,
        });
    }
    match rt {
        Some(rt) => {
            rt.stamp.check_cold()?;
            Ok((rt.backend.registry(), rt.stamp))
        }
        None => Err(Error::NotInitialized),
    }
}

/// Where one item stands.
#[derive(Debug, Clone)]
pub(crate) enum Stage {
    /// Not tried yet.
    Queued,
    /// A try is running.
    Started,
    /// The first try ended in this `Busy`; a second may follow.
    Retry(Error),
    /// Done, with the error of the close if any.
    Done(Option<Error>),
    /// Held or left by someone else: its cleanup state was not normal.
    Skipped,
    /// Its close panicked.
    Unknown,
    /// The call had no thread to run it.
    NotRun,
}

/// One handle of a call.
#[derive(Clone)]
pub(crate) struct Item {
    conn: Weakly,
    native: Arc<Native>,
    pub(crate) stage: Stage,
}

/// The state a call shares with its job.
pub(crate) struct Progress {
    pub(crate) items: Vec<Item>,
    cancelled: bool,
    finished: bool,
}

/// One call of `close_all`.
pub(crate) struct Call {
    pub(crate) state: Mutex<Progress>,
    done: Condvar,
}

impl Call {
    pub(crate) fn lock(&self) -> MutexGuard<'_, Progress> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// A record of the list and its values when the call copied it.
struct Start {
    native: Arc<Native>,
    is_pool: bool,
    life: u8,
    unmounted: u64,
}

/// Gives this call's own admission count back, on every path. The last
/// call to leave asks for the orphan job when queues of failed creations
/// are listed.
struct GiveBack<'a>(&'a Registry, Stamp, bool);

impl Drop for GiveBack<'_> {
    fn drop(&mut self) {
        let mut inner = self.0.lock();
        inner.closing_all -= 1;
        // After shutdown the queues refuse submits for good.
        #[cfg(feature = "eq")]
        if !self.2 {
            self.0.submits_closed.fetch_sub(1, Ordering::SeqCst);
        }
        #[cfg(not(feature = "eq"))]
        let _ = self.2;
        #[cfg(feature = "eq")]
        let orphans = {
            let mut lists = self.0.deferred.queues();
            lists.calls -= 1;
            lists.calls == 0 && !lists.orphans.is_empty()
        };
        drop(inner);
        self.0.changed.notify_all();
        #[cfg(all(test, feature = "mock"))]
        self.0.hook("AdmissionReopened", &());
        #[cfg(feature = "eq")]
        if orphans {
            self.0.ask_orphans(self.1);
        }
        #[cfg(not(feature = "eq"))]
        let _ = self.1;
    }
}

/// [`close_all`] (`terminal`: [`shutdown`]) on `registry`, whose helper
/// belongs to the process of `stamp`. The caller checked the process.
pub(crate) fn close_all_on(
    registry: &Registry,
    stamp: Stamp,
    timeout: Duration,
    terminal: bool,
) -> CloseReport {
    let deadline = Deadline::after(timeout);
    #[cfg(all(test, feature = "mock"))]
    crate::gate::testing::note(crate::gate::testing::Note::Made("close_all", deadline.id));
    crate::ending::release();
    {
        let mut inner = registry.lock();
        inner.closing_all += 1;
        // From here until the call leaves no queue of a failed creation is
        // destroyed.
        #[cfg(feature = "eq")]
        {
            registry.deferred.queues().calls += 1;
            registry.submits_closed.fetch_add(1, Ordering::SeqCst);
        }
        if terminal {
            inner.shut_down = true;
        }
        inner.admission_epoch += 1;
    }
    registry.changed.notify_all();
    let _give_back = GiveBack(registry, stamp, terminal);
    // Every queue refuses submits from the store above. Wait out the
    // submits that read the flag before it, so that each accepted one is
    // seen as work in flight on its mount from here on.
    #[cfg(feature = "eq")]
    crate::eq::pass_queues(registry);

    #[cfg(all(test, feature = "mock"))]
    registry.hook("WaitingForCreations", &());
    let pending_creations = {
        let inner = registry.lock();
        let inner = deadline.wait(&registry.changed, inner, |i| i.creating == 0);
        inner.creating
    };

    let entries: Vec<(Arc<Native>, Weakly)> = {
        let inner = registry.lock();
        inner
            .entries
            .iter()
            .map(|e| (Arc::clone(&e.native), e.conn.clone()))
            .collect()
    };
    let starts: Vec<Start> = entries
        .iter()
        .map(|(n, c)| Start {
            native: Arc::clone(n),
            is_pool: matches!(c, Weakly::Pool(_)),
            life: n.life.load(Ordering::SeqCst),
            unmounted: n.unmounted.load(Ordering::SeqCst),
        })
        .collect();
    #[cfg(all(test, feature = "mock"))]
    registry.hook("AfterSnapshot", &());

    // Containers first, then pools.
    let mut items: Vec<Item> = Vec::new();
    for pools in [false, true] {
        for (s, (n, c)) in starts.iter().zip(&entries) {
            if s.is_pool == pools && s.life != life::CLOSED {
                items.push(Item {
                    conn: c.clone(),
                    native: Arc::clone(n),
                    stage: Stage::Queued,
                });
            }
        }
    }

    let mut start_error = None;
    // With no item the job runs only its work step.
    if !deadline.expired() && (!items.is_empty() || registry.deferred.has_work()) {
        match registry.helper(stamp) {
            Some(helper) => {
                let call = Arc::new(Call {
                    state: Mutex::new(Progress {
                        items,
                        cancelled: false,
                        finished: false,
                    }),
                    done: Condvar::new(),
                });
                #[cfg(all(test, feature = "mock"))]
                registry.hook("CallMade", &Arc::downgrade(&call));
                let job = make_job(
                    Arc::clone(&call),
                    deadline,
                    Arc::clone(helper.stats()),
                    Arc::clone(&registry.deferred),
                    #[cfg(all(test, feature = "mock"))]
                    Arc::clone(&registry.hooks),
                );
                match helper.submit(job) {
                    Ok(ticket) => {
                        let st = call.lock();
                        let mut st = deadline.wait(&call.done, st, |p| p.finished);
                        st.cancelled = true;
                        items = std::mem::take(&mut st.items);
                        drop(st);
                        drop(helper.withdraw(ticket));
                    }
                    Err(job) => {
                        drop(job);
                        items = std::mem::take(&mut call.lock().items);
                        not_run(&mut items, &mut start_error);
                    }
                }
            }
            None => not_run(&mut items, &mut start_error),
        }
    }
    report(
        &starts,
        &items,
        pending_creations,
        start_error,
        &deadline,
        registry,
    )
}

/// No thread can run the job: every item is marked as not run.
fn not_run(items: &mut [Item], start_error: &mut Option<Error>) {
    for i in items {
        i.stage = Stage::NotRun;
    }
    *start_error = Some(Error::Unsupported {
        what: HELPER_THREAD,
    });
}

/// A connection of an item, upgraded on the helper thread.
enum Strong {
    Pool(Arc<PoolConn>),
    Cont(Arc<ContConn>),
}

impl Strong {
    fn close_until(&self, deadline: Deadline) -> Result<()> {
        match self {
            Strong::Pool(p) => p.close_until(deadline),
            Strong::Cont(c) => c.close_until(deadline),
        }
    }
}

/// Sets `finished` and wakes the caller when the job ends, however.
struct Finished(Arc<Call>);

impl Drop for Finished {
    fn drop(&mut self) {
        self.0.lock().finished = true;
        self.0.done.notify_all();
    }
}

/// The job of one call, for the helper thread.
fn make_job(
    call: Arc<Call>,
    deadline: Deadline,
    stats: Arc<HelperStats>,
    deferred: Arc<Deferred>,
    #[cfg(all(test, feature = "mock"))] hooks: Arc<crate::conn::Hooks>,
) -> crate::helper::Job {
    #[cfg(all(test, feature = "mock"))]
    let ctx = crate::gate::testing::context();
    // What the job needs of each item, kept in hand: after the caller
    // took the list away, a try in progress still ends and restores the
    // cleanup state, and nothing is written into the list.
    let hand: Vec<(Weakly, Arc<Native>)> = call
        .lock()
        .items
        .iter()
        .map(|i| (i.conn.clone(), Arc::clone(&i.native)))
        .collect();
    Box::new(move || {
        #[cfg(all(test, feature = "mock"))]
        let _ctx = Adopted(Some(crate::gate::testing::adopt(ctx)));
        let finished = Finished(Arc::clone(&call));
        let job = Job {
            call: &call,
            hand: &hand,
            deadline,
            stats: &stats,
            deferred: &deferred,
            #[cfg(all(test, feature = "mock"))]
            hooks: &hooks,
        };
        job.run();
        drop(finished);
    })
}

/// Restores the test context of the helper thread.
#[cfg(all(test, feature = "mock"))]
struct Adopted(Option<crate::gate::testing::Context>);

#[cfg(all(test, feature = "mock"))]
impl Drop for Adopted {
    fn drop(&mut self) {
        if let Some(prev) = self.0.take() {
            crate::gate::testing::adopt(prev);
        }
    }
}

struct Job<'a> {
    call: &'a Call,
    hand: &'a [(Weakly, Arc<Native>)],
    deadline: Deadline,
    stats: &'a HelperStats,
    deferred: &'a Deferred,
    #[cfg(all(test, feature = "mock"))]
    hooks: &'a crate::conn::Hooks,
}

impl Job<'_> {
    fn run(&self) {
        let n = self.hand.len();
        // Pass 1: every item once, without waiting.
        for i in 0..n {
            if !self.try_item(i, Deadline::passed(), 1) {
                return;
            }
        }
        // Listed work, before any waiting.
        if !self.run_work() {
            return;
        }
        // Pass 2: containers that were busy, waiting until the deadline.
        let is_pool = |i: usize| matches!(self.hand[i].0, Weakly::Pool(_));
        for i in self.retrying(|i| !is_pool(i)) {
            if !self.try_item(i, self.deadline, 2) {
                return;
            }
        }
        // Then pools that were busy: waiting only when every container of
        // them is closed; not again when one is kept open for good.
        for i in self.retrying(is_pool) {
            let pool = &self.hand[i].1;
            let lives: Vec<u8> = self
                .hand
                .iter()
                .filter(|(_, n)| n.parent.as_ref().is_some_and(|p| Arc::ptr_eq(p, pool)))
                .map(|(_, n)| n.life.load(Ordering::SeqCst))
                .collect();
            if lives.contains(&life::KEPT) {
                continue;
            }
            let wait = lives.iter().all(|l| *l == life::CLOSED);
            let d = if wait {
                self.deadline
            } else {
                Deadline::passed()
            };
            if !self.try_item(i, d, 2) {
                return;
            }
        }
    }

    /// Run the listed work of the helper, one item at a time. Before each
    /// item the call's state lock is taken and the job stops for good when
    /// the call was given up or its deadline has passed; the item is taken
    /// inside that lock and run after it was released. False when the job
    /// stops for good.
    fn run_work(&self) -> bool {
        loop {
            let item = {
                let st = self.call.lock();
                #[cfg(all(test, feature = "mock"))]
                self.hooks.run("BeforeWork", &());
                if st.cancelled || self.deadline.expired() {
                    return false;
                }
                self.deferred.take_work()
            };
            let Some(item) = item else {
                return true;
            };
            #[cfg(all(test, feature = "mock"))]
            self.hooks.run("WorkTaken", &());
            self.deferred.run(item);
        }
    }

    /// The items in `Retry` that `which` selects, in list order.
    fn retrying(&self, which: impl Fn(usize) -> bool) -> Vec<usize> {
        let st = self.call.lock();
        st.items
            .iter()
            .enumerate()
            .filter(|(i, it)| matches!(it.stage, Stage::Retry(_)) && which(*i))
            .map(|(i, _)| i)
            .collect()
    }

    /// Try item `i` once with `gate` as the deadline of its close. False
    /// when the job stops for good (the call was given up or its deadline
    /// has passed).
    fn try_item(&self, i: usize, gate: Deadline, pass: u8) -> bool {
        #[cfg(all(test, feature = "mock"))]
        self.hooks.run("BeforeItemStart", &i);
        let (conn, native) = &self.hand[i];
        {
            let mut st = self.call.lock();
            // In the same lock that marks the item started.
            if st.cancelled || self.deadline.expired() {
                return false;
            }
            let taken = native.cleanup.compare_exchange(
                cleanup::NORMAL,
                cleanup::CLEANING,
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
            if taken.is_err() {
                st.items[i].stage = Stage::Skipped;
                return true;
            }
            st.items[i].stage = Stage::Started;
        }
        let strong = match conn {
            Weakly::Pool(w) => w.upgrade().map(Strong::Pool),
            Weakly::Cont(w) => w.upgrade().map(Strong::Cont),
        };
        #[cfg(all(test, feature = "mock"))]
        self.hooks
            .run("HelperItemStarted", &(native.generation, pass));
        #[cfg(not(all(test, feature = "mock")))]
        let _ = pass;
        // The reference stays outside the unwind: on a panic the state is
        // published before it is dropped.
        let outcome = match &strong {
            None => Ok(Ok(())),
            Some(s) => catch_unwind(AssertUnwindSafe(|| s.close_until(gate))),
        };
        let stage = match outcome {
            Ok(r) => {
                if native.life.load(Ordering::SeqCst) == life::OPEN {
                    native.cleanup.store(cleanup::NORMAL, Ordering::SeqCst);
                }
                match r {
                    Err(e @ Error::Busy { .. }) if pass == 1 => Stage::Retry(e),
                    r => Stage::Done(r.err()),
                }
            }
            Err(_) => {
                keep_unknown(native);
                if let Some(p) = &native.parent {
                    // The disconnect of the last pool reference was under
                    // way.
                    if p.life.load(Ordering::SeqCst) == life::CLOSING {
                        keep_unknown(p);
                    }
                }
                self.stats.panics.fetch_add(1, Ordering::SeqCst);
                Stage::Unknown
            }
        };
        #[cfg(all(test, feature = "mock"))]
        let last = !matches!(stage, Stage::Retry(_));
        {
            let mut st = self.call.lock();
            if !st.cancelled {
                st.items[i].stage = stage;
            }
        }
        drop(strong);
        #[cfg(all(test, feature = "mock"))]
        if last {
            self.hooks.run("HelperItemDone", &native.generation);
        }
        true
    }
}

/// A close of this generation panicked: nothing closes it again, and its
/// handle is kept open for good unless it was closed.
fn keep_unknown(n: &Native) {
    n.cleanup.store(cleanup::UNKNOWN, Ordering::SeqCst);
    if n.life.load(Ordering::SeqCst) != life::CLOSED {
        n.life.store(life::KEPT, Ordering::SeqCst);
    }
}

/// The report of a call (see [`CloseReport`]).
fn report(
    starts: &[Start],
    items: &[Item],
    pending_creations: usize,
    start_error: Option<Error>,
    deadline: &Deadline,
    registry: &Registry,
) -> CloseReport {
    let mut r = CloseReport {
        pending_creations,
        ..CloseReport::default()
    };
    r.remaining.queues = registry.gauges.queues_open.load(Ordering::SeqCst);
    for s in starts {
        let end = s.native.life.load(Ordering::SeqCst);
        let closed = s.life != life::CLOSED && end == life::CLOSED;
        if s.is_pool {
            r.pools_closed += usize::from(closed);
            r.remaining.pools += usize::from(end != life::CLOSED);
        } else {
            r.containers_closed += usize::from(closed);
            r.remaining.containers += usize::from(end != life::CLOSED);
            let unmounted = s.native.unmounted.load(Ordering::SeqCst);
            r.mounts_closed += usize::try_from(unmounted - s.unmounted).unwrap_or(usize::MAX);
            r.remaining.mounts += s.native.mounts.load(Ordering::SeqCst);
        }
    }
    let mut waiting = pending_creations > 0;
    let mut errors: Vec<Error> = Vec::new();
    for it in items {
        match &it.stage {
            Stage::Queued => waiting = true,
            Stage::Started => {
                waiting = true;
                r.teardown_unfinished += 1;
            }
            Stage::Retry(e) => {
                waiting = true;
                errors.push(e.clone());
            }
            Stage::Done(Some(e)) => errors.push(e.clone()),
            Stage::Done(None) | Stage::Skipped | Stage::Unknown | Stage::NotRun => {}
        }
    }
    errors.extend(start_error);
    let busy = |e: &Error| matches!(e, Error::Busy { .. });
    r.first_error = errors
        .iter()
        .find(|e| !busy(e))
        .or_else(|| errors.first())
        .cloned();
    r.timed_out = deadline.expired() && waiting;
    r
}

#[cfg(all(test, feature = "mock"))]
mod tests {
    use super::*;
    use crate::conn::support::{busy, core, signal, wait, work_listed, LIMIT, ZERO};
    use crate::cont::{Container, ContainerOptions};
    use crate::dfs::{Consistency, MountOptions};
    use crate::gate::testing::{self, Note};
    use crate::mock::{MemDfs, PauseHandle};
    use crate::pool::PoolOptions;
    use crate::sys::api::Raw;
    use crate::tx::TxMode;
    use crate::{Dfs, File, Pool};
    use std::sync::mpsc::{Receiver, SyncSender};
    use std::thread::JoinHandle;
    use std::time::Instant;

    const T5: Duration = Duration::from_secs(5);
    const HOUR: Duration = Duration::from_secs(3600);

    fn backend() -> Arc<MemDfs> {
        testing::clear();
        Arc::new(MemDfs::new())
    }

    fn hooks(m: &MemDfs) -> &crate::conn::Hooks {
        &m.registry().hooks
    }

    fn pool(m: &Arc<MemDfs>, name: &str) -> Pool {
        Pool::connect_mock(m.clone(), &PoolOptions::new(name)).unwrap()
    }

    fn cont(m: &Arc<MemDfs>, pool: &str, name: &str) -> Container {
        Container::open_mock(m.clone(), &ContainerOptions::new(pool, name)).unwrap()
    }

    fn submitted(m: &MemDfs) -> u64 {
        m.registry()
            .helper_made()
            .map_or(0, |h| h.stats().submitted.load(Ordering::SeqCst))
    }

    fn panics(m: &MemDfs) -> u64 {
        m.registry()
            .helper_made()
            .map_or(0, |h| h.stats().panics.load(Ordering::SeqCst))
    }

    /// Stand the clock of this thread still; returns the instant.
    fn still() -> Instant {
        let t = Instant::now();
        testing::set_clock(Some(t));
        t
    }

    /// A thread that shares the clock of the calling thread.
    fn sharing<R: Send + 'static>(f: impl FnOnce() -> R + Send + 'static) -> JoinHandle<R> {
        let ctx = testing::context();
        std::thread::spawn(move || {
            testing::adopt(ctx);
            f()
        })
    }

    fn life_of(c: &Container) -> u8 {
        c.conn.life.load(Ordering::SeqCst)
    }

    fn remaining(r: &CloseReport) -> (usize, usize, usize) {
        (
            r.remaining.mounts,
            r.remaining.containers,
            r.remaining.pools,
        )
    }

    fn closed(r: &CloseReport) -> (usize, usize, usize) {
        (r.mounts_closed, r.containers_closed, r.pools_closed)
    }

    fn is_busy(e: &Option<Error>) -> bool {
        matches!(e, Some(Error::Busy { .. }))
    }

    /// A size call of a new file of `d`, parked inside the mock.
    fn park_size(m: &MemDfs, d: &Dfs, name: &str) -> (PauseHandle, JoinHandle<Result<u64>>, File) {
        let file = d.create(name).unwrap();
        let f2 = d.open(name).unwrap();
        let pause = m.pause_next("dfs_get_size");
        let t = std::thread::spawn(move || f2.size());
        assert!(pause.wait_entered(LIMIT));
        (pause, t, file)
    }

    /// A hook that signals `tx` and waits for `rx`.
    fn stop_at(tx: SyncSender<()>, rx: Receiver<()>) -> impl FnMut(&dyn std::any::Any) + Send {
        move |_| {
            tx.send(()).unwrap();
            wait(&rx);
        }
    }

    #[test]
    fn close_all_closes_children_before_parents() {
        let m = backend();
        still();
        let p1 = pool(&m, "p1");
        let p2 = pool(&m, "p2");
        let c1 = p1.open_container("c1").unwrap();
        let c2 = p1.open_container("c2").unwrap();
        let c3 = p2.open_container("c3").unwrap();
        let d1 = c1.mount_dfs().unwrap();
        let d3 = c3.mount_dfs().unwrap();
        let started = Arc::new(Mutex::new(Vec::new()));
        {
            let started = started.clone();
            hooks(&m).record("HelperItemStarted", move |a| {
                let (g, _) = a.downcast_ref::<(u64, u8)>().unwrap();
                started.lock().unwrap().push(*g);
            });
        }
        let r = m.close_all(T5);
        assert_eq!(closed(&r), (2, 3, 2), "{r:?}");
        assert_eq!(remaining(&r), (0, 0, 0));
        assert!(!r.timed_out && r.first_error.is_none() && r.teardown_unfinished == 0);
        let conts = [c1.generation(), c2.generation(), c3.generation()];
        let pools = [p1.generation(), p2.generation()];
        let order = started.lock().unwrap().clone();
        let last_cont = order.iter().rposition(|g| conts.contains(g)).unwrap();
        let first_pool = order.iter().position(|g| pools.contains(g)).unwrap();
        assert!(last_cont < first_pool, "{order:?}");
        // In the log: each unmount returned before its container's close
        // began, and each of those before its pool's disconnect.
        let log = m.log();
        let at = |op: &str, cookie: u64, entered: bool| {
            log.iter()
                .position(|l| l.op == op && l.cookie == cookie && l.returned.is_none() == entered)
                .unwrap_or_else(|| panic!("{op} {cookie:#x} not in the log"))
        };
        for (d, c, p) in [(&d1, &c1, &p1), (&d3, &c3, &p2)] {
            let umount = at("dfs_umount", core(d).cookie(), false);
            let close = at("daos_cont_close", c.conn.coh.cookie, true);
            assert!(umount < close);
            let closed = at("daos_cont_close", c.conn.coh.cookie, false);
            assert!(closed < at("daos_pool_disconnect", p.conn.poh.cookie, true));
        }
        assert!(pool(&m, "p1").generation() > p1.generation());
        assert!(cont(&m, "p2", "c3").generation() > c3.generation());
        drop(c2);
    }

    #[test]
    fn close_all_includes_retired_generations() {
        let m = backend();
        let p = pool(&m, "p");
        let c = p.open_container("c").unwrap();
        c.retire();
        let q = pool(&m, "q");
        q.retire();
        let r = m.close_all(T5);
        assert_eq!(closed(&r), (0, 1, 2), "{r:?}");
        assert_eq!(remaining(&r), (0, 0, 0));
        assert!(c.is_closed() && p.is_closed() && q.is_closed());
    }

    #[test]
    fn busy_handles_are_left_and_counted() {
        let m = backend();
        let base = still();
        let busy_c = cont(&m, "p", "busy");
        let d = busy_c.mount_dfs().unwrap();
        let idle = cont(&m, "q", "idle");
        let (pause, size, file) = park_size(&m, &d, "/f");
        let target = busy_c.generation();
        hooks(&m).record("HelperItemStarted", move |a| {
            if *a.downcast_ref::<(u64, u8)>().unwrap() == (target, 2) {
                testing::set_clock(Some(base + HOUR));
            }
        });
        // The call returns at its deadline while the second try of the
        // container may still run; it ends before the mount is used again.
        let (done_tx, done_rx) = signal();
        hooks(&m).record("HelperItemDone", move |a| {
            if *a.downcast_ref::<u64>().unwrap() == target {
                let _ = done_tx.try_send(());
            }
        });
        let r = m.close_all(T5);
        wait(&done_rx);
        assert_eq!(remaining(&r), (1, 1, 1), "{r:?}");
        assert_eq!(closed(&r), (0, 1, 1));
        assert!(is_busy(&r.first_error) && r.timed_out);
        assert!(idle.is_closed() && !busy_c.is_closed());
        pause.release();
        size.join().unwrap().unwrap();
        file.size().unwrap();
    }

    #[test]
    fn idle_handles_are_tried_before_any_waiting() {
        let m = backend();
        let base = still();
        let first = cont(&m, "p", "first");
        let d = first.mount_dfs().unwrap();
        let a = cont(&m, "p", "a");
        let b = cont(&m, "p", "b");
        let (pause, size, _file) = park_size(&m, &d, "/f");
        let seen = Arc::new(Mutex::new(None));
        {
            let seen = seen.clone();
            let (la, lb) = (Arc::clone(&a.conn.life), Arc::clone(&b.conn.life));
            let target = first.generation();
            hooks(&m).record("HelperItemStarted", move |x| {
                if *x.downcast_ref::<(u64, u8)>().unwrap() == (target, 2) {
                    *seen.lock().unwrap() =
                        Some((la.load(Ordering::SeqCst), lb.load(Ordering::SeqCst)));
                    testing::set_clock(Some(base + HOUR));
                }
            });
        }
        let r = m.close_all(T5);
        assert_eq!(*seen.lock().unwrap(), Some((life::CLOSED, life::CLOSED)));
        assert_eq!(r.containers_closed, 2);
        pause.release();
        size.join().unwrap().unwrap();
    }

    #[test]
    fn standing_error_does_not_make_the_pool_wait() {
        for fault in ["umount", "tx"] {
            let m = backend();
            still();
            let a = cont(&m, "p1", "a");
            match fault {
                "umount" => {
                    m.fail_next("dfs_umount", libc::EIO);
                    drop(a.mount_dfs().unwrap());
                }
                _ => {
                    let tx = a.tx(TxMode::ReadWrite).unwrap();
                    m.fail_next("daos_tx_close", -1012);
                    assert!(tx.close().is_err());
                }
            }
            let b = cont(&m, "p2", "b");
            let r = m.close_all(Duration::MAX);
            match (fault, &r.first_error) {
                ("umount", Some(Error::Dfs { errno, .. })) => assert_eq!(*errno, libc::EIO),
                ("tx", Some(Error::Daos { op, .. })) => assert_eq!(*op, "daos_tx_close"),
                other => panic!("{other:?}"),
            }
            assert_eq!(remaining(&r).1, 1);
            assert_eq!(remaining(&r).2, 1);
            assert_eq!(closed(&r).1, 1);
            assert_eq!(closed(&r).2, 1);
            assert!(!r.timed_out);
            assert!(b.is_closed() && !a.is_closed());
        }
    }

    #[test]
    fn release_error_does_not_hide_an_unmount() {
        let m = backend();
        let c = cont(&m, "p", "c");
        let d = c.mount_dfs().unwrap();
        let _file = d.create("/f").unwrap();
        m.fail_next("dfs_release", libc::EIO);
        let r = m.close_all(T5);
        assert_eq!(r.mounts_closed, 1, "{r:?}");
        assert_eq!(r.containers_closed, 1);
        match &r.first_error {
            Some(Error::Dfs { op, errno, .. }) => {
                assert_eq!((*op, *errno), ("dfs_release", libc::EIO))
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn unmounts_are_counted_not_netted() {
        let m = backend();
        let c = cont(&m, "p", "c");
        let d1 = c.mount_dfs().unwrap();
        core(&d1).retire();
        let pause = m.pause_next("dfs_mount");
        let t = {
            let c = c.clone();
            std::thread::spawn(move || c.mount_dfs().map(|_| ()))
        };
        assert!(pause.wait_entered(LIMIT));
        let (at_tx, at_rx) = signal();
        let (go_tx, go_rx) = signal();
        hooks(&m).set("WaitingForCreations", |_| {
            let now = testing::clock().unwrap();
            testing::set_clock(Some(now + HOUR));
        });
        hooks(&m).set("AfterSnapshot", stop_at(at_tx, go_rx));
        let native = Arc::clone(&c.conn.native);
        let closer = {
            let m = m.clone();
            std::thread::spawn(move || {
                still();
                m.close_all(T5)
            })
        };
        wait(&at_rx);
        assert_eq!(native.unmounted.load(Ordering::SeqCst), 0);
        assert_eq!(native.mounts.load(Ordering::SeqCst), 1);
        pause.release();
        assert!(matches!(t.join().unwrap(), Err(Error::ShuttingDown)));
        assert_eq!(native.unmounted.load(Ordering::SeqCst), 1);
        assert_eq!(native.mounts.load(Ordering::SeqCst), 1);
        go_tx.send(()).unwrap();
        let r = closer.join().unwrap();
        assert_eq!(r.mounts_closed, 1, "{r:?}");
        assert_eq!(r.remaining.mounts, 1);
        assert_eq!(r.pending_creations, 1);
        assert!(r.timed_out);
        assert_eq!(r.teardown_unfinished, 0);
        assert_eq!(submitted(&m), 0);
    }

    #[test]
    fn kept_and_fault_held_handles_are_remaining() {
        let m = backend();
        let p = pool(&m, "p");
        let k = p.open_container("k").unwrap();
        let f = p.open_container("f").unwrap();
        let n = p.open_container("n").unwrap();
        let tx = f.tx(TxMode::ReadWrite).unwrap();
        m.fail_next("daos_tx_close", -1012);
        assert!(tx.close().is_err());
        m.fail_next("daos_cont_close", -1012);
        let r = m.close_all(T5);
        assert_eq!(closed(&r), (0, 1, 0), "{r:?}");
        assert_eq!(remaining(&r), (0, 2, 1));
        assert_eq!(life_of(&k), life::KEPT);
        assert!(n.is_closed());
        let r = m.close_all(T5);
        assert_eq!(closed(&r), (0, 0, 0), "{r:?}");
        assert_eq!(remaining(&r), (0, 2, 1));
        drop(f);
    }

    #[test]
    fn connect_while_the_helper_unmounts_is_refused() {
        let m = backend();
        let _dfs = Dfs::connect_mock(m.clone()).unwrap();
        let c2 = cont(&m, "mock", "c2");
        let m2 = c2.mount_dfs().unwrap();
        let pause = m.pause_next("dfs_umount");
        let closer = {
            let m = m.clone();
            std::thread::spawn(move || m.close_all(T5))
        };
        assert!(pause.wait_entered(LIMIT));
        let calls = m.calls_total();
        assert!(matches!(
            Pool::connect_mock(m.clone(), &PoolOptions::new("q")),
            Err(Error::ShuttingDown)
        ));
        assert!(matches!(c2.mount_dfs(), Err(Error::ShuttingDown)));
        assert_eq!(m.calls_total(), calls);
        pause.release();
        closer.join().unwrap();
        drop(m2);
        pool(&m, "q");
    }

    #[test]
    fn waiter_for_a_key_sees_a_close_that_came_and_went() {
        let m = backend();
        let pause = m.pause_next("daos_pool_connect2");
        let creator = {
            let m = m.clone();
            std::thread::spawn(move || Pool::connect_mock(m, &PoolOptions::new("p")).map(|_| ()))
        };
        assert!(pause.wait_entered(LIMIT));
        let (waits_tx, waits_rx) = signal();
        let (woke_tx, woke_rx) = signal();
        let (go_tx, go_rx) = signal();
        hooks(&m).set("WaiterWaits", move |_| waits_tx.send(()).unwrap());
        hooks(&m).set("WaiterWoke", stop_at(woke_tx, go_rx));
        let waiter = {
            let m = m.clone();
            std::thread::spawn(move || Pool::connect_mock(m, &PoolOptions::new("p")).map(|_| ()))
        };
        wait(&waits_rx);
        let (reopened_tx, reopened_rx) = signal();
        hooks(&m).set("AdmissionReopened", move |_| reopened_tx.send(()).unwrap());
        m.close_all(ZERO);
        wait(&reopened_rx);
        wait(&woke_rx);
        go_tx.send(()).unwrap();
        assert!(matches!(waiter.join().unwrap(), Err(Error::ShuttingDown)));
        let disconnects = m.calls("daos_pool_disconnect");
        pause.release();
        assert!(matches!(creator.join().unwrap(), Err(Error::ShuttingDown)));
        assert_eq!(m.calls("daos_pool_disconnect"), disconnects + 1);
        assert_eq!(m.open_pool_handles(), 0);
        pool(&m, "p");
    }

    #[test]
    fn cold_connect_passes_its_epoch_down() {
        let m = backend();
        m.ensure_init().unwrap();
        let (at_tx, at_rx) = signal();
        let (go_tx, go_rx) = signal();
        hooks(&m).set("BeforeNestedLookup", stop_at(at_tx, go_rx));
        let t = {
            let m = m.clone();
            std::thread::spawn(move || Dfs::connect_mock(m).map(|_| ()))
        };
        wait(&at_rx);
        m.close_all(ZERO);
        go_tx.send(()).unwrap();
        assert!(matches!(t.join().unwrap(), Err(Error::ShuttingDown)));
        for op in ["daos_pool_connect2", "daos_cont_open2", "dfs_mount"] {
            assert_eq!(m.calls(op), 0, "{op}");
        }
    }

    #[test]
    fn close_during_a_probe_is_seen_after_it() {
        let m = backend();
        let c = cont(&m, "p", "c");
        m.fail_next("daos_cont_query", -1002);
        assert!(c.query().is_err());
        let pause = m.pause_next("daos_cont_query");
        let t = {
            let m = m.clone();
            std::thread::spawn(move || {
                Container::open_mock(m, &ContainerOptions::new("p", "c")).map(|_| ())
            })
        };
        assert!(pause.wait_entered(LIMIT));
        m.close_all(ZERO);
        pause.release();
        assert!(matches!(t.join().unwrap(), Err(Error::ShuttingDown)));
    }

    #[test]
    fn old_request_gets_shutting_down_before_its_native_error() {
        for with_close in [true, false] {
            let m = backend();
            let p = pool(&m, "p");
            let pause = m.pause_failing("daos_cont_open2", -1005);
            let t = {
                let p = p.clone();
                std::thread::spawn(move || p.open_container("x").map(|_| ()))
            };
            assert!(pause.wait_entered(LIMIT));
            if with_close {
                m.close_all(ZERO);
            }
            pause.release();
            match t.join().unwrap() {
                Err(Error::ShuttingDown) => assert!(with_close),
                Err(e) if e.is_not_found() => assert!(!with_close),
                other => panic!("{other:?}"),
            }
        }
    }

    #[test]
    fn creations_are_waited_for_and_counted_once() {
        // The creations end before the deadline.
        let m = backend();
        let p = pool(&m, "mock");
        let _other = p.open_container("other").unwrap();
        drop(_other);
        let open_pause = m.pause_next("daos_cont_open2");
        let connect = {
            let m = m.clone();
            std::thread::spawn(move || Dfs::connect_mock(m).map(|_| ()))
        };
        assert!(open_pause.wait_entered(LIMIT));
        let destroy_pause = m.pause_next("daos_cont_destroy2");
        let destroy = {
            let p = p.clone();
            std::thread::spawn(move || p.destroy_container("other", true))
        };
        assert!(destroy_pause.wait_entered(LIMIT));
        let (at_tx, at_rx) = signal();
        let (go_tx, go_rx) = signal();
        hooks(&m).set("WaitingForCreations", stop_at(at_tx, go_rx));
        let (started_tx, started_rx) = signal();
        hooks(&m).set("HelperItemStarted", move |_| started_tx.send(()).unwrap());
        let closer = {
            let m = m.clone();
            std::thread::spawn(move || m.close_all(T5))
        };
        wait(&at_rx);
        assert_eq!(m.registry().lock().creating, 1);
        open_pause.release();
        assert!(matches!(connect.join().unwrap(), Err(Error::ShuttingDown)));
        go_tx.send(()).unwrap();
        wait(&started_rx);
        assert!(!destroy.is_finished());
        destroy_pause.release();
        destroy.join().unwrap().unwrap();
        let r = closer.join().unwrap();
        assert_eq!(r.pending_creations, 0, "{r:?}");

        // The deadline passes while a creation waits.
        let m = backend();
        let open_pause = m.pause_next("daos_cont_open2");
        let connect = {
            let m = m.clone();
            std::thread::spawn(move || Dfs::connect_mock(m).map(|_| ()))
        };
        assert!(open_pause.wait_entered(LIMIT));
        hooks(&m).set("WaitingForCreations", |_| {
            let now = testing::clock().unwrap();
            testing::set_clock(Some(now + HOUR));
        });
        still();
        let r = m.close_all(T5);
        assert_eq!(r.pending_creations, 1, "{r:?}");
        assert!(r.timed_out);
        assert_eq!(r.teardown_unfinished, 0);
        assert_eq!(submitted(&m), 0);
        open_pause.release();
        assert!(matches!(connect.join().unwrap(), Err(Error::ShuttingDown)));
    }

    #[test]
    fn overlapping_close_all_calls() {
        let m = backend();
        let _c = cont(&m, "p", "c");
        let pause = m.pause_next("daos_cont_close");
        let first = {
            let m = m.clone();
            std::thread::spawn(move || m.close_all(T5))
        };
        assert!(pause.wait_entered(LIMIT));
        let second = m.close_all(ZERO);
        assert_eq!(second.containers_closed, 0);
        assert!(!first.is_finished());
        assert!(matches!(
            Pool::connect_mock(m.clone(), &PoolOptions::new("q")),
            Err(Error::ShuttingDown)
        ));
        pause.release();
        first.join().unwrap();
        pool(&m, "q");
        m.shutdown(T5);
        m.close_all(T5);
        assert!(matches!(
            Pool::connect_mock(m.clone(), &PoolOptions::new("q")),
            Err(Error::ShuttingDown)
        ));
    }

    #[test]
    fn shutdown_is_terminal() {
        let m = backend();
        let base = still();
        let c = cont(&m, "mock", "mock");
        let p = c.pool().unwrap();
        let d = c.mount_dfs().unwrap();
        let (pause, size, file) = park_size(&m, &d, "/f");
        let target = c.generation();
        hooks(&m).record("HelperItemStarted", move |a| {
            if *a.downcast_ref::<(u64, u8)>().unwrap() == (target, 2) {
                testing::set_clock(Some(base + HOUR));
            }
        });
        // The call returns at its deadline while the second try of the
        // container may still run; it ends before the mount is used again.
        let (done_tx, done_rx) = signal();
        hooks(&m).record("HelperItemDone", move |a| {
            if *a.downcast_ref::<u64>().unwrap() == target {
                let _ = done_tx.try_send(());
            }
        });
        let r = m.shutdown(T5);
        wait(&done_rx);
        assert_eq!(remaining(&r), (1, 1, 1), "{r:?}");
        let calls = m.calls_total();
        assert!(matches!(
            Dfs::connect_mock(m.clone()),
            Err(Error::ShuttingDown)
        ));
        assert!(matches!(
            Pool::connect_mock(m.clone(), &PoolOptions::new("q")),
            Err(Error::ShuttingDown)
        ));
        assert!(matches!(
            Container::open_mock(m.clone(), &ContainerOptions::new("q", "c")),
            Err(Error::ShuttingDown)
        ));
        assert!(matches!(p.open_container("x"), Err(Error::ShuttingDown)));
        assert!(matches!(c.mount_dfs(), Err(Error::ShuttingDown)));
        assert_eq!(m.calls_total(), calls);
        d.write("/g", b"1").unwrap();
        testing::set_clock(Some(base));
        let again = m.shutdown(ZERO);
        assert_eq!(closed(&again), (0, 0, 0));
        assert_eq!(remaining(&again), remaining(&r));
        pause.release();
        size.join().unwrap().unwrap();
        file.size().unwrap();
    }

    #[test]
    fn mount_on_a_view_kept_over_a_shutdown_is_shutting_down() {
        let m = backend();
        let c = cont(&m, "mock", "mock");
        let r = m.shutdown(T5);
        assert_eq!(remaining(&r), (0, 0, 0), "{r:?}");
        assert!(c.pool().is_err());
        assert!(matches!(c.mount_dfs(), Err(Error::ShuttingDown)));
    }

    #[test]
    fn nothing_to_close_returns_at_once() {
        let m = backend();
        let r = m.close_all(Duration::MAX);
        assert_eq!(closed(&r), (0, 0, 0));
        assert_eq!(remaining(&r), (0, 0, 0));
        assert!(!r.timed_out && r.first_error.is_none());
        assert_eq!(submitted(&m), 0);
    }

    /// `n` releases of files of `d` that were closed in use, listed after
    /// `n` failed starts of the helper; with `extra` failed starts left.
    /// Returns the object pointers of the files.
    fn listed_releases(m: &MemDfs, d: &Dfs, n: usize, extra: usize) -> Vec<u64> {
        m.registry().helper_fails.store(n + extra, Ordering::SeqCst);
        let mut cookies = Vec::new();
        for i in 0..n {
            let f = d.create(&format!("/listed{i}")).unwrap();
            cookies.push(f.obj_cookie());
            let u = f.begin_use().unwrap();
            f.close().unwrap();
            drop(u);
        }
        assert_eq!(m.registry().helper_fails.load(Ordering::SeqCst), extra);
        assert_eq!(m.stats().deferred_pending, n);
        cookies
    }

    fn start_calls(m: &MemDfs) -> u64 {
        m.registry()
            .helper_made()
            .map_or(0, |h| h.stats().start_calls.load(Ordering::SeqCst))
    }

    /// Container `c` with a call parked on its first mount and two listed
    /// releases on its second, and an unrelated container in pool `q`.
    #[allow(clippy::type_complexity)]
    fn parked_and_listed(
        m: &Arc<MemDfs>,
    ) -> (
        Container,
        Container,
        (Dfs, Dfs),
        (PauseHandle, JoinHandle<Result<u64>>, File),
        Vec<u64>,
    ) {
        let c = cont(m, "p", "c");
        let other = cont(m, "q", "d");
        let d1 = c.mount_dfs().unwrap();
        let d2 = c
            .mount_dfs_with(&MountOptions::new().consistency(Consistency::Relaxed))
            .unwrap();
        let cookies = listed_releases(m, &d2, 2, 0);
        let parked = park_size(m, &d1, "/f");
        (c, other, (d1, d2), parked, cookies)
    }

    #[test]
    fn close_all_runs_listed_work_after_its_first_pass() {
        let m = backend();
        let (c, other, (_d1, d2), (pause, size, _file), cookies) = parked_and_listed(&m);
        let events = Arc::new(Mutex::new(Vec::new()));
        let helper_thread = Arc::new(Mutex::new(None));
        let log_at_first_work = Arc::new(Mutex::new(None));
        let seen_at_retry = Arc::new(Mutex::new(None));
        let weak = Arc::downgrade(&m);
        {
            let events = events.clone();
            let seen = seen_at_retry.clone();
            let mount = core(&d2);
            let weak = weak.clone();
            let target = c.generation();
            hooks(&m).record("HelperItemStarted", move |a| {
                let (g, pass) = *a.downcast_ref::<(u64, u8)>().unwrap();
                events.lock().unwrap().push(("start", g, pass));
                if (g, pass) == (target, 2) {
                    let m = weak.upgrade().unwrap();
                    *seen.lock().unwrap() =
                        Some((mount.slot_numbers(), m.log(), m.stats().deferred_pending));
                }
            });
        }
        {
            let events = events.clone();
            let thread = helper_thread.clone();
            let at = log_at_first_work.clone();
            let weak = weak.clone();
            let mut pause = Some(pause);
            hooks(&m).record("WorkTaken", move |_| {
                events.lock().unwrap().push(("work", 0, 0));
                let n = events
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|e| e.0 == "work")
                    .count();
                if n == 1 {
                    *thread.lock().unwrap() = Some(std::thread::current().id());
                    *at.lock().unwrap() = Some(weak.upgrade().unwrap().log().len());
                } else if let Some(p) = pause.take() {
                    p.release();
                }
            });
        }
        let r = m.close_all(T5);
        size.join().unwrap().unwrap();
        assert!(c.is_closed() && other.is_closed(), "{r:?}");
        assert!(r.first_error.is_none() && !r.timed_out, "{r:?}");
        let events = events.lock().unwrap().clone();
        let first_work = events.iter().position(|e| e.0 == "work").unwrap();
        assert!(events[..first_work].iter().all(|e| e.2 == 1), "{events:?}");
        let starts: Vec<u64> = events[..first_work].iter().map(|e| e.1).collect();
        assert!(starts.contains(&c.generation()) && starts.contains(&other.generation()));
        assert_eq!(starts.len(), 4, "{events:?}");
        assert_eq!(events[first_work + 1].0, "work", "{events:?}");
        assert_eq!(events[first_work + 2], ("start", c.generation(), 2));
        let (slots, log, pending) = seen_at_retry.lock().unwrap().take().unwrap();
        assert!(slots.is_empty(), "{slots:?}");
        assert_eq!(pending, 0);
        let helper = helper_thread.lock().unwrap().unwrap();
        let at = log_at_first_work.lock().unwrap().unwrap();
        for cookie in cookies {
            let entered: Vec<usize> = log
                .iter()
                .enumerate()
                .filter(|(_, l)| l.op == "dfs_release" && l.cookie == cookie)
                .filter(|(_, l)| l.returned.is_none())
                .map(|(i, _)| i)
                .collect();
            assert_eq!(entered.len(), 1, "{cookie:#x}");
            assert!(entered[0] >= at);
            assert_eq!(log[entered[0]].thread, helper);
        }
        assert_eq!(m.stats().deferred_pending, 0);
    }

    #[test]
    fn deferred_pending_never_goes_below_zero() {
        let m = backend();
        let c = cont(&m, "p", "c");
        let d = c.mount_dfs().unwrap();
        // The helper is inside the release of a first listed item.
        let pause = m.pause_next("dfs_release");
        let f1 = d.create("/a").unwrap();
        let u1 = f1.begin_use().unwrap();
        f1.close().unwrap();
        drop(u1);
        assert!(pause.wait_entered(LIMIT));
        // A second item is listed while that job runs. Once listed, the
        // job is let go: it ends the first item and takes the second.
        let seen = Arc::new(Mutex::new(None));
        {
            let seen = seen.clone();
            let w = Arc::downgrade(&m);
            let mut pause = Some(pause);
            hooks(&m).set("WorkListed", move |_| {
                let m = w.upgrade().unwrap();
                pause.take().unwrap().release();
                let end = Instant::now() + LIMIT;
                let mut n = m.stats().deferred_pending;
                while n != 0 && n != usize::MAX && Instant::now() < end {
                    std::thread::sleep(Duration::from_millis(1));
                    n = m.stats().deferred_pending;
                }
                *seen.lock().unwrap() = Some(n);
            });
        }
        let f2 = d.create("/b").unwrap();
        let u2 = f2.begin_use().unwrap();
        f2.close().unwrap();
        drop(u2);
        assert_eq!(*seen.lock().unwrap(), Some(0));
        assert_eq!(m.stats().deferred_pending, 0);
        assert_eq!(m.calls("dfs_release"), 2);
    }

    #[test]
    fn zero_timeout_leaves_listed_work() {
        let m = backend();
        let c = cont(&m, "p", "c");
        let d = c.mount_dfs().unwrap();
        listed_releases(&m, &d, 2, 0);
        let looks = Arc::new(Mutex::new(0usize));
        {
            let looks = looks.clone();
            hooks(&m).record("BeforeWork", move |_| *looks.lock().unwrap() += 1);
        }
        let calls = m.calls_total();
        let starts = start_calls(&m);
        let r = m.close_all(ZERO);
        assert!(r.timed_out, "{r:?}");
        assert_eq!(*looks.lock().unwrap(), 0);
        assert_eq!(m.calls_total(), calls);
        assert_eq!(start_calls(&m), starts);
        assert_eq!(m.stats().deferred_pending, 2);
        assert_eq!(work_listed(&m), ["release", "release"]);
    }

    #[test]
    fn listed_work_is_not_started_after_the_deadline() {
        let m = backend();
        let base = still();
        let (c, _other, _mounts, (pause, size, _file), _) = parked_and_listed(&m);
        let looks = Arc::new(Mutex::new(0usize));
        {
            let looks = looks.clone();
            hooks(&m).record("BeforeWork", move |_| {
                let mut n = looks.lock().unwrap();
                *n += 1;
                if *n == 2 {
                    testing::set_clock(Some(base + HOUR));
                }
            });
        }
        let taken = Arc::new(Mutex::new(0usize));
        {
            let taken = taken.clone();
            hooks(&m).record("WorkTaken", move |_| *taken.lock().unwrap() += 1);
        }
        let releases = m.calls("dfs_release");
        let r = m.close_all(T5);
        assert!(r.timed_out, "{r:?}");
        assert_eq!(*taken.lock().unwrap(), 1);
        assert_eq!(m.calls("dfs_release"), releases + 1);
        assert_eq!(work_listed(&m), ["release"]);
        assert_eq!(m.stats().deferred_pending, 1);
        pause.release();
        size.join().unwrap().unwrap();
        let r = m.close_all(T5);
        assert!(r.first_error.is_none(), "{r:?}");
        assert_eq!(*taken.lock().unwrap(), 2);
        assert!(work_listed(&m).is_empty());
        assert_eq!(m.stats().deferred_pending, 0);
        assert!(c.is_closed());
    }

    #[test]
    fn close_all_collects_listed_work_when_nothing_is_open() {
        for refused in [false, true] {
            let m = backend();
            let p = pool(&m, "p");
            let c = cont(&m, "p", "c");
            let d = c.mount_dfs().unwrap();
            listed_releases(&m, &d, 2, usize::from(refused));
            drop(d);
            c.close(T5).unwrap();
            p.close(T5).unwrap();
            assert_eq!(m.calls("dfs_release"), 2);
            let taken = Arc::new(Mutex::new(0usize));
            {
                let taken = taken.clone();
                hooks(&m).record("WorkTaken", move |_| *taken.lock().unwrap() += 1);
            }
            let calls = m.calls_total();
            let jobs = submitted(&m);
            let r = m.close_all(T5);
            assert_eq!(m.calls_total(), calls);
            assert!(!r.timed_out, "{r:?}");
            if refused {
                assert!(
                    matches!(r.first_error, Some(Error::Unsupported { .. })),
                    "{r:?}"
                );
                assert_eq!(submitted(&m), jobs);
                assert_eq!(*taken.lock().unwrap(), 0);
                assert_eq!(work_listed(&m), ["release", "release"]);
                assert_eq!(m.stats().deferred_pending, 2);
                let r = m.close_all(T5);
                assert!(r.first_error.is_none(), "{r:?}");
            } else {
                assert!(r.first_error.is_none(), "{r:?}");
                assert_eq!(submitted(&m), jobs + 1);
            }
            assert_eq!(*taken.lock().unwrap(), 2);
            assert_eq!(m.stats().deferred_pending, 0);
            assert_eq!(m.calls_total(), calls);
            // With no item and no listed work no job is submitted.
            let jobs = submitted(&m);
            let r = m.close_all(T5);
            assert!(r.first_error.is_none() && !r.timed_out, "{r:?}");
            assert_eq!(submitted(&m), jobs);
            let weak = Arc::downgrade(&m);
            drop((c, p, m));
            assert!(weak.upgrade().is_none());
        }
    }

    #[test]
    fn deadline_cancels_what_has_not_started() {
        let m = backend();
        let base = still();
        let a = cont(&m, "p", "a");
        let b = cont(&m, "p", "b");
        let c = cont(&m, "p", "c");
        let pause = m.pause_next("daos_cont_close");
        let started = Arc::new(Mutex::new(0usize));
        {
            let started = started.clone();
            hooks(&m).record("HelperItemStarted", move |_| *started.lock().unwrap() += 1);
        }
        let call = Arc::new(Mutex::new(None));
        {
            let call = call.clone();
            hooks(&m).set("CallMade", move |w| {
                *call.lock().unwrap() = w.downcast_ref::<std::sync::Weak<Call>>().cloned();
            });
        }
        let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
        {
            let call = call.clone();
            hooks(&m).set("HelperItemDone", move |_| {
                let len = call
                    .lock()
                    .unwrap()
                    .as_ref()
                    .and_then(std::sync::Weak::upgrade)
                    .map(|c| c.lock().items.len());
                done_tx.send(len).unwrap();
            });
        }
        let mover = sharing(move || {
            assert!(pause.wait_entered(LIMIT));
            testing::set_clock(Some(base + HOUR));
            pause
        });
        let r = m.close_all(T5);
        let pause = mover.join().unwrap();
        assert!(r.timed_out, "{r:?}");
        assert_eq!(r.teardown_unfinished, 1);
        assert_eq!(r.containers_closed, 0);
        assert!(!b.is_closed() && !c.is_closed());
        pause.release();
        assert_eq!(done_rx.recv_timeout(LIMIT).unwrap(), Some(0));
        assert_eq!(life_of(&a), life::CLOSED);
        assert_eq!(*started.lock().unwrap(), 1);
        assert_eq!(panics(&m), 0);
        testing::set_clock(Some(base));
        let r = m.close_all(T5);
        assert_eq!(r.containers_closed, 2, "{r:?}");
    }

    #[test]
    fn item_is_not_started_after_the_deadline() {
        for second_try in [false, true] {
            let m = backend();
            let base = still();
            let a = cont(&m, "p", "a");
            let _b = cont(&m, "p", "b");
            let parked = if second_try {
                let d = a.mount_dfs().unwrap();
                Some((park_size(&m, &d, "/f"), d))
            } else {
                None
            };
            let call = Arc::new(Mutex::new(None));
            {
                let call = call.clone();
                hooks(&m).set("CallMade", move |w| {
                    *call.lock().unwrap() = w.downcast_ref::<std::sync::Weak<Call>>().cloned();
                });
            }
            let started = Arc::new(Mutex::new(Vec::new()));
            {
                let started = started.clone();
                hooks(&m).record("HelperItemStarted", move |x| {
                    started
                        .lock()
                        .unwrap()
                        .push(*x.downcast_ref::<(u64, u8)>().unwrap());
                });
            }
            // The point: pass 1, item 1; or the start of pass 2, item 0
            // (pass 1 tried a, b and the pool).
            let (at_tx, at_rx) = signal();
            let (go_tx, go_rx) = signal();
            let seen = Arc::new(Mutex::new(0usize));
            let want = if second_try { (0usize, 4usize) } else { (1, 2) };
            {
                let seen = seen.clone();
                let mut stop = Some(stop_at(at_tx, go_rx));
                hooks(&m).record("BeforeItemStart", move |x| {
                    let i = *x.downcast_ref::<usize>().unwrap();
                    let mut n = seen.lock().unwrap();
                    *n += 1;
                    if i == want.0 && *n == want.1 {
                        drop(n);
                        if let Some(mut f) = stop.take() {
                            f(&());
                        }
                    }
                });
            }
            let closer = {
                let m = m.clone();
                sharing(move || m.close_all(T5))
            };
            wait(&at_rx);
            let call = call.lock().unwrap().as_ref().unwrap().upgrade().unwrap();
            let held = call.lock();
            go_tx.send(()).unwrap();
            // The job now waits for the state lock.
            std::thread::sleep(Duration::from_millis(20));
            testing::set_clock(Some(base + HOUR));
            drop(held);
            drop(call);
            let r = closer.join().unwrap();
            assert!(r.timed_out, "{r:?}");
            let starts = started.lock().unwrap().clone();
            if second_try {
                assert!(!starts.contains(&(a.generation(), 2)), "{starts:?}");
                assert!(is_busy(&r.first_error));
            } else {
                assert_eq!(starts.len(), 1, "{starts:?}");
            }
            if let Some(((pause, size, _file), _d)) = parked {
                pause.release();
                size.join().unwrap().unwrap();
            }
        }
    }

    #[test]
    fn busy_item_without_its_second_try_is_not_done() {
        let m = backend();
        let base = still();
        let c = cont(&m, "p", "c");
        let d = c.mount_dfs().unwrap();
        let (pause, size, _file) = park_size(&m, &d, "/f");
        let done = Arc::new(Mutex::new(0usize));
        {
            let done = done.clone();
            hooks(&m).record("HelperItemDone", move |_| *done.lock().unwrap() += 1);
        }
        let seen = Arc::new(Mutex::new(0usize));
        {
            let seen = seen.clone();
            let done = done.clone();
            hooks(&m).record("BeforeItemStart", move |_| {
                let mut n = seen.lock().unwrap();
                *n += 1;
                // Pass 1 tried the container and the pool; this is pass 2.
                if *n == 3 {
                    assert_eq!(*done.lock().unwrap(), 0);
                    testing::set_clock(Some(base + HOUR));
                }
            });
        }
        let r = m.close_all(T5);
        assert!(r.timed_out, "{r:?}");
        assert!(is_busy(&r.first_error));
        assert_eq!(r.teardown_unfinished, 0);
        assert_eq!(*done.lock().unwrap(), 0);
        pause.release();
        size.join().unwrap().unwrap();
    }

    #[test]
    fn last_pool_reference_is_part_of_the_container_item() {
        for parked_op in ["daos_cont_close", "daos_pool_disconnect"] {
            let m = backend();
            let base = still();
            let c = cont(&m, "p", "c");
            let pool_gen = c.pool().unwrap().generation();
            let started = Arc::new(Mutex::new(Vec::new()));
            {
                let started = started.clone();
                hooks(&m).record("HelperItemStarted", move |x| {
                    started
                        .lock()
                        .unwrap()
                        .push(x.downcast_ref::<(u64, u8)>().unwrap().0);
                });
            }
            let pause = m.pause_next(parked_op);
            let mover = sharing(move || {
                assert!(pause.wait_entered(LIMIT));
                testing::set_clock(Some(base + HOUR));
                pause
            });
            let r = m.close_all(T5);
            let pause = mover.join().unwrap();
            assert_eq!(r.teardown_unfinished, 1, "{r:?}");
            if parked_op == "daos_pool_disconnect" {
                assert_eq!(r.containers_closed, 1);
            }
            let disconnects = m.log_of("daos_pool_disconnect");
            pause.release();
            if parked_op == "daos_cont_close" {
                assert!(disconnects.is_empty());
            }
            // The container item ends with the disconnect of its pool.
            let deadline = Instant::now() + LIMIT;
            while m.open_pool_handles() > 0 {
                assert!(Instant::now() < deadline, "the disconnect never ended");
                std::thread::sleep(Duration::from_millis(1));
            }
            assert!(!started.lock().unwrap().contains(&pool_gen));
            testing::set_clock(Some(base));
            let r = m.close_all(T5);
            assert_eq!(remaining(&r), (0, 0, 0), "{r:?}");
            assert_eq!(closed(&r), (0, 0, 0));
            drop(c);
        }
    }

    #[test]
    fn generation_being_closed_is_not_shared_nor_its_children() {
        let m = backend();
        let base = still();
        let c = cont(&m, "mock", "mock");
        let a = c.mount_dfs().unwrap();
        core(&a).retire();
        let b = c.mount_dfs().unwrap();
        // A's last user is dropped; its drop stops before the unmount.
        let (at_tx, at_rx) = signal();
        let (go_tx, go_rx) = signal();
        let dropper = std::thread::spawn(move || {
            crate::gate::testing::set("ViewDropBeforeUnmount", None, stop_at(at_tx, go_rx));
            drop(a);
        });
        wait(&at_rx);
        let pause = m.pause_next("dfs_umount");
        let mover = sharing(move || {
            assert!(pause.wait_entered(LIMIT));
            testing::set_clock(Some(base + HOUR));
            pause
        });
        let r = m.close_all(T5);
        let pause = mover.join().unwrap();
        assert_eq!(r.teardown_unfinished, 1, "{r:?}");
        assert_eq!(life_of(&c), life::OPEN);
        let again = cont(&m, "mock", "mock");
        assert!(again.generation() > c.generation());
        let warm = Dfs::connect_mock(m.clone()).unwrap();
        assert!(warm.generation() > b.generation());
        assert_eq!(
            warm.container_handle().unwrap().generation(),
            again.generation()
        );
        pause.release();
        go_tx.send(()).unwrap();
        dropper.join().unwrap();

        // A plain close does not set the cleanup state.
        let m = backend();
        let c = cont(&m, "p", "c");
        let tx = c.tx(TxMode::ReadWrite).unwrap();
        assert_eq!(busy(&c.close(ZERO)), (0, 1, 0));
        assert_eq!(cont(&m, "p", "c").generation(), c.generation());
        tx.close().unwrap();
    }

    #[test]
    fn zero_deadline_only_observes() {
        let m = backend();
        let _c = cont(&m, "p", "c");
        let _d = _c.mount_dfs().unwrap();
        let calls = m.calls_total();
        let jobs = submitted(&m);
        let r = m.close_all(ZERO);
        assert_eq!(remaining(&r), (1, 1, 1), "{r:?}");
        assert_eq!(closed(&r), (0, 0, 0));
        assert_eq!(m.calls_total(), calls);
        assert_eq!(submitted(&m), jobs);
    }

    #[test]
    fn helper_that_cannot_start() {
        let m = backend();
        let c = cont(&m, "p", "c");
        m.registry().helper_fails.store(1, Ordering::SeqCst);
        let pause = m.pause_next("daos_cont_close");
        let calls = m.calls_total();
        let r = m.close_all(Duration::MAX);
        match &r.first_error {
            Some(e @ Error::Unsupported { what }) => {
                assert_eq!(*what, "the helper thread");
                assert!(e.to_string().contains("could not start the helper thread"));
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(remaining(&r), (0, 1, 1));
        assert!(!r.timed_out);
        assert_eq!(m.calls_total(), calls);
        pool(&m, "q");
        assert!(!pause.wait_entered(Duration::from_millis(1)));
        pause.release();
        let r = m.close_all(T5);
        assert_eq!(closed(&r), (0, 1, 1), "{r:?}");
        assert!(c.is_closed());
    }

    #[test]
    fn panic_in_one_item_leaves_the_others() {
        let m = backend();
        still();
        let a = cont(&m, "p", "a");
        let b = cont(&m, "p", "b");
        let c = cont(&m, "p", "c");
        m.panic_next("before daos_cont_close");
        let r = m.close_all(T5);
        assert!(b.is_closed() && c.is_closed());
        assert_eq!(r.containers_closed, 2, "{r:?}");
        assert_eq!(remaining(&r).1, 1);
        assert!(a.conn.native.unknown());
        assert_eq!(life_of(&a), life::KEPT);
        assert_eq!(panics(&m), 1);
        let d = cont(&m, "q", "d");
        let r = m.close_all(T5);
        assert!(d.is_closed(), "{r:?}");
    }

    #[test]
    fn panicked_generation_is_not_closed_by_a_queued_call() {
        let m = backend();
        still();
        let a = cont(&m, "p", "a");
        let (at_tx, at_rx) = signal();
        let (go_tx, go_rx) = signal();
        hooks(&m).set("AfterSnapshot", stop_at(at_tx, go_rx));
        let skipped = Arc::new(Mutex::new(None));
        let b_call = {
            let m = m.clone();
            sharing(move || m.close_all(T5))
        };
        wait(&at_rx);
        m.panic_next("before daos_cont_close");
        m.close_all(T5);
        assert!(a.conn.native.unknown());
        let closes = m.log_of("daos_cont_close").len();
        {
            let skipped = skipped.clone();
            let generation = a.generation();
            hooks(&m).record("HelperItemStarted", move |x| {
                if x.downcast_ref::<(u64, u8)>().unwrap().0 == generation {
                    *skipped.lock().unwrap() = Some(false);
                }
            });
        }
        go_tx.send(()).unwrap();
        let r = b_call.join().unwrap();
        assert!(skipped.lock().unwrap().is_none(), "{r:?}");
        assert_eq!(m.log_of("daos_cont_close").len(), closes);
        assert_eq!(life_of(&a), life::KEPT);
    }

    #[test]
    fn panicked_generation_is_not_closed_through_a_view() {
        let m = backend();
        still();
        let c = cont(&m, "p", "c");
        let p = c.pool().unwrap();
        let d = c.mount_dfs().unwrap();
        m.panic_next("dfs_umount");
        m.close_all(T5);
        assert!(c.conn.native.unknown());
        let calls = m.calls_total();
        assert_eq!(busy(&c.close(Duration::from_secs(1))), (0, 0, 0));
        assert_eq!(m.calls_total(), calls);
        drop(d);
        drop(c);
        assert_eq!(m.calls_total(), calls);
        assert!(matches!(
            p.destroy_container("c", true),
            Err(Error::Busy { .. })
        ));
        assert_eq!(m.calls("daos_cont_destroy2"), 0);
    }

    #[test]
    fn panicked_generation_is_not_closed_by_the_helpers_last_reference() {
        let m = backend();
        still();
        let c = cont(&m, "p", "c");
        let native = Arc::clone(&c.conn.native);
        let view = Arc::new(Mutex::new(Some(c)));
        {
            let view = view.clone();
            hooks(&m).set("HelperItemStarted", move |_| {
                drop(view.lock().unwrap().take())
            });
        }
        m.panic_next("before daos_cont_close");
        m.close_all(T5);
        assert!(view.lock().unwrap().is_none());
        assert_eq!(m.calls("daos_cont_close"), 0);
        assert_eq!(m.calls("daos_pool_disconnect"), 0);
        assert_eq!(native.life.load(Ordering::SeqCst), life::KEPT);
        assert!(native.unknown());
    }

    #[test]
    fn panic_after_the_container_closed_keeps_both_facts() {
        let m = backend();
        still();
        let c = cont(&m, "p", "c");
        let (cn, pn) = (
            Arc::clone(&c.conn.native),
            Arc::clone(c.conn.native.parent.as_ref().unwrap()),
        );
        m.panic_next("daos_pool_disconnect");
        let r = m.close_all(T5);
        assert_eq!(cn.life.load(Ordering::SeqCst), life::CLOSED);
        assert!(pn.unknown());
        assert_eq!(pn.life.load(Ordering::SeqCst), life::KEPT);
        assert_eq!(r.containers_closed, 1, "{r:?}");
        assert_eq!(r.pools_closed, 0);
        assert_eq!(remaining(&r), (0, 0, 1));
        drop(c);
    }

    #[test]
    fn cancelled_call_leaves_nothing_queued() {
        let m = backend();
        let _c = cont(&m, "p", "c");
        let pause = m.pause_next("daos_cont_close");
        let first = {
            let m = m.clone();
            std::thread::spawn(move || m.close_all(T5))
        };
        assert!(pause.wait_entered(LIMIT));
        for _ in 0..10 {
            let call = Arc::new(Mutex::new(None));
            {
                let call = call.clone();
                hooks(&m).set("CallMade", move |w| {
                    *call.lock().unwrap() = w.downcast_ref::<std::sync::Weak<Call>>().cloned();
                });
            }
            m.close_all(Duration::from_millis(20));
            assert_eq!(m.registry().helper_made().unwrap().queued(), 0);
            let weak = call.lock().unwrap().take().unwrap();
            assert!(weak.upgrade().is_none());
        }
        pause.release();
        first.join().unwrap();
    }

    #[test]
    fn entries_are_pruned_with_their_records() {
        let m = backend();
        let p = pool(&m, "p");
        for i in 0..100 {
            let c = p.open_container(&format!("c{i}")).unwrap();
            if i == 50 {
                m.fail_next("daos_cont_close", -1012);
                assert!(c.close(Duration::from_secs(1)).is_err());
            } else {
                c.close(Duration::from_secs(1)).unwrap();
            }
        }
        let live = p.open_container("live").unwrap();
        let inner = m.registry().lock();
        let conts: Vec<&str> = inner
            .entries
            .iter()
            .filter_map(|e| e.native.cont.as_deref())
            .collect();
        assert_eq!(conts.len(), 2, "{conts:?}");
        assert!(conts.contains(&"live") && conts.contains(&"c50"));
        assert_eq!(inner.entries.len(), 3);
        let names: Vec<&str> = inner
            .open_conts
            .iter()
            .map(|(_, c, _)| c.as_str())
            .collect();
        assert_eq!(names.len(), 2, "{names:?}");
        drop(inner);
        drop(live);
    }

    #[test]
    fn helper_ends_with_its_registry() {
        let m = backend();
        let _c = cont(&m, "p", "c");
        m.close_all(T5);
        let ended = m.registry().helper_made().unwrap().end_waiter();
        drop(_c);
        drop(m);
        assert!(ended(LIMIT));
    }

    #[test]
    fn one_deadline_for_the_whole_close_all() {
        let m = backend();
        let base = still();
        let c = cont(&m, "p", "c");
        let d = c.mount_dfs().unwrap();
        let (pause, size, _file) = park_size(&m, &d, "/f");
        let target = c.generation();
        hooks(&m).record("HelperItemStarted", move |a| {
            if *a.downcast_ref::<(u64, u8)>().unwrap() == (target, 2) {
                testing::set_clock(Some(base + HOUR));
            }
        });
        // The call returns at its deadline while the second try of the
        // container may still run; its checks are noted before the notes are
        // taken.
        let (done_tx, done_rx) = signal();
        hooks(&m).record("HelperItemDone", move |a| {
            if *a.downcast_ref::<u64>().unwrap() == target {
                let _ = done_tx.try_send(());
            }
        });
        testing::start_notes();
        m.close_all(T5);
        wait(&done_rx);
        let notes = testing::take_notes();
        let call = notes
            .iter()
            .find_map(|n| match *n {
                Note::Made("close_all", id) => Some(id),
                _ => None,
            })
            .unwrap();
        let (cg, mg) = (c.conn.gate.key(), core(&d).gate().key());
        let cont_checks: Vec<(u64, bool)> = notes
            .iter()
            .filter_map(|n| match *n {
                Note::Check(g, id, e) if g == cg => Some((id, e)),
                _ => None,
            })
            .collect();
        assert!(cont_checks.iter().any(|(id, _)| *id == call), "{notes:?}");
        assert!(cont_checks.iter().any(|(id, _)| *id != call), "{notes:?}");
        assert!(
            cont_checks.iter().all(|(id, e)| *id == call || *e),
            "{notes:?}"
        );
        // The mount gate is tried with the deadline handed to it, which
        // has passed.
        let handed: Vec<u64> = notes
            .iter()
            .filter_map(|n| match *n {
                Note::Handed(id) => Some(id),
                _ => None,
            })
            .collect();
        for n in &notes {
            if let Note::Check(g, id, e) = *n {
                if g == mg {
                    assert!(handed.contains(&id) && e, "{notes:?}");
                }
            }
        }
        pause.release();
        size.join().unwrap().unwrap();
    }
    #[test]
    fn refused_creation_stays_visible_to_destroy() {
        for close_fails in [false, true] {
            let m = backend();
            let p = pool(&m, "p");
            let open_pause = m.pause_next("daos_cont_open2");
            let t = {
                let p = p.clone();
                std::thread::spawn(move || p.open_container("x").map(|_| ()))
            };
            assert!(open_pause.wait_entered(LIMIT));
            m.close_all(ZERO);
            let close_pause = if close_fails {
                m.fail_next("daos_cont_close", -1012);
                None
            } else {
                Some(m.pause_also("daos_cont_close"))
            };
            open_pause.release();
            if let Some(close_pause) = close_pause {
                assert!(close_pause.wait_entered(LIMIT));
                {
                    let inner = m.registry().lock();
                    assert!(inner.pending.contains(&crate::conn::Key::Cont(
                        "p".into(),
                        "x".into(),
                        crate::Access::ReadWrite
                    )));
                    assert_eq!(inner.creating, 1);
                }
                assert!(matches!(
                    p.destroy_container("x", true),
                    Err(Error::Busy { .. })
                ));
                assert_eq!(m.calls("daos_cont_destroy2"), 0);
                close_pause.release();
                assert!(matches!(t.join().unwrap(), Err(Error::ShuttingDown)));
                let inner = m.registry().lock();
                assert!(inner.pending.is_empty());
                assert_eq!(inner.creating, 0);
            } else {
                assert!(matches!(t.join().unwrap(), Err(Error::ShuttingDown)));
                let kept = m.registry().lock().entries.iter().any(|e| {
                    e.native.cont.as_deref() == Some("x")
                        && e.native.life.load(Ordering::SeqCst) == life::KEPT
                });
                assert!(kept);
                assert!(matches!(
                    p.destroy_container("x", true),
                    Err(Error::Busy { .. })
                ));
                assert_eq!(m.calls("daos_cont_destroy2"), 0);
            }
        }
    }

    #[test]
    fn reservation_is_given_back_on_error_and_unwind() {
        for unwind in [false, true] {
            let m = backend();
            let p = pool(&m, "p");
            let first = if unwind {
                m.panic_next("daos_cont_open2");
                m.pause_next("daos_cont_open2")
            } else {
                m.pause_failing("daos_cont_open2", -1005)
            };
            let t = {
                let p = p.clone();
                std::thread::spawn(move || {
                    catch_unwind(AssertUnwindSafe(|| p.open_container("x").map(|_| ())))
                })
            };
            assert!(first.wait_entered(LIMIT));
            let (waits_tx, waits_rx) = signal();
            hooks(&m).set("WaiterWaits", move |_| waits_tx.send(()).unwrap());
            let second = m.pause_also("daos_cont_open2");
            let w = {
                let p = p.clone();
                std::thread::spawn(move || p.open_container("x").map(|_| ()))
            };
            wait(&waits_rx);
            first.release();
            let r = t.join().unwrap();
            if unwind {
                assert!(r.is_err());
            } else {
                assert!(matches!(r, Ok(Err(ref e)) if e.is_not_found()));
            }
            assert!(second.wait_entered(LIMIT));
            {
                let inner = m.registry().lock();
                assert_eq!(inner.creating, 1);
                assert_eq!(inner.pending.len(), 1);
            }
            second.release();
            w.join().unwrap().unwrap();
            let inner = m.registry().lock();
            assert_eq!(inner.creating, 0);
            assert!(inner.pending.is_empty());
        }
    }

    #[test]
    fn child_does_not_touch_an_inherited_helper() {
        use crate::fork::testing::{rerun_alone, wait_child};
        use crate::helper::QUEUE_DROPS;
        if rerun_alone("shutdown::tests::child_does_not_touch_an_inherited_helper") {
            return;
        }
        let m = backend();
        let c = cont(&m, "p", "c");
        let d = c.mount_dfs().unwrap();
        assert_eq!(m.close_all(T5).containers_closed, 1);
        drop((c, d));
        assert_eq!(Arc::strong_count(&m), 1);
        let calls = m.calls_total();
        let release = m.registry().helper_made().unwrap().hold_queue_elsewhere();
        let before = QUEUE_DROPS.load(Ordering::SeqCst);
        // The child leaves once the helper's own drop has returned, before
        // any other field of the backend is freed.
        crate::gate::testing::set("HelperDropReturned", None, move |_| {
            let code = if QUEUE_DROPS.load(Ordering::SeqCst) != before {
                1
            } else {
                0
            };
            // SAFETY: leave without running anything inherited.
            unsafe { libc::_exit(code) };
        });
        // SAFETY: the child uses atomics, a hook of this thread set before
        // the fork and system calls only; it leaves with _exit before
        // anything is freed.
        let pid = unsafe { libc::fork() };
        if pid == 0 {
            // SAFETY: alarm has no preconditions.
            unsafe { libc::alarm(10) };
            let r = m.close_all(T5);
            let code = if r.containers_closed != 0
                || r.pools_closed != 0
                || r.first_error.is_some()
                || m.calls_total() != calls
            {
                2
            } else {
                // The child's only reference.
                drop(m);
                3
            };
            // Reached only when the drop did not leave through the hook.
            // SAFETY: leave without running anything inherited.
            unsafe { libc::_exit(code) };
        }
        crate::gate::testing::clear();
        assert!(pid > 0, "fork failed");
        assert_eq!(wait_child(pid, Duration::from_secs(30)), 0);
        release.send(()).unwrap();
        let before = QUEUE_DROPS.load(Ordering::SeqCst);
        drop(m);
        assert_eq!(QUEUE_DROPS.load(Ordering::SeqCst), before + 1);
    }

    #[test]
    fn child_refuses_an_inherited_probe() {
        use crate::fork::testing::{rerun_alone, wait_child};
        if rerun_alone("shutdown::tests::child_refuses_an_inherited_probe") {
            return;
        }
        let m = backend();
        let c = cont(&m, "p", "c");
        let pause = m.pause_next("daos_cont_query");
        let leader = {
            let c = c.clone();
            std::thread::spawn(move || c.probe())
        };
        assert!(pause.wait_entered(LIMIT));
        let (joined_tx, joined_rx) = signal();
        let waiter = {
            let c = c.clone();
            std::thread::spawn(move || {
                crate::gate::testing::set("ProbeJoined", None, move |_| {
                    joined_tx.send(()).unwrap()
                });
                c.probe()
            })
        };
        wait(&joined_rx);
        let calls = m.calls_total();
        // SAFETY: the child uses atomics and system calls only, and leaves
        // with _exit.
        let pid = unsafe { libc::fork() };
        if pid == 0 {
            // SAFETY: alarm has no preconditions.
            unsafe { libc::alarm(10) };
            let code = match c.probe() {
                Err(Error::Forked { .. }) if m.calls_total() == calls => 0,
                Err(Error::Forked { .. }) => 2,
                _ => 1,
            };
            // SAFETY: leave without running anything inherited.
            unsafe { libc::_exit(code) };
        }
        assert!(pid > 0, "fork failed");
        assert_eq!(wait_child(pid, Duration::from_secs(30)), 0);
        pause.release();
        leader.join().unwrap().unwrap();
        waiter.join().unwrap().unwrap();
    }

    #[test]
    fn child_does_not_touch_an_inherited_probe_slot() {
        use crate::conn::{CONT_DROPS, PROBE_SLOT_DROPS};
        use crate::fork::testing::{rerun_alone, wait_child};
        if rerun_alone("shutdown::tests::child_does_not_touch_an_inherited_probe_slot") {
            return;
        }
        let m = backend();
        let p = pool(&m, "p");
        let c = p.open_container("c").unwrap();
        assert_eq!(c.probe().unwrap(), crate::Health::Ok);
        let conn = Arc::clone(&c.conn);
        drop(c);
        assert_eq!(Arc::strong_count(&conn), 1);
        let calls = m.calls_total();
        let slots = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        {
            let (slots, drops, m) = (slots.clone(), drops.clone(), m.clone());
            // The child leaves once `Drop::drop` of the connection has
            // returned, before its other fields are dropped.
            crate::gate::testing::set("ContDropReturned", None, move |_| {
                let code = if std::thread::panicking() {
                    4
                } else if CONT_DROPS.load(Ordering::SeqCst) != drops.load(Ordering::SeqCst) + 1 {
                    1
                } else if PROBE_SLOT_DROPS.load(Ordering::SeqCst) != slots.load(Ordering::SeqCst) {
                    2
                } else if m.calls_total() != calls {
                    3
                } else {
                    0
                };
                // SAFETY: leave without running anything inherited.
                unsafe { libc::_exit(code) };
            });
        }
        // SAFETY: the child uses atomics, a hook of this thread set before
        // the fork and system calls only; it leaves with _exit before the
        // fields of the connection are freed.
        let pid = unsafe { libc::fork() };
        if pid == 0 {
            // SAFETY: alarm has no preconditions.
            unsafe { libc::alarm(10) };
            slots.store(PROBE_SLOT_DROPS.load(Ordering::SeqCst), Ordering::SeqCst);
            drops.store(CONT_DROPS.load(Ordering::SeqCst), Ordering::SeqCst);
            drop(conn);
            // SAFETY: leave without running anything inherited.
            unsafe { libc::_exit(5) };
        }
        crate::gate::testing::clear();
        assert!(pid > 0, "fork failed");
        assert_eq!(wait_child(pid, Duration::from_secs(30)), 0);
        let before = PROBE_SLOT_DROPS.load(Ordering::SeqCst);
        drop(conn);
        assert_eq!(PROBE_SLOT_DROPS.load(Ordering::SeqCst), before + 1);
        drop(p);
    }
}
