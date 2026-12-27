// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Reaping: the poll pass, the finaliser, the thread of a queue in thread
//! mode and the loop of the callers in caller mode.

use std::os::raw::c_uint;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::Ordering;
use std::sync::{Arc, MutexGuard};
use std::task::Waker;
use std::time::{Duration, Instant};

use super::block::{
    At, BlockRef, Header, Keep, FINALIZED, NATIVE_DONE, PUBLISHED, SUBMIT_RETURNED,
};
use super::queue::{EqInner, QueueState};
use super::stats::Counters;
use crate::conn::{ContConn, Work};
use crate::dfs::{MountRef, SlotUse};
use crate::ending::Seen;
use crate::error::{Error, Result};
use crate::gate::Deadline;
use crate::obj::ObjInner;
use crate::stats::Gauges;
use crate::sys::{daos_event_t, DAOS_EQ_NOWAIT};

/// What a finaliser or a poll leaves for the moment when it holds no lock
/// and no poll ownership: values whose drop may run code of the user or
/// a blocking call, and wakers.
#[derive(Default)]
pub(crate) struct After {
    mounts: Vec<Arc<MountRef>>,
    uses: Vec<SlotUse>,
    /// The object handles of finalised operations.
    objects: Vec<Arc<ObjInner>>,
    /// The containers whose leases those operations held.
    conts: Vec<Arc<ContConn>>,
    pub(crate) blocks: Vec<BlockRef>,
    wakers: Vec<Waker>,
    /// The destroy condition held.
    pub(crate) ask: bool,
    /// An entry became stuck: the registry keeps the queue.
    hold: bool,
    /// Timer entries of published operations.
    timers: Vec<(Instant, u64)>,
}

impl After {
    /// Step 6: give the mounts and file uses to the registry, then the
    /// object handles and after them the containers, drop the blocks, call
    /// the wakers; with no lock held and no poll ownership.
    pub(crate) fn run(self, q: &Arc<EqInner>) {
        let After {
            mounts,
            uses,
            objects,
            conts,
            blocks,
            wakers,
            ask,
            hold,
            timers,
        } = self;
        if !timers.is_empty() {
            let mut s = q.lock();
            for t in &timers {
                s.timers.remove(t);
            }
        }
        for m in mounts {
            crate::dfs::hand_off(m);
        }
        drop(uses);
        // The last reference to a handle or a container goes to the helper:
        // its close is a blocking call, and nothing of the kind runs on a
        // thread that reaps. Any other reference is only given up.
        #[cfg(all(test, feature = "mock"))]
        let had_objects = !objects.is_empty();
        for o in objects {
            let (backend, stamp) = (Arc::clone(&o.cont.backend), o.cont.stamp);
            if let Some(last) = Arc::into_inner(o) {
                backend.registry().give(stamp, Work::Object(last));
            }
        }
        #[cfg(all(test, feature = "mock"))]
        if had_objects {
            q.backend.registry().hook("AfterObjects", &());
        }
        for c in conts {
            let (backend, stamp) = (Arc::clone(&c.backend), c.stamp);
            if let Some(last) = Arc::into_inner(c) {
                backend
                    .registry()
                    .give(stamp, Work::Container(Box::new(last)));
            }
        }
        for b in blocks {
            if catch_unwind(AssertUnwindSafe(|| drop(b))).is_err() {
                Counters::add(&q.counters.drop_panics);
            }
        }
        for w in wakers {
            if catch_unwind(AssertUnwindSafe(|| w.wake())).is_err() {
                Counters::add(&q.counters.waker_panics);
            }
        }
        if hold {
            q.hold();
        }
        if ask {
            q.ask_destroy();
        }
    }
}

/// Publish the result of `h` and take its waker; `stuck` when the library
/// still owns the event.
fn publish(q: &EqInner, h: &Header, stuck: bool, after: &mut After) {
    let mut w = h.wait();
    w.published = true;
    w.stuck = stuck;
    h.set(PUBLISHED);
    if let Some(waker) = w.waker.take() {
        after.wakers.push(waker);
    }
    if let Some(at) = w.timer.take() {
        after.timers.push((at, h.id));
    }
    if w.abandoned && !stuck {
        q.abandoned
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        Gauges::down(&q.gauges().async_abandoned);
    }
    h.cv.notify_all();
}

/// Finalise the operation of `h`, which the library is done with, steps 1
/// to 5; step 6 is in `after`. By the one thread that saw both bits.
/// `by_poller`: the caller owns the poll in progress.
pub(crate) fn finalise(q: &EqInner, at: At, by_poller: bool, after: &mut After) {
    // SAFETY: the table holds the block until this function removed it,
    // and the caller holds another reference or the kept list does.
    let h = unsafe { at.header() };
    let old = h.set(FINALIZED);
    debug_assert!(old & FINALIZED == 0, "an operation was finalised twice");
    // SAFETY: the finaliser alone, after the library is done with the event.
    let ok = unsafe { at.finish() };
    // SAFETY: an event initialised on this queue and done in the library.
    let rc = unsafe { q.backend.daos_event_fini(at.ev()) };
    if rc != 0 {
        stuck(q, at, rc, after);
        return;
    }
    Counters::add(if ok {
        &q.counters.completed
    } else {
        &q.counters.failed
    });
    // SAFETY: the finaliser alone.
    match unsafe { h.take_keep() } {
        Some(Keep::File { lease, slot }) => {
            after.mounts.push(lease.into_owner());
            after.uses.push(slot);
        }
        Some(Keep::Object { lease, obj }) => {
            after.conts.push(lease.into_owner());
            after.objects.push(obj);
        }
        None => {}
    }
    {
        let mut s = q.lock();
        if let Some(b) = q.leave_table(&mut s, h.id) {
            if s.polling && !by_poller {
                s.kept.push(b);
            } else {
                after.blocks.push(b);
            }
        }
        if s.destroy_ready() {
            after.ask = true;
        }
    }
    publish(q, h, false, after);
}

/// The stuck rule: `daos_event_fini` returned `rc`. The entry, the block,
/// the buffer and the uses stay for good; the result is the fini error.
pub(crate) fn stuck(q: &EqInner, at: At, rc: i32, after: &mut After) {
    Counters::add(&q.counters.fini_errors);
    Counters::add(&q.counters.failed);
    // SAFETY: the table keeps the block for good.
    let h = unsafe { at.header() };
    // SAFETY: the finaliser alone, before publishing.
    unsafe { at.fail(Error::daos("daos_event_fini", rc)) };
    {
        let mut s = q.lock();
        if let Some(e) = s.table.get_mut(&h.id) {
            if !e.stuck {
                e.stuck = true;
                q.counters
                    .stuck
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
        q.cv.notify_all();
    }
    publish(q, h, true, after);
    after.hold = true;
}

/// Take the timers whose deadline passed, and the wakers of their
/// operations: a `Timeout` polled again sees its deadline.
fn due(s: &mut QueueState, after: &mut After) {
    let now = crate::gate::now();
    while let Some(&(at, id)) = s.timers.first() {
        if at > now {
            break;
        }
        s.timers.remove(&(at, id));
        if let Some(e) = s.table.get(&id) {
            let mut w = e.block.header().wait();
            w.timer = None;
            if let Some(waker) = w.waker.take() {
                after.wakers.push(waker);
            }
        }
    }
}

/// Microseconds for a native timeout.
fn micros(d: Duration) -> i64 {
    i64::try_from(d.as_micros()).unwrap_or(i64::MAX)
}

/// One poll pass, with the mutex `s` held on entry and on return, and the
/// queue's poll ownership free: poll, finalise what came back, repeat the
/// failed event tests, end the ownership. Returns the number finalised.
pub(crate) fn pass<'a>(
    q: &'a Arc<EqInner>,
    mut s: MutexGuard<'a, QueueState>,
    timeout: i64,
    after: &mut After,
) -> (MutexGuard<'a, QueueState>, usize, Result<()>) {
    s.polling = true;
    let untested = std::mem::take(&mut s.untested);
    drop(s);
    let n = q.options.reap_batch;
    let mut events: Vec<*mut daos_event_t> = vec![std::ptr::null_mut(); n];
    // The span of a poll that may wait, for the count of the tests at
    // submit beside it.
    let marked = timeout > 0;
    if marked {
        q.poll_epoch.fetch_add(1, Ordering::SeqCst);
    }
    // SAFETY: the array has `n` entries; the queue exists and has entries
    // (no pass runs on an empty table); wait_running 0.
    let rc = unsafe {
        q.backend
            .daos_eq_poll(q.eqh(), 0, timeout, n as c_uint, events.as_mut_ptr())
    };
    if marked {
        q.poll_epoch.fetch_add(1, Ordering::SeqCst);
    }
    #[cfg(all(test, feature = "mock"))]
    q.backend.registry().hook("PollReturned", &());
    let mut done = 0;
    let mut result = Ok(());
    if rc < 0 {
        Counters::add(&q.counters.poll_errors);
        result = Err(Error::daos("daos_eq_poll", rc));
    }
    for &ev in &events[..usize::try_from(rc).unwrap_or(0).min(n)] {
        // SAFETY: an event of this queue; its block lives in the table or
        // in the kept list until this pass ends.
        let at = unsafe { At::from_ev(ev) };
        // SAFETY: as above.
        let h = unsafe { at.header() };
        let old = h.set(NATIVE_DONE);
        if old & NATIVE_DONE == 0 && old & SUBMIT_RETURNED != 0 {
            finalise(q, at, true, after);
            done += 1;
        }
    }
    // The tests that failed at submit; the poll owner alone repeats them.
    let mut again = Vec::new();
    if !untested.is_empty() {
        let found: Vec<(u64, BlockRef)> = {
            let s = q.lock();
            untested
                .iter()
                .filter_map(|id| s.table.get(id).map(|e| (*id, e.block.clone())))
                .collect()
        };
        for (id, b) in found {
            let h = b.header();
            if !h.has(NATIVE_DONE) {
                let mut flag = false;
                // SAFETY: an initialised event whose submit has returned;
                // nobody else tests it.
                let rc = unsafe {
                    q.backend
                        .daos_event_test(b.at().ev(), DAOS_EQ_NOWAIT, &mut flag)
                };
                if rc != 0 {
                    Counters::add(&q.counters.event_test_errors);
                    again.push(id);
                } else if flag && h.set(NATIVE_DONE) & NATIVE_DONE == 0 {
                    finalise(q, b.at(), true, after);
                    done += 1;
                }
            }
            after.blocks.push(b);
        }
    }
    let mut s = q.lock();
    due(&mut s, after);
    s.polling = false;
    let kept = std::mem::take(&mut s.kept);
    after.blocks.extend(kept);
    s.untested.extend(again);
    q.cv.notify_all();
    if s.destroy_ready() {
        after.ask = true;
    }
    (s, done, result)
}

/// Nothing is in flight but stuck entries, which no poll returns: the queue is
/// not polled.
fn nothing_runs(s: &QueueState) -> bool {
    s.table.values().all(|e| e.stuck)
}

/// What `q` has in flight, for the end of the process. A poll counts as well.
pub(crate) fn look(q: &EqInner) -> Seen {
    match q.try_lock() {
        Some(s) if !nothing_runs(&s) => Seen::Queued,
        Some(s) if !s.polling => Seen::Settled,
        _ => Seen::Busy,
    }
}

/// One poll of `q` at the end of the process, unless nothing is in flight or
/// another thread polls: the reaper thread can be held in a waker that submits.
/// Calls no waker and drops no buffer, but leaves them in `later`.
pub(crate) fn drive(q: &Arc<EqInner>, later: &mut Later) {
    let s = q.lock();
    if nothing_runs(&s) || s.polling {
        return;
    }
    let mut after = After::default();
    drop(pass(q, s, 0, &mut after));
    let rest = After {
        blocks: std::mem::take(&mut after.blocks),
        wakers: std::mem::take(&mut after.wakers),
        ..After::default()
    };
    after.run(q);
    if !rest.blocks.is_empty() || !rest.wakers.is_empty() {
        later.0.push((Arc::clone(q), rest));
    }
}

/// What [`drive`] left to do: wakers to call and buffers to drop.
#[derive(Default)]
pub(crate) struct Later(Vec<(Arc<EqInner>, After)>);

impl Later {
    pub(crate) fn run(self) {
        for (q, after) in self.0 {
            after.run(&q);
        }
    }
}

/// The loop of the callers in caller mode (`Eq::poll`, `Op::wait`, the
/// drain of `Eq::close`): until `cond` holds (given the state and the
/// number finalised by this loop) or the deadline, poll when the ownership
/// is free and something is in flight, else wait. Returns the number
/// finalised by this loop. A failed poll (counted by the pass) ends the
/// loop with its error unless `retry`; with `retry` the loop waits one
/// slice, as the reaper thread does, and goes on until the deadline.
pub(crate) fn caller_loop(
    q: &Arc<EqInner>,
    deadline: &Deadline,
    retry: bool,
    mut cond: impl FnMut(&QueueState, usize) -> bool,
) -> Result<usize> {
    let mut n = 0;
    let mut s = q.lock();
    loop {
        if cond(&s, n) {
            return Ok(n);
        }
        if !s.polling && !nothing_runs(&s) {
            let expired = deadline.expired();
            let timeout = if expired {
                0
            } else {
                micros(deadline.left(q.options.poll_slice))
            };
            let mut after = After::default();
            let (g, done, r) = pass(q, s, timeout, &mut after);
            drop(g);
            after.run(q);
            n += done;
            let failed = r.is_err();
            if !retry {
                r?;
            }
            s = q.lock();
            if expired {
                return Ok(n);
            }
            if failed && !cond(&s, n) {
                // One slice before the next try, unless the pass did what
                // the caller waits for.
                s =
                    q.cv.wait_timeout(s, deadline.left(q.options.poll_slice))
                        .unwrap_or_else(|e| e.into_inner())
                        .0;
            }
            continue;
        }
        if deadline.expired() {
            return Ok(n);
        }
        #[cfg(all(test, feature = "mock"))]
        let step = deadline.left(Duration::from_millis(1));
        #[cfg(not(all(test, feature = "mock")))]
        let step = deadline.left(Duration::from_secs(3600));
        s =
            q.cv.wait_timeout(s, step)
                .unwrap_or_else(|e| e.into_inner())
                .0;
    }
}

/// Start the reaper thread of `q`; false when it could not be started.
pub(crate) fn start(q: &Arc<EqInner>) -> bool {
    #[cfg(all(test, feature = "mock"))]
    if testing::take_thread_failure() {
        return false;
    }
    let q2 = Arc::clone(q);
    crate::ending::spawn_named(q.options.name().to_string(), move || run(q2))
}

/// The loop of the reaper thread. It holds the queue until it leaves.
fn run(q: Arc<EqInner>) {
    let mut s = q.lock();
    #[cfg(all(test, feature = "mock"))]
    let mut reported = false;
    loop {
        if s.reaper_may_leave() {
            break;
        }
        if s.polling {
            // `drive` polls, at the end of the process.
            s = q.cv.wait(s).unwrap_or_else(|e| e.into_inner());
            continue;
        }
        if nothing_runs(&s) {
            // Nothing in flight: wait.
            #[cfg(all(test, feature = "mock"))]
            if !reported {
                reported = true;
                drop(s);
                q.backend.registry().hook("ReaperIdle", &());
                s = q.lock();
                continue;
            }
            s = q.cv.wait(s).unwrap_or_else(|e| e.into_inner());
            #[cfg(all(test, feature = "mock"))]
            {
                reported = false;
            }
            continue;
        }
        #[cfg(all(test, feature = "mock"))]
        {
            reported = false;
            drop(s);
            q.backend.registry().hook("ReaperBeforePoll", &());
            s = q.lock();
            if s.reaper_may_leave() || s.polling || nothing_runs(&s) {
                continue;
            }
        }
        let mut after = After::default();
        let (g, _, r) = pass(&q, s, micros(q.options.poll_slice), &mut after);
        drop(g);
        after.run(&q);
        s = q.lock();
        if r.is_err() {
            // One slice before the next try.
            s =
                q.cv.wait_timeout(s, q.options.poll_slice)
                    .unwrap_or_else(|e| e.into_inner())
                    .0;
        }
    }
    drop(s);
    #[cfg(all(test, feature = "mock"))]
    q.backend.registry().hook("ReaperLeaves", &());
    q.reaper_left();
}

/// Test switches of the reaper.
#[cfg(all(test, feature = "mock"))]
pub(crate) mod testing {
    use std::cell::Cell;

    thread_local! {
        /// The next start of a reaper thread on this thread fails.
        static FAIL: Cell<bool> = const { Cell::new(false) };
    }

    /// Make the next start of a reaper thread on this thread fail.
    pub(crate) fn fail_next_thread() {
        FAIL.with(|f| f.set(true));
    }

    pub(super) fn take_thread_failure() -> bool {
        FAIL.with(|f| f.replace(false))
    }
}
