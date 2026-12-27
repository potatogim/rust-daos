// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! [`Eq`](struct@Eq): one native event queue, its creation, close and destroy.
//!
//! A queue is closed (it takes no submit again) by [`Eq::close`] after its
//! drain, by the drop of its last handle, or by a creation that failed
//! after the native queue existed. Its destroy is a second step, always on
//! the helper thread of the backend: one private function moves the
//! destroy state from "not started" to "started" when the whole destroy
//! condition holds, and the helper then calls `daos_eq_destroy` once,
//! never with the force flag.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::mem::ManuallyDrop;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, TryLockError};
use std::time::{Duration, Instant};

use super::block::BlockRef;
use super::buf::{IoBuf, IoBufMut};
use super::op::Submit;
use super::options::{EqOptions, Reaper};
use super::stats::{Counters, EqStats};
use crate::conn::require;
use crate::error::{Error, Result, HELPER_THREAD};
use crate::fork::Stamp;
use crate::gate::Deadline;
use crate::stats::Gauges;
use crate::sys::api::{Group, Raw};
use crate::sys::daos_handle_t;

/// `what` of the [`Error::Unsupported`] for a reaper thread that could not
/// be started.
const QUEUE_THREAD: &str = "the event queue thread";

/// Whether a queue takes submits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Life {
    /// Submits are taken.
    Open,
    /// Closes wait for the work in flight to end (their number); submits
    /// get `Closed`.
    Draining(usize),
    /// No submit is taken again.
    Closed,
}

/// Where the destroy of a queue stands.
#[derive(Debug, Clone)]
pub(crate) enum Destroy {
    NotStarted,
    /// `daos_eq_destroy` was called and has not returned.
    Started,
    /// Its result.
    Done(Result<()>),
}

/// An operation in the table of its queue.
pub(crate) struct Entry {
    pub(crate) block: BlockRef,
    /// `daos_event_fini` failed: the entry stays for good.
    pub(crate) stuck: bool,
}

/// The state under the admission mutex of a queue.
pub(crate) struct QueueState {
    pub(crate) life: Life,
    /// Submits between their admission and their table entry, or their
    /// undo; they hold the queue open like work in flight.
    pub(crate) reservations: usize,
    /// Operations in flight by id; the first entry is the oldest.
    pub(crate) table: BTreeMap<u64, Entry>,
    /// Ids whose event test at submit failed, for the poll owner.
    pub(crate) untested: Vec<u64>,
    /// Blocks removed while a native poll of another thread was in
    /// progress; the poll drops them when it ends.
    pub(crate) kept: Vec<BlockRef>,
    /// A native poll is in progress (the poll ownership).
    pub(crate) polling: bool,
    /// The deadlines of the `Timeout`s of operations in flight.
    pub(crate) timers: BTreeSet<(Instant, u64)>,
    /// The reaper thread runs (thread mode).
    pub(crate) reaper_running: bool,
    pub(crate) destroy: Destroy,
    /// Raised every time a request to the helper for this queue was
    /// refused.
    pub(crate) ask_refused: u64,
    /// Set once, by a creation that failed after the native queue existed:
    /// only the orphan step destroys such a queue.
    pub(crate) orphan: bool,
}

impl QueueState {
    /// Nothing of the queue is admitted or in flight.
    pub(crate) fn idle(&self) -> bool {
        self.reservations == 0 && self.table.is_empty()
    }

    /// Work in flight for a `Busy`: entries and reservations.
    pub(crate) fn busy_count(&self) -> usize {
        self.table.len() + self.reservations
    }

    /// The destroy condition: closed for good, nothing admitted or in
    /// flight, no poll in progress, no reaper, and no destroy started.
    pub(crate) fn destroy_ready(&self) -> bool {
        self.life == Life::Closed
            && self.idle()
            && !self.polling
            && !self.reaper_running
            && matches!(self.destroy, Destroy::NotStarted)
    }

    /// The reaper may leave: no submit for good, nothing admitted, and
    /// nothing in flight but stuck entries.
    pub(crate) fn reaper_may_leave(&self) -> bool {
        self.life == Life::Closed && self.reservations == 0 && self.table.values().all(|e| e.stuck)
    }
}

/// Identities of operations, unique in the process.
static NEXT_OP: AtomicU64 = AtomicU64::new(1);

pub(crate) fn next_op_id() -> u64 {
    NEXT_OP.fetch_add(1, Ordering::SeqCst)
}

/// One native event queue, shared by its handles, its reaper thread and,
/// while its destroy is still to come without a handle, the registry.
pub(crate) struct EqInner {
    pub(crate) backend: Arc<dyn Raw>,
    eqh: daos_handle_t,
    pub(crate) options: EqOptions,
    pub(crate) stamp: Stamp,
    /// Live `Eq` values.
    handles: AtomicUsize,
    /// The queue takes no submit again.
    closed: AtomicBool,
    /// Operations in flight, for the accessor.
    in_flight: AtomicUsize,
    /// Operations whose `Op` was dropped before they completed.
    pub(crate) abandoned: AtomicUsize,
    pub(crate) counters: Counters,
    /// Odd while the poll owner is inside a `daos_eq_poll` with a timeout
    /// above zero: raised right before such a poll and right after it
    /// returned, by the poll owner alone.
    pub(crate) poll_epoch: AtomicU64,
    /// The origin of the oldest-operation counter.
    pub(crate) base: Instant,
    state: Mutex<QueueState>,
    pub(crate) cv: Condvar,
    /// Blocks of this queue that were freed, for tests.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) freed: Arc<AtomicUsize>,
}

impl EqInner {
    pub(crate) fn lock(&self) -> MutexGuard<'_, QueueState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The state, when no one has it locked now.
    pub(crate) fn try_lock(&self) -> Option<MutexGuard<'_, QueueState>> {
        match self.state.try_lock() {
            Ok(s) => Some(s),
            Err(TryLockError::Poisoned(p)) => Some(p.into_inner()),
            Err(TryLockError::WouldBlock) => None,
        }
    }

    pub(crate) fn gauges(&self) -> &Gauges {
        &self.backend.registry().gauges
    }

    /// The native handle.
    pub(crate) fn eqh(&self) -> daos_handle_t {
        self.eqh
    }

    /// Put `block` in the table under the mutex `s`.
    pub(crate) fn enter_table(&self, s: &mut QueueState, block: BlockRef) {
        let h = block.header();
        let (id, len) = (h.id, h.len);
        s.table.insert(
            id,
            Entry {
                block,
                stuck: false,
            },
        );
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        Gauges::up(&self.gauges().async_in_flight);
        self.counters
            .in_flight_bytes
            .fetch_add(len as u64, Ordering::SeqCst);
        self.update_oldest(s);
        self.cv.notify_all();
    }

    /// Take the entry `id` out of the table under the mutex `s`.
    pub(crate) fn leave_table(&self, s: &mut QueueState, id: u64) -> Option<BlockRef> {
        let e = s.table.remove(&id)?;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        Gauges::down(&self.gauges().async_in_flight);
        self.counters
            .in_flight_bytes
            .fetch_sub(e.block.header().len as u64, Ordering::SeqCst);
        self.update_oldest(s);
        self.cv.notify_all();
        Some(e.block)
    }

    fn update_oldest(&self, s: &QueueState) {
        let first = s.table.values().next().map(|e| e.block.header().started);
        self.counters.set_oldest(self.base, first);
    }

    /// Keep this queue on the registry's `held` list (a stuck entry).
    pub(crate) fn hold(self: &Arc<Self>) {
        let mut lists = self.backend.registry().deferred.queues();
        if !lists.held.iter().any(|q| Arc::ptr_eq(q, self)) {
            lists.held.push(Arc::clone(self));
        }
    }

    /// The statistics of the queue.
    pub(crate) fn stats(&self) -> EqStats {
        let c = &self.counters;
        let l = |a: &AtomicU64| a.load(Ordering::SeqCst);
        EqStats {
            submitted: l(&c.submitted),
            completed: l(&c.completed),
            failed: l(&c.failed),
            rejected: l(&c.rejected),
            queue_full: l(&c.queue_full),
            in_flight: self.in_flight.load(Ordering::SeqCst),
            in_flight_bytes: l(&c.in_flight_bytes),
            abandoned: self.abandoned.load(Ordering::SeqCst),
            stuck: c.stuck.load(Ordering::SeqCst),
            oldest_in_flight: if self.stamp.is_foreign() {
                None
            } else {
                c.oldest_at(self.base, crate::gate::now())
            },
            claimed_at_submit: l(&c.claimed_at_submit),
            tests_beside_poll: l(&c.tests_beside_poll),
            event_test_errors: l(&c.event_test_errors),
            poll_errors: l(&c.poll_errors),
            fini_errors: l(&c.fini_errors),
            expired_waits: l(&c.expired_waits),
            waker_panics: l(&c.waker_panics),
            drop_panics: l(&c.drop_panics),
            destroy_pending: c.destroy_pending.load(Ordering::SeqCst),
        }
    }

    /// Close for good under the admission mutex `s`.
    pub(crate) fn close_now(&self, s: &mut QueueState) {
        s.life = Life::Closed;
        self.closed.store(true, Ordering::SeqCst);
        self.cv.notify_all();
    }

    /// Mark a queue whose creation failed: closed and orphan.
    pub(crate) fn mark_orphan(&self) {
        let mut s = self.lock();
        s.orphan = true;
        self.close_now(&mut s);
    }

    /// Ask for the destroy of this queue, whose destroy condition held
    /// under its mutex: the cleanup job, or for an orphan the orphan job.
    /// A refused cleanup request is noted under the mutex, so a close that
    /// waits learns of it whoever asked.
    pub(crate) fn ask_destroy(&self) {
        let registry = self.backend.registry();
        if self.lock().orphan {
            registry.ask_orphans(self.stamp);
            return;
        }
        if !registry.ask(self.stamp) {
            self.lock().ask_refused += 1;
            self.cv.notify_all();
        }
    }

    /// Move the destroy to `Started` when the whole condition holds and the
    /// queue is not an orphan. True: the caller (the helper thread) calls
    /// [`EqInner::destroy_now`] once.
    pub(crate) fn start_destroy(&self) -> bool {
        let mut s = self.lock();
        if s.orphan || !s.destroy_ready() {
            return false;
        }
        self.mark_started(&mut s);
        true
    }

    /// `Started` under the admission mutex `s`, whose destroy condition
    /// holds.
    pub(crate) fn mark_started(&self, s: &mut QueueState) {
        s.destroy = Destroy::Started;
        self.counters.destroy_pending.store(true, Ordering::SeqCst);
        Gauges::up(&self.gauges().queue_destroys_pending);
    }

    /// The native destroy of a queue marked `Started`, its counts and its
    /// result. On the helper thread, with no lock held.
    pub(crate) fn destroy_now(&self) {
        #[cfg(all(test, feature = "mock"))]
        self.backend.registry().hook("QueueDestroyCall", &());
        // SAFETY: the handle came from daos_eq_create; the destroy condition
        // held when it was marked started, so no event of the queue is
        // initialised, and it is destroyed at most once (only the one
        // thread that set Started gets here).
        let rc = unsafe { self.backend.daos_eq_destroy(self.eqh, 0) };
        let g = self.gauges();
        let result = if rc == 0 {
            Gauges::down(&g.queues_open);
            Ok(())
        } else {
            g.queues_leaked.fetch_add(1, Ordering::SeqCst);
            Err(Error::daos("daos_eq_destroy", rc))
        };
        Gauges::down(&g.queue_destroys_pending);
        let mut s = self.lock();
        s.destroy = Destroy::Done(result);
        self.counters.destroy_pending.store(false, Ordering::SeqCst);
        drop(s);
        self.cv.notify_all();
    }

    /// The last handle was dropped: close for good, list the queue on
    /// `held` until its destroy is done, and ask for it when it can start.
    fn last_drop(self: &Arc<Self>) {
        let registry = self.backend.registry();
        let ready = {
            let mut lists = registry.deferred.queues();
            let mut s = self.lock();
            self.close_now(&mut s);
            if !matches!(s.destroy, Destroy::Done(_))
                && !lists.held.iter().any(|q| Arc::ptr_eq(q, self))
            {
                lists.held.push(Arc::clone(self));
            }
            s.destroy_ready()
        };
        if ready {
            self.ask_destroy();
        }
    }

    /// The reaper thread leaves: clear its flag and ask for the destroy
    /// when the condition holds now.
    pub(crate) fn reaper_left(&self) {
        let ready = {
            let mut s = self.lock();
            s.reaper_running = false;
            self.cv.notify_all();
            s.destroy_ready()
        };
        if ready {
            self.ask_destroy();
        }
        #[cfg(all(test, feature = "mock"))]
        self.backend.registry().hook("ReaperLeft", &());
    }
}

/// Counts down the registry's creations in progress on every path where
/// the registration did not do it.
struct Creating<'a> {
    registry: &'a crate::conn::Registry,
    done: bool,
}

impl Drop for Creating<'_> {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        self.registry.lock().creating -= 1;
        self.registry.changed.notify_all();
    }
}

/// Make a queue on `backend` in the process of `stamp`.
pub(crate) fn create(backend: Arc<dyn Raw>, stamp: Stamp, options: &EqOptions) -> Result<Eq> {
    options.check()?;
    require(backend.as_ref(), Group::Eq)?;
    let registry = backend.registry();
    // Admission is checked and the place reserved under one guard of the
    // registry lock.
    let epoch = {
        let mut inner = registry.lock();
        if !inner.admission_open() {
            return Err(Error::ShuttingDown);
        }
        #[cfg(all(test, feature = "mock"))]
        registry.hook("QueueAdmitted", &());
        inner.creating += 1;
        inner.admission_epoch
    };
    let mut creating = Creating {
        registry,
        done: false,
    };
    let mut eqh = daos_handle_t::default();
    // SAFETY: out-pointer to a local; the handle is used only on success.
    let rc = unsafe { backend.daos_eq_create(&mut eqh) };
    if rc != 0 {
        return Err(Error::daos("daos_eq_create", rc));
    }
    let thread = options.reaper == Reaper::Thread;
    let inner = Arc::new(EqInner {
        backend: Arc::clone(&backend),
        eqh,
        options: options.clone(),
        stamp,
        handles: AtomicUsize::new(1),
        closed: AtomicBool::new(false),
        in_flight: AtomicUsize::new(0),
        abandoned: AtomicUsize::new(0),
        counters: Counters::default(),
        poll_epoch: AtomicU64::new(0),
        base: crate::gate::now(),
        #[cfg(all(test, feature = "mock"))]
        freed: Arc::default(),
        state: Mutex::new(QueueState {
            life: Life::Open,
            reservations: 0,
            table: BTreeMap::new(),
            untested: Vec::new(),
            kept: Vec::new(),
            polling: false,
            timers: BTreeSet::new(),
            reaper_running: thread,
            destroy: Destroy::NotStarted,
            ask_refused: 0,
            orphan: false,
        }),
        cv: Condvar::new(),
    });
    let started = !thread || super::reap::start(&inner);
    if !started {
        inner.lock().reaper_running = false;
    }
    // `ask`: no `close_all` runs, so none will ask for the orphan job when
    // it leaves. Worked out under the registry lock, where `calls` changes.
    let (failure, ask) = {
        let mut reg = registry.lock();
        let failure = if !reg.admits_epoch(epoch) {
            Some(Error::ShuttingDown)
        } else if !started {
            Some(Error::Unsupported { what: QUEUE_THREAD })
        } else {
            None
        };
        let ask = {
            let mut lists = registry.deferred.queues();
            match failure {
                None => {
                    lists.live.retain(|w| w.strong_count() > 0);
                    lists.live.push(Arc::downgrade(&inner));
                    false
                }
                Some(_) => {
                    inner.mark_orphan();
                    lists.orphans.push(Arc::clone(&inner));
                    lists.calls == 0
                }
            }
        };
        Gauges::up(&registry.gauges.queues_open);
        #[cfg(all(test, feature = "mock"))]
        registry.hook("QueueCountDown", &());
        reg.creating -= 1;
        creating.done = true;
        (failure, ask)
    };
    registry.changed.notify_all();
    match failure {
        None => Ok(Eq {
            inner: ManuallyDrop::new(inner),
            stamp,
        }),
        Some(e) => {
            if ask {
                registry.ask_orphans(stamp);
            }
            Err(e)
        }
    }
}

/// An event queue of DAOS (`daos_eq_create`) and the operations submitted
/// to it.
///
/// Clones share the queue. The queue is closed by [`Eq::close`] or when its
/// last clone is dropped; its native destroy runs on the helper thread of
/// the backend (see [`close_all`](crate::close_all)).
///
/// In a fork child every method that can fail returns [`Error::Forked`],
/// and clones and drops touch nothing.
pub struct Eq {
    /// Not dropped in a fork child.
    inner: ManuallyDrop<Arc<EqInner>>,
    stamp: Stamp,
}

impl Eq {
    /// A queue of the loaded library.
    ///
    /// Needs a completed [`init`](crate::init) ([`Error::NotInitialized`]).
    /// The options are checked next ([`Error::InvalidArgument`]), before the
    /// library is asked. A library without the event queue functions returns
    /// [`Error::MissingSymbol`]. While [`close_all`](crate::close_all) runs
    /// and after [`shutdown`](crate::shutdown) the result is
    /// [`Error::ShuttingDown`]; a creation that was in progress when such a
    /// call began is refused when it ends, and its native queue is destroyed
    /// once the call has left. In thread mode a reaper thread that cannot be
    /// started is [`Error::Unsupported`].
    pub fn new(options: &EqOptions) -> Result<Eq> {
        let rt = crate::runtime::runtime()?;
        create(rt.backend.clone(), rt.stamp, options)
    }

    /// A queue of an in-memory backend (feature `mock`). Needs no
    /// [`init`](crate::init).
    ///
    /// The backend decides when an operation completes: at the next poll of
    /// its queue by default, in the order set with
    /// [`MemDfs::complete_order`](crate::mock::MemDfs::complete_order), inside
    /// the submit with
    /// [`MemDfs::complete_inline`](crate::mock::MemDfs::complete_inline), or
    /// when a
    /// [`MemDfs::hold_completions`](crate::mock::MemDfs::hold_completions)
    /// lets it go.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use std::time::Duration;
    ///
    /// use daos::eq::{Done, Eq, EqOptions, Op, Waited};
    /// use daos::mock::MemDfs;
    /// use daos::Dfs;
    ///
    /// /// Waits until the operation has ended. One `wait` can end before that;
    /// /// it gives the operation back then.
    /// fn ended<T, B>(mut op: Op<T, B>) -> Result<Done<T, B>, daos::Error> {
    ///     loop {
    ///         match op.wait(Duration::from_secs(5)) {
    ///             Waited::Done(done) => return Ok(done),
    ///             Waited::Pending(same) => op = same,
    ///             Waited::Lost(e) => return Err(e),
    ///         }
    ///     }
    /// }
    ///
    /// # fn main() -> Result<(), daos::Error> {
    /// let mem = Arc::new(MemDfs::new());
    /// let dfs = Dfs::connect_mock(mem.clone())?;
    /// let file = dfs.create("/sample")?;
    /// let eq = Eq::new_mock(mem, &EqOptions::new())?;
    ///
    /// // Two writes at once.
    /// let first = eq.write_at(&file, vec![1u8; 4096], 0).map_err(|r| r.error)?;
    /// let second = eq.write_at(&file, vec![2u8; 4096], 4096).map_err(|r| r.error)?;
    /// // The read needs both of them, so it starts when they have succeeded.
    /// ended(first)?.result?;
    /// ended(second)?.result?;
    ///
    /// let read = eq.read_at(&file, vec![0u8; 8192], 0).map_err(|r| r.error)?;
    /// let done = ended(read)?;
    /// assert_eq!(done.result?, 8192); // the bytes read, as File::read_at
    /// assert_eq!(done.buf[4096], 2); // the buffer, handed back
    /// eq.close(Duration::from_secs(5))
    /// # }
    /// ```
    #[cfg(feature = "mock")]
    pub fn new_mock(backend: Arc<crate::mock::MemDfs>, options: &EqOptions) -> Result<Eq> {
        let backend = backend.of_this_process()?;
        // Before anything of the backend is set up.
        options.check()?;
        backend.ensure_init()?;
        let stamp = backend.stamp();
        let raw: Arc<dyn Raw> = backend;
        create(raw, stamp, options)
    }

    /// Reap completed operations on this thread ([`Reaper::Caller`] only),
    /// waiting at most `wait` for the first one; returns how many were
    /// reaped. With nothing in flight it returns `Ok(0)` at once. A wait of
    /// zero still reaps what is ready, with one non-blocking poll, unless
    /// another thread polls the queue at that moment. The wakers of the
    /// reaped operations and the destructors of their dropped buffers run
    /// on this thread, after it gave up the poll.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] in thread mode, [`Error::Forked`] in a
    /// fork child, [`Error::Daos`] with `op` `"daos_eq_poll"` when the poll
    /// failed.
    pub fn poll(&self, wait: Duration) -> Result<usize> {
        self.stamp.check_cold()?;
        if self.inner.options.reaper == Reaper::Thread {
            return Err(Error::InvalidArgument("Eq::poll needs Reaper::Caller"));
        }
        let deadline = Deadline::after(wait);
        super::reap::caller_loop(&self.inner, &deadline, false, |s, n| {
            n > 0 || s.table.is_empty()
        })
    }

    /// Read `buf.len()` bytes at `offset` of `file` into `buf`. The result
    /// is the count, as [`File::read_at`](crate::File::read_at) returns
    /// it. A refused submit gives the buffer back in [`Rejected`](super::Rejected).
    pub fn read_at<B: IoBufMut>(
        &self,
        file: &crate::File,
        buf: B,
        offset: u64,
    ) -> Submit<usize, B> {
        super::file::read_at(self.stamp, &self.inner, file, buf, offset)
    }

    /// Write all of `buf` at `offset` of `file`, as
    /// [`File::write_all_at`](crate::File::write_all_at) does. A refused
    /// submit gives the buffer back in [`Rejected`](super::Rejected).
    pub fn write_at<B: IoBuf>(&self, file: &crate::File, buf: B, offset: u64) -> Submit<(), B> {
        super::file::write_at(self.stamp, &self.inner, file, buf, offset)
    }

    /// Read `buf.len()` bytes of `array` from cell `index` into `buf`: one
    /// range of `buf.len() / cell_size` cells, without a transaction. The
    /// result is that of [`Array::read_at`](crate::Array::read_at) with no
    /// transaction, with the counters of a byte array.
    ///
    /// A length that is no multiple of the cell size, or a range that does
    /// not fit the index range, is refused with
    /// [`Error::InvalidArgument`](crate::Error::InvalidArgument) before the
    /// queue is asked. A buffer of length zero completes at once without an
    /// event. The handle may be closed or dropped while the operation runs:
    /// it is closed after the operation completed, and
    /// [`Container::close`](crate::Container::close) is
    /// [`Busy`](crate::Error::Busy) meanwhile. Normally the helper thread
    /// closes it after the operation, and a failure of that close is counted
    /// in `Stats::deferred_release_errors`. A close of its container can come
    /// first: [`Container::close`](crate::Container::close) closes it on its
    /// own thread and returns a failure of that close, and
    /// [`close_all`](crate::close_all) has the helper thread close it, waits,
    /// and reports such a failure in its
    /// [`CloseReport`](crate::CloseReport); neither counts in
    /// `deferred_release_errors`. A refused submit gives the buffer back in
    /// [`Rejected`](super::Rejected).
    pub fn array_read_at<B: IoBufMut>(
        &self,
        array: &crate::Array,
        index: u64,
        buf: B,
    ) -> Submit<crate::array::ArrayRead, B> {
        super::obj::array_read_at(self.stamp, &self.inner, array, index, buf)
    }

    /// Write all of `buf` to `array` from cell `index`: one range of
    /// `buf.len() / cell_size` cells, without a transaction, as
    /// [`Array::write_at`](crate::Array::write_at) with no transaction does.
    /// The rules on the length, the handle and the container are those of
    /// [`Eq::array_read_at`].
    pub fn array_write_at<B: IoBuf>(
        &self,
        array: &crate::Array,
        index: u64,
        buf: B,
    ) -> Submit<(), B> {
        super::obj::array_write_at(self.stamp, &self.inner, array, index, buf)
    }

    /// Read the value of `key` of `kv` into `buf`, without a transaction.
    /// The result is that of [`Kv::get_into`](crate::Kv::get_into) with no
    /// transaction: `None` when the key is absent, `Some(size)` when the
    /// value fit, and [`Error::BufferTooSmall`](crate::Error::BufferTooSmall)
    /// in [`Done`](super::Done), with the buffer, when it did not. An empty
    /// `buf` asks the library for the size through the queue: `None` when
    /// the key is absent, `BufferTooSmall` with the size otherwise.
    ///
    /// A key that is empty or holds a NUL is refused with
    /// [`Error::InvalidArgument`](crate::Error::InvalidArgument) before the
    /// queue is asked. The key is copied at the submit; the caller's string
    /// is not used afterwards. The rules on the handle and the container
    /// are those of [`Eq::array_read_at`]. A refused submit gives the
    /// buffer back in [`Rejected`](super::Rejected).
    pub fn kv_get<B: IoBufMut>(
        &self,
        kv: &crate::Kv,
        key: &str,
        buf: B,
    ) -> Submit<Option<usize>, B> {
        super::obj::kv_get(self.stamp, &self.inner, kv, key, buf)
    }

    /// Store `value` under `key` of `kv`, without a transaction and without
    /// a condition, as [`Kv::put`](crate::Kv::put) with no transaction
    /// does. An empty value is refused as `Kv::put` refuses it; the rules
    /// on the key, the handle and the container are those of
    /// [`Eq::kv_get`].
    pub fn kv_put<B: IoBuf>(&self, kv: &crate::Kv, key: &str, value: B) -> Submit<(), B> {
        super::obj::kv_put(self.stamp, &self.inner, kv, key, value)
    }

    /// Remove `key` of `kv`, without a transaction, as
    /// [`Kv::remove`](crate::Kv::remove) with no transaction does. The
    /// operation has no buffer: [`Done::buf`](super::Done) and
    /// [`Rejected::buf`](super::Rejected) are `()`. It takes a place of
    /// `max_in_flight` and adds nothing to `in_flight_bytes`. The rules on
    /// the key, the handle and the container are those of [`Eq::kv_get`].
    pub fn kv_remove(&self, kv: &crate::Kv, key: &str) -> Submit<(), ()> {
        super::obj::kv_remove(self.stamp, &self.inner, kv, key)
    }

    /// Read the single value of `dkey`/`akey` of `object` into `buf`,
    /// without a transaction and without a condition. The result is that of
    /// [`Object::get_single`](crate::obj::Object::get_single) with no
    /// transaction: `None` when there is no value, `Some(size)` when the
    /// value fit, and [`Error::BufferTooSmall`](crate::Error::BufferTooSmall)
    /// in [`Done`](super::Done), with the buffer, when it did not. An empty
    /// `buf` asks the library for the size through the queue: `None` when
    /// there is no value, `BufferTooSmall` with the size otherwise.
    ///
    /// A key that is empty, or not 8 bytes on a level whose keys are
    /// integers, is refused with
    /// [`Error::InvalidArgument`](crate::Error::InvalidArgument) before the
    /// queue is asked. The keys are copied at the submit; the caller's
    /// slices are not used afterwards. The rules on the handle and the
    /// container are those of [`Eq::array_read_at`]. A refused submit gives
    /// the buffer back in [`Rejected`](super::Rejected).
    pub fn fetch_single<B: IoBufMut>(
        &self,
        object: &crate::obj::Object,
        dkey: &[u8],
        akey: &[u8],
        buf: B,
    ) -> Submit<Option<usize>, B> {
        super::obj::fetch_single(self.stamp, &self.inner, object, dkey, akey, buf)
    }

    /// Write `value` as the single value of `dkey`/`akey` of `object`,
    /// without a transaction and without a condition, as
    /// [`Object::put_single`](crate::obj::Object::put_single) with no
    /// transaction does. An empty value is refused as `put_single` refuses
    /// it; the rules on the keys, the handle and the container are those of
    /// [`Eq::fetch_single`].
    pub fn update_single<B: IoBuf>(
        &self,
        object: &crate::obj::Object,
        dkey: &[u8],
        akey: &[u8],
        value: B,
    ) -> Submit<(), B> {
        super::obj::update_single(self.stamp, &self.inner, object, dkey, akey, value)
    }

    /// The counters of the queue; atomic reads only.
    pub fn stats(&self) -> EqStats {
        self.inner.stats()
    }

    /// Close the queue and destroy it, waiting at most `timeout`.
    ///
    /// First the queue stops taking submits and waits for the work in
    /// flight. When work is still in flight at the deadline, the queue takes
    /// submits again (unless another close or the drop of the last handle
    /// closed it for good meanwhile) and the result is [`Error::Busy`] with
    /// the number in `async_in_flight`. Otherwise the queue is closed for
    /// good, and the close asks the helper thread for the native destroy and
    /// waits for it:
    ///
    /// - `Ok(())`: the queue is destroyed;
    /// - [`Error::Daos`] with `op` `"daos_eq_destroy"`: the destroy failed;
    ///   it is not tried again, and the native queue is counted in
    ///   [`Stats::queues_leaked`](crate::Stats::queues_leaked);
    /// - [`Error::Unsupported`] with `what` "the helper thread": a request
    ///   for the helper thread was refused while this close waited; the next
    ///   close asks again;
    /// - [`Error::TimedOut`]: the destroy had not ended, or not started, at
    ///   the deadline. The queue is closed for good all the same, and a later
    ///   close returns the outcome.
    ///   [`Stats::queue_destroys_pending`](crate::Stats::queue_destroys_pending)
    ///   counts the destroys that have started.
    ///
    /// A close of a queue that is closed for good waits for the destroy
    /// again and returns its outcome; it makes no second native call. Any
    /// clone may close the queue.
    pub fn close(&self, timeout: Duration) -> Result<()> {
        self.stamp.check_cold()?;
        let q = &**self.inner;
        let deadline = Deadline::after(timeout);
        // The helper thread destroys the queue.
        crate::ending::release();
        let mut s = q.lock();
        // Drain.
        if let Life::Open | Life::Draining(_) = s.life {
            s.life = match s.life {
                Life::Draining(n) => Life::Draining(n + 1),
                _ => Life::Draining(1),
            };
            if q.options.reaper == Reaper::Caller {
                // The closer reaps while it waits.
                drop(s);
                let _ = super::reap::caller_loop(&self.inner, &deadline, true, |s, _| {
                    s.life == Life::Closed || s.idle()
                });
                s = q.lock();
            }
            s = deadline.wait(&q.cv, s, |s| s.life == Life::Closed || s.idle());
            if s.life != Life::Closed {
                if !s.idle() {
                    let left = s.busy_count();
                    s.life = match s.life {
                        Life::Draining(n) if n > 1 => Life::Draining(n - 1),
                        _ => Life::Open,
                    };
                    q.cv.notify_all();
                    return Err(Error::Busy {
                        in_flight: 0,
                        transactions: 0,
                        open_connections: 0,
                        async_in_flight: left,
                    });
                }
                q.close_now(&mut s);
            }
        }
        // Destroy.
        let refused = s.ask_refused;
        if s.destroy_ready() {
            drop(s);
            q.ask_destroy();
            s = q.lock();
        }
        s = deadline.wait(&q.cv, s, |s| {
            matches!(s.destroy, Destroy::Done(_)) || s.ask_refused != refused
        });
        match &s.destroy {
            Destroy::Done(r) => r.clone(),
            _ if s.ask_refused != refused => Err(Error::Unsupported {
                what: HELPER_THREAD,
            }),
            _ => Err(Error::TimedOut {
                op: "daos_eq_destroy",
            }),
        }
    }

    /// The queue takes no submit again.
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::SeqCst)
    }

    /// Operations of this queue in flight: submitted and not yet reaped.
    pub fn in_flight(&self) -> usize {
        self.inner.in_flight.load(Ordering::SeqCst)
    }

    /// Operations in flight whose `Op` was dropped or abandoned.
    pub fn abandoned(&self) -> usize {
        self.inner.abandoned.load(Ordering::SeqCst)
    }

    /// The queue.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn inner(&self) -> &Arc<EqInner> {
        &self.inner
    }
}

#[cfg(all(test, feature = "mock"))]
impl EqInner {
    /// Deadlines registered in the timers.
    pub(crate) fn timer_entries(&self) -> usize {
        self.lock().timers.len()
    }

    /// Where the queue stands.
    pub(crate) fn life(&self) -> Life {
        self.lock().life
    }

    /// Whether the destroy has not started.
    pub(crate) fn destroy_not_started(&self) -> bool {
        matches!(self.lock().destroy, Destroy::NotStarted)
    }

    /// Whether the queue is an orphan.
    pub(crate) fn is_orphan(&self) -> bool {
        self.lock().orphan
    }

    /// Admit work that stands in for an operation.
    pub(crate) fn reserve(&self) {
        self.lock().reservations += 1;
    }

    /// Give such work back.
    pub(crate) fn unreserve(&self) {
        self.lock().reservations -= 1;
        self.cv.notify_all();
    }
}

impl Clone for Eq {
    fn clone(&self) -> Eq {
        if self.stamp.is_foreign() {
            let p = Arc::as_ptr(&self.inner);
            // SAFETY: `p` comes from a live `Arc` (this value holds it). The
            // count is not raised, and the copy is never dropped: in a fork
            // child the drop of an `Eq` returns before it touches `inner`.
            let copy = unsafe { Arc::from_raw(p) };
            return Eq {
                inner: ManuallyDrop::new(copy),
                stamp: self.stamp,
            };
        }
        self.inner.handles.fetch_add(1, Ordering::SeqCst);
        Eq {
            inner: ManuallyDrop::new(Arc::clone(&self.inner)),
            stamp: self.stamp,
        }
    }
}

impl Drop for Eq {
    fn drop(&mut self) {
        if self.stamp.is_foreign() {
            return; // fork child: no lock, no reference count
        }
        if self.inner.handles.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.inner.last_drop();
        }
        // SAFETY: dropped once, here, in the process that made it.
        unsafe { ManuallyDrop::drop(&mut self.inner) };
    }
}

impl fmt::Debug for Eq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Eq")
            .field("reaper", &self.inner.options.reaper)
            .field("closed", &self.is_closed())
            .field("in_flight", &self.in_flight())
            .finish()
    }
}
