// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! The submit path that every kind of operation goes through, from the
//! checks of the process to the claim at submit. A kind says what it is
//! submitted against ([`Target`]) and how it is called ([`Launch`]); the
//! steps, the refusals, the counters and their order are written here once.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use super::block::{At, Block, BlockRef, Header, Keep, Kind, NATIVE_DONE, SUBMIT_RETURNED};
use super::op::{Op, Rejected, Submit};
use super::queue::{next_op_id, EqInner, Life, QueueState};
use super::reap::{finalise, stuck, After};
use super::stats::Counters;
use crate::conn::Native;
use crate::error::{Error, Result};
use crate::fork::Stamp;
use crate::stats::IoGauge;
use crate::sys::api::Raw;
use crate::sys::{daos_event_t, DAOS_EQ_NOWAIT};

/// What an operation is submitted against.
pub(crate) trait Target {
    /// What keeps the target open while the submit runs.
    type Pass<'a>
    where
        Self: 'a;
    /// The refusal of a target that belongs to another backend than the
    /// queue.
    const OTHER_BACKEND: &'static str;
    /// The stamp of the process that opened the target.
    fn stamp(&self) -> Stamp;
    /// The backend of the target, as an address to compare.
    fn backend(&self) -> *const ();
    /// Enter an operation on the target.
    fn enter(&self) -> Result<Self::Pass<'_>>;
    /// What keeps the target open while the library uses the operation.
    fn keep(&self, pass: &Self::Pass<'_>) -> Result<Keep>;
}

/// How a kind of operation is measured, bound and called.
pub(crate) trait Launch: Kind + Sized {
    type Target: Target;
    /// The native function, for the error of a refused call.
    const OP: &'static str;
    /// The one call of `len()`. `None`: the operation has no buffer.
    fn measure(buf: &Self::Buf) -> Option<usize>;
    /// `Some`: a buffer of length zero completes in the crate with this
    /// value, without an event and without a call.
    fn zero(target: &Self::Target) -> Option<Self::Out>;
    /// Whether the pointer method of the buffer is called for `len`.
    fn wants_pointer(len: usize) -> bool;
    /// The one pointer call, on the buffer at its final place.
    fn pointer(buf: &mut Self::Buf) -> *mut u8;
    /// Point what the library reads or writes at `ptr`.
    fn bind(&mut self, ptr: *mut u8, len: usize);
    /// What the submit needs after the native call, taken before it.
    fn sent<'a>(target: &'a Self::Target, q: &'a EqInner) -> Sent<'a>;
    /// The native call.
    ///
    /// # Safety
    ///
    /// The target is open under `pass`; the event is initialised and lies
    /// in the block of this kind, which does not move.
    unsafe fn call(
        &mut self,
        backend: &dyn Raw,
        pass: &<Self::Target as Target>::Pass<'_>,
        ev: *mut daos_event_t,
    ) -> i32;
}

/// Everything the submit uses after the native call returned, so that
/// nothing of the kind is touched again until the finaliser.
pub(crate) struct Sent<'a> {
    gauge: Option<&'a IoGauge>,
    op: &'static str,
    path: Option<&'a str>,
    native: Option<&'a Native>,
}

impl<'a> Sent<'a> {
    /// `gauge`: the counter of the kind, if it has one. `path`: the path in
    /// the error of a refused call, for a file. `native`: the record of the
    /// connection that a `-DER_NO_HDL` marks, for an object.
    pub(crate) fn new(
        gauge: Option<&'a IoGauge>,
        op: &'static str,
        path: Option<&'a str>,
        native: Option<&'a Native>,
    ) -> Self {
        Sent {
            gauge,
            op,
            path,
            native,
        }
    }

    fn io_called(&self, len: usize) {
        if let Some(g) = self.gauge {
            g.io_called(len);
        }
    }

    fn io_failed(&self) {
        if let Some(g) = self.gauge {
            g.io_done(None);
        }
    }

    /// The error of a native call that returned `rc` and was never
    /// launched.
    fn refused(&self, rc: i32) -> Error {
        let e = match self.path {
            Some(path) => Error::dfs(self.op, rc, path),
            None => Error::daos(self.op, rc),
        };
        if let Some(native) = self.native {
            if e.is_no_handle() {
                native.mark();
            }
        }
        e
    }
}

/// The admission check under the queue mutex: `None` admits.
fn refusal(q: &EqInner, s: &QueueState, full: bool) -> Option<Error> {
    if q.backend.registry().submits_closed.load(Ordering::SeqCst) > 0 {
        return Some(Error::ShuttingDown);
    }
    if s.life != Life::Open {
        return Some(Error::Closed);
    }
    if full && s.reservations + s.table.len() >= q.options.max_in_flight {
        return Some(Error::QueueFull {
            max_in_flight: q.options.max_in_flight,
        });
    }
    None
}

fn reject<T, B>(q: &EqInner, e: Error, buf: B) -> Submit<T, B> {
    Counters::add(&q.counters.rejected);
    if matches!(e, Error::QueueFull { .. }) {
        Counters::add(&q.counters.queue_full);
    }
    Err(Rejected::new(e, buf))
}

/// Move the buffer out of a block that only this thread holds, and free
/// the block.
fn give_back<K: Kind>(block: BlockRef) -> K::Buf {
    block.header().unlend();
    // SAFETY: the block was never shared, or was taken back out of the
    // table; nothing of the library uses it.
    let (_, buf) = unsafe { Block::<K>::parts(&block) };
    let b = buf
        .take()
        .expect("the buffer is in the block until it is given back");
    drop(block);
    b
}

/// The test of the event right after an accepted submit, which claims an
/// operation the library has already completed. Returns the result of the
/// test.
#[cfg_attr(not(all(test, feature = "mock")), allow(unused_variables))]
fn claim_at_submit(q: &EqInner, h: &Header, at: At, id: u64) -> i32 {
    let mut flag = false;
    let e0 = q.poll_epoch.load(Ordering::SeqCst);
    #[cfg(all(test, feature = "mock"))]
    q.backend.registry().hook("SubmitTesting", &id);
    // SAFETY: an initialised event whose submit has not returned; the poll
    // owner does not test it.
    let trc = unsafe {
        q.backend
            .daos_event_test(at.ev(), DAOS_EQ_NOWAIT, &mut flag)
    };
    // The test overlapped the span of a poll that may wait: one was open
    // before it, or one began or ended during it.
    let e1 = q.poll_epoch.load(Ordering::SeqCst);
    if e0 & 1 == 1 || e1 != e0 {
        Counters::add(&q.counters.tests_beside_poll);
    }
    #[cfg(all(test, feature = "mock"))]
    q.backend.registry().hook("SubmitTested", &id);
    if trc != 0 {
        Counters::add(&q.counters.event_test_errors);
    } else if flag && h.set(NATIVE_DONE) & NATIVE_DONE == 0 {
        Counters::add(&q.counters.claimed_at_submit);
    }
    trc
}

/// Submit one operation of kind `K` on `target`. `check` gets the length
/// of the buffer and refuses arguments the kind cannot take; `make` builds
/// the kind once the queue has room.
pub(crate) fn submit<K: Launch>(
    stamp: Stamp,
    q: &Arc<EqInner>,
    target: &K::Target,
    buf: K::Buf,
    check: impl FnOnce(usize) -> Result<()>,
    make: impl FnOnce() -> K,
) -> Submit<K::Out, K::Buf> {
    // 1. Processes, before any method of the buffer. In a fork child the
    // counters keep the values of the parent: nothing is counted.
    if let Err(e) = stamp.check_cold() {
        return Err(Rejected::new(e, buf));
    }
    if let Err(e) = target.stamp().check() {
        return Err(Rejected::new(e, buf));
    }
    // 2. The one call of len().
    let measured = K::measure(&buf);
    let len = measured.unwrap_or(0);
    if len > isize::MAX as usize {
        return reject(
            q,
            Error::InvalidArgument("the buffer is longer than isize::MAX"),
            buf,
        );
    }
    // 2b. The arguments of the kind.
    if let Err(e) = check(len) {
        return reject(q, e, buf);
    }
    // 3. The backend of the queue and of the target.
    let qb = Arc::as_ptr(&q.backend) as *const ();
    if qb != target.backend() {
        return reject(q, Error::InvalidArgument(K::Target::OTHER_BACKEND), buf);
    }
    // 4. Zero length: no event, no call.
    if measured == Some(0) {
        if let Some(out) = K::zero(target) {
            let refused = refusal(q, &q.lock(), false);
            if let Some(e) = refused {
                return reject(q, e, buf);
            }
            if let Err(e) = target.enter() {
                return reject(q, e, buf);
            }
            return Ok(Op::ready(stamp, next_op_id(), Ok(out), buf));
        }
    }
    // 5. A first look, then the block, then the one pointer call.
    let refused = refusal(q, &q.lock(), true);
    if let Some(e) = refused {
        return reject(q, e, buf);
    }
    let id = next_op_id();
    let block = Block::alloc(
        make(),
        buf,
        id,
        len,
        #[cfg(all(test, feature = "mock"))]
        Some(Arc::clone(&q.freed)),
    );
    {
        // SAFETY: only this thread holds the block.
        let (kind, buf) = unsafe { Block::<K>::parts(&block) };
        let ptr = if measured.is_some() && K::wants_pointer(len) {
            K::pointer(buf.as_mut().expect("moved in above"))
        } else {
            std::ptr::null_mut()
        };
        kind.bind(ptr, len);
    }
    #[cfg(all(test, feature = "mock"))]
    q.backend.registry().hook("SubmitPointer", &id);
    // One call for the end of the process, from before the reservation until
    // the submit bit is set: an operation in the table of its queue is then
    // either a call in progress or in flight, and a thread that is held
    // here has nothing of the queue or the target.
    let _call = crate::ending::Call::begin(false);
    // 6. Check queue admission again and reserve a place while holding the
    // queue lock.
    {
        let mut s = q.lock();
        if let Some(e) = refusal(q, &s, true) {
            drop(s);
            return reject(q, e, give_back::<K>(block));
        }
        #[cfg(all(test, feature = "mock"))]
        q.backend.registry().hook("SubmitChecked", &id);
        s.reservations += 1;
    }
    #[cfg(all(test, feature = "mock"))]
    q.backend.registry().hook("SubmitReserved", &id);
    let unreserve = |q: &EqInner| {
        let mut s = q.lock();
        s.reservations -= 1;
        q.cv.notify_all();
        let ready = s.destroy_ready();
        drop(s);
        ready
    };
    // 7. Pass, and what keeps the target open.
    let pass = match target.enter() {
        Ok(p) => p,
        Err(e) => {
            let ask = unreserve(q);
            let b = give_back::<K>(block);
            if ask {
                q.ask_destroy();
            }
            return reject(q, e, b);
        }
    };
    let keep = match target.keep(&pass) {
        Ok(k) => k,
        Err(e) => {
            drop(pass);
            let ask = unreserve(q);
            let b = give_back::<K>(block);
            if ask {
                q.ask_destroy();
            }
            return reject(q, e, b);
        }
    };
    let h = block.header();
    let at = block.at();
    // 8. The event.
    // SAFETY: the event is in the block at its final address; the queue
    // exists.
    let rc = unsafe {
        q.backend
            .daos_event_init(at.ev(), q.eqh(), std::ptr::null_mut())
    };
    if rc != 0 {
        drop(keep);
        drop(pass);
        let ask = unreserve(q);
        let b = give_back::<K>(block);
        if ask {
            q.ask_destroy();
        }
        return reject(q, Error::daos("daos_event_init", rc), b);
    }
    // SAFETY: the block is not shared yet.
    unsafe { *h.keep.get() = Some(keep) };
    // 9. The reservation becomes a table entry.
    {
        let mut s = q.lock();
        s.reservations -= 1;
        q.enter_table(&mut s, block.clone());
    }
    // 10. The native call. From its return until the finaliser nothing
    // here touches the kind: the library may write into it at any time.
    let sent = K::sent(target, q);
    // SAFETY: only this thread touches the kind until the library has it;
    // the buffer is not touched again.
    let kind = unsafe { Block::<K>::kind(&block) };
    h.lend();
    // SAFETY: the target is open under the pass; the event is initialised.
    let rc = unsafe { kind.call(q.backend.as_ref(), &pass, at.ev()) };
    sent.io_called(len);
    #[cfg(all(test, feature = "mock"))]
    q.backend.registry().hook("SubmitCalled", &id);
    if rc != 0 {
        // Never launched. The error is made here, before the finaliser, so
        // that a refusal marks its connection whatever the finaliser gives.
        sent.io_failed();
        let e = sent.refused(rc);
        // SAFETY: an initialised event that is not running.
        let frc = unsafe { q.backend.daos_event_fini(at.ev()) };
        if frc != 0 {
            let mut after = After::default();
            h.set(SUBMIT_RETURNED | NATIVE_DONE);
            stuck(q, at, frc, &mut after);
            drop(pass);
            after.run(q);
            // The operation is accepted: its `Op` resolves to the error.
            Counters::add(&q.counters.submitted);
            return Ok(Op::of_block(stamp, block, Arc::clone(q)));
        }
        let (taken, ask) = {
            let mut s = q.lock();
            let t = q.leave_table(&mut s, id);
            (t, s.destroy_ready())
        };
        drop(taken);
        // SAFETY: the block is back with this thread alone.
        drop(unsafe { h.take_keep() });
        drop(pass);
        if ask {
            q.ask_destroy();
        }
        return reject(q, e, give_back::<K>(block));
    }
    // Accepted: the library has the operation.
    Counters::add(&q.counters.submitted);
    // 11. The claim at submit.
    let trc = claim_at_submit(q, h, at, id);
    // 12. The submit bit.
    let old = h.set(SUBMIT_RETURNED);
    #[cfg(all(test, feature = "mock"))]
    q.backend.registry().hook("SubmitBit", &id);
    let mut after = After::default();
    if old & NATIVE_DONE != 0 {
        finalise(q, at, false, &mut after);
    } else if trc != 0 {
        q.lock().untested.push(id);
    }
    // 13.
    drop(pass);
    after.run(q);
    Ok(Op::of_block(stamp, block, Arc::clone(q)))
}
