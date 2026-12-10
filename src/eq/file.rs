// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Submits of file reads and writes (`Eq::read_at`, `Eq::write_at`).

use std::sync::atomic::Ordering;
use std::sync::Arc;

use super::block::{Block, BlockRef, Keep, Kind, NATIVE_DONE, SUBMIT_RETURNED};
use super::buf::{IoBuf, IoBufMut};
use super::op::{Op, Rejected, Submit};
use super::queue::{next_op_id, EqInner, Life};
use super::reap::{finalise, stuck, After};
use super::stats::Counters;
use crate::error::{Error, Result};
use crate::fork::Stamp;
use crate::gate::Lease;
use crate::stats::{Gauges, IoGauge};
use crate::sys::{d_iov_t, d_sg_list_t, DAOS_EQ_NOWAIT};
use crate::File;

/// A file read: what C writes, and how its result reads.
pub(crate) struct FileRead<B> {
    iov: d_iov_t,
    sgl: d_sg_list_t,
    read_size: u64,
    gauges: Arc<Gauges>,
    path: String,
    _buf: std::marker::PhantomData<fn() -> B>,
}

impl<B: Send + 'static> Kind for FileRead<B> {
    type Out = usize;
    type Buf = B;
    fn finish(&mut self, ev_error: i32, len: usize) -> Result<usize> {
        let g = &self.gauges.file_read;
        if ev_error != 0 {
            g.io_done(None);
            return Err(Error::dfs("dfs_read", ev_error, self.path.as_str()));
        }
        let n = (self.read_size as usize).min(len);
        g.io_done(Some(n));
        Ok(n)
    }
}

/// A file write.
pub(crate) struct FileWrite<B> {
    iov: d_iov_t,
    sgl: d_sg_list_t,
    gauges: Arc<Gauges>,
    path: String,
    _buf: std::marker::PhantomData<fn() -> B>,
}

impl<B: Send + 'static> Kind for FileWrite<B> {
    type Out = ();
    type Buf = B;
    fn finish(&mut self, ev_error: i32, len: usize) -> Result<()> {
        let g = &self.gauges.file_write;
        if ev_error != 0 {
            g.io_done(None);
            return Err(Error::dfs("dfs_write", ev_error, self.path.as_str()));
        }
        g.io_done(Some(len));
        Ok(())
    }
}

/// The direction of a submit and its kind.
trait Direction<B>: Kind<Buf = B> + Sized {
    const OP: &'static str;
    fn gauge(g: &Gauges) -> &IoGauge;
    fn zero() -> Self::Out;
    fn make(gauges: Arc<Gauges>, path: String) -> Self;
    /// The one pointer call, on the buffer at its final place.
    fn pointer(buf: &mut B) -> *mut u8;
    /// The iov and sgl of this kind, pointing at `ptr`.
    fn bind(&mut self, ptr: *mut u8, len: usize);
    /// The native call.
    ///
    /// # Safety
    ///
    /// Live mount and object under a pass; the event is initialised.
    unsafe fn call(
        &mut self,
        backend: &dyn crate::sys::api::Raw,
        dfs: *mut crate::sys::dfs_t,
        obj: *mut crate::sys::dfs_obj_t,
        off: u64,
        ev: *mut crate::sys::daos_event_t,
    ) -> i32;
}

fn sgl_of(iov: &mut d_iov_t, ptr: *mut u8, len: usize) -> d_sg_list_t {
    *iov = d_iov_t {
        iov_buf: ptr.cast(),
        iov_buf_len: len,
        iov_len: len,
    };
    d_sg_list_t {
        sg_nr: 1,
        sg_nr_out: 0,
        sg_iovs: iov,
    }
}

impl<B: IoBufMut> Direction<B> for FileRead<B> {
    const OP: &'static str = "dfs_read";
    fn gauge(g: &Gauges) -> &IoGauge {
        &g.file_read
    }
    fn zero() -> usize {
        0
    }
    fn make(gauges: Arc<Gauges>, path: String) -> Self {
        FileRead {
            iov: d_iov_t {
                iov_buf: std::ptr::null_mut(),
                iov_buf_len: 0,
                iov_len: 0,
            },
            sgl: d_sg_list_t {
                sg_nr: 0,
                sg_nr_out: 0,
                sg_iovs: std::ptr::null_mut(),
            },
            read_size: 0,
            gauges,
            path,
            _buf: std::marker::PhantomData,
        }
    }
    fn pointer(buf: &mut B) -> *mut u8 {
        buf.stable_mut_ptr()
    }
    fn bind(&mut self, ptr: *mut u8, len: usize) {
        self.sgl = sgl_of(&mut self.iov, ptr, len);
    }
    unsafe fn call(
        &mut self,
        backend: &dyn crate::sys::api::Raw,
        dfs: *mut crate::sys::dfs_t,
        obj: *mut crate::sys::dfs_obj_t,
        off: u64,
        ev: *mut crate::sys::daos_event_t,
    ) -> i32 {
        // The list points at the iov through this borrow, which the
        // library keeps until the operation completed.
        self.sgl.sg_iovs = &mut self.iov;
        // SAFETY: as the caller promises; sgl, iov and read_size live in the
        // block, which does not move.
        unsafe { backend.dfs_read(dfs, obj, &mut self.sgl, off, &mut self.read_size, ev.cast()) }
    }
}

impl<B: IoBuf> Direction<B> for FileWrite<B> {
    const OP: &'static str = "dfs_write";
    fn gauge(g: &Gauges) -> &IoGauge {
        &g.file_write
    }
    fn zero() {}
    fn make(gauges: Arc<Gauges>, path: String) -> Self {
        FileWrite {
            iov: d_iov_t {
                iov_buf: std::ptr::null_mut(),
                iov_buf_len: 0,
                iov_len: 0,
            },
            sgl: d_sg_list_t {
                sg_nr: 0,
                sg_nr_out: 0,
                sg_iovs: std::ptr::null_mut(),
            },
            gauges,
            path,
            _buf: std::marker::PhantomData,
        }
    }
    fn pointer(buf: &mut B) -> *mut u8 {
        buf.stable_ptr() as *mut u8
    }
    fn bind(&mut self, ptr: *mut u8, len: usize) {
        self.sgl = sgl_of(&mut self.iov, ptr, len);
    }
    unsafe fn call(
        &mut self,
        backend: &dyn crate::sys::api::Raw,
        dfs: *mut crate::sys::dfs_t,
        obj: *mut crate::sys::dfs_obj_t,
        off: u64,
        ev: *mut crate::sys::daos_event_t,
    ) -> i32 {
        // As for a read.
        self.sgl.sg_iovs = &mut self.iov;
        // SAFETY: as the caller promises; dfs_write only reads the bytes.
        unsafe { backend.dfs_write(dfs, obj, &mut self.sgl, off, ev.cast()) }
    }
}

pub(crate) fn read_at<B: IoBufMut>(
    stamp: Stamp,
    q: &Arc<EqInner>,
    file: &File,
    buf: B,
    offset: u64,
) -> Submit<usize, B> {
    submit::<B, FileRead<B>>(stamp, q, file, buf, offset)
}

pub(crate) fn write_at<B: IoBuf>(
    stamp: Stamp,
    q: &Arc<EqInner>,
    file: &File,
    buf: B,
    offset: u64,
) -> Submit<(), B> {
    submit::<B, FileWrite<B>>(stamp, q, file, buf, offset)
}

/// The admission check under the queue mutex: `None` admits.
fn refusal(q: &EqInner, s: &super::queue::QueueState, full: bool) -> Option<Error> {
    if q.backend
        .registry()
        .submits_closed
        .load(std::sync::atomic::Ordering::SeqCst)
        > 0
    {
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
    // SAFETY: the block was never shared, or was taken back out of the
    // table; nothing of the library uses it.
    let (_, buf) = unsafe { Block::<K>::parts(&block) };
    let b = buf
        .take()
        .expect("the buffer is in the block until it is given back");
    drop(block);
    b
}

fn submit<B, K>(
    stamp: Stamp,
    q: &Arc<EqInner>,
    file: &File,
    buf: B,
    offset: u64,
) -> Submit<K::Out, B>
where
    B: IoBuf,
    K: Direction<B>,
{
    // 1. Processes, before any method of the buffer. In a fork child the
    // counters keep the values of the parent: nothing is counted.
    if let Err(e) = stamp.check_cold() {
        return Err(Rejected::new(e, buf));
    }
    let mount = file.mount();
    if let Err(e) = mount.stamp.check() {
        return Err(Rejected::new(e, buf));
    }
    // 2. The one call of len().
    let len = IoBuf::len(&buf);
    if len > isize::MAX as usize {
        return reject(
            q,
            Error::InvalidArgument("the buffer is longer than isize::MAX"),
            buf,
        );
    }
    // 3. The backend of the queue and of the mount.
    let qb = Arc::as_ptr(&q.backend) as *const ();
    let mb = Arc::as_ptr(&mount.backend) as *const ();
    if qb != mb {
        return reject(
            q,
            Error::InvalidArgument("the file belongs to another backend than the queue"),
            buf,
        );
    }
    // 4. Zero length: no event, no call.
    if len == 0 {
        let refused = refusal(q, &q.lock(), false);
        if let Some(e) = refused {
            return reject(q, e, buf);
        }
        if let Err(e) = mount.enter() {
            return reject(q, e, buf);
        }
        return Ok(Op::ready(stamp, next_op_id(), Ok(K::zero()), buf));
    }
    // 5. A first look, then the block, then the one pointer call.
    let refused = refusal(q, &q.lock(), true);
    if let Some(e) = refused {
        return reject(q, e, buf);
    }
    let id = next_op_id();
    let kind = K::make(Arc::clone(mount.gauges()), file.path().to_string());
    let block = Block::alloc(
        kind,
        buf,
        id,
        len,
        #[cfg(all(test, feature = "mock"))]
        Some(Arc::clone(&q.freed)),
    );
    {
        // SAFETY: only this thread holds the block.
        let (kind, buf) = unsafe { Block::<K>::parts(&block) };
        let ptr = K::pointer(buf.as_mut().expect("moved in above"));
        kind.bind(ptr, len);
    }
    #[cfg(all(test, feature = "mock"))]
    q.backend.registry().hook("SubmitPointer", &id);
    // 6. The decision that counts.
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
    // 7. Pass, lease and a use of the file.
    let pass = match mount.enter() {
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
    let keep = match (Lease::new(mount, pass.pass()), file.begin_use()) {
        (Some(lease), Some(slot)) => Keep { lease, slot },
        (lease, slot) => {
            let e = if lease.is_none() {
                Error::InvalidArgument("a submit inside another call of the same mount")
            } else {
                Error::Closed
            };
            drop((lease, slot));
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
    // 10. The native call.
    let gauge = K::gauge(q.gauges());
    // SAFETY: only this thread touches the kind until the library has it;
    // the buffer is not touched again.
    let kind = unsafe { Block::<K>::kind(&block) };
    // SAFETY: live mount and object under the pass; initialised event.
    let rc = unsafe {
        kind.call(
            q.backend.as_ref(),
            pass.dfs(),
            file.obj_raw(),
            offset,
            at.ev(),
        )
    };
    gauge.io_called(len);
    #[cfg(all(test, feature = "mock"))]
    q.backend.registry().hook("SubmitCalled", &id);
    if rc != 0 {
        // Never launched.
        gauge.io_done(None);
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
        let path = file.path().to_string();
        return reject(q, Error::dfs(K::OP, rc, path), give_back::<K>(block));
    }
    // Accepted: the library has the operation.
    Counters::add(&q.counters.submitted);
    // 11. The claim at submit.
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
