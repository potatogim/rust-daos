// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Submits on object, KV and array handles: what a handle gives the submit
//! path, and the array kinds (`Eq::array_read_at`, `Eq::array_write_at`).

use std::sync::Arc;

use super::block::{Keep, Kind};
use super::buf::{IoBuf, IoBufMut};
use super::op::Submit;
use super::queue::EqInner;
use super::submit::{submit, Launch, Sent, Target};
use crate::array::{self, Array, ArrayRead};
use crate::conn::Native;
use crate::error::{Error, Result};
use crate::fork::Stamp;
use crate::gate::{Lease, Pass};
use crate::obj::ObjInner;
use crate::stats::Gauges;
use crate::sys::api::Raw;
use crate::sys::{
    d_iov_t, d_sg_list_t, daos_array_iod_t, daos_event_t, daos_handle_t, daos_range_t, DAOS_TX_NONE,
};

impl Target for Arc<ObjInner> {
    type Pass<'a> = Pass<'a>;
    const OTHER_BACKEND: &'static str = "the object belongs to another backend than the queue";
    fn stamp(&self) -> Stamp {
        self.cont.stamp
    }
    fn backend(&self) -> *const () {
        Arc::as_ptr(&self.cont.backend) as *const ()
    }
    fn enter(&self) -> Result<Pass<'_>> {
        ObjInner::enter(self)
    }
    fn keep(&self, pass: &Pass<'_>) -> Result<Keep> {
        match Lease::new(&self.cont, pass) {
            Some(lease) => Ok(Keep::Object {
                lease,
                obj: Arc::clone(self),
            }),
            None => Err(Error::InvalidArgument(
                "a submit inside another call of the same container",
            )),
        }
    }
}

/// The descriptors of one range of an array call: what the library reads
/// and, for a read, writes until the operation completed.
struct ArrayIo {
    oh: daos_handle_t,
    index: u64,
    cell_size: u64,
    range: daos_range_t,
    iod: daos_array_iod_t,
    iov: d_iov_t,
    sgl: d_sg_list_t,
    native: Arc<Native>,
    gauges: Arc<Gauges>,
}

impl ArrayIo {
    fn new(array: &Array, index: u64) -> ArrayIo {
        let obj = array.obj();
        ArrayIo {
            oh: obj.oh,
            index,
            cell_size: array.cell_size(),
            range: daos_range_t {
                rg_idx: index,
                rg_len: 0,
            },
            iod: daos_array_iod_t {
                arr_nr: 0,
                arr_rgs: std::ptr::null_mut(),
                arr_nr_short_read: 0,
                arr_nr_read: 0,
            },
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
            native: Arc::clone(&obj.cont.native),
            gauges: Arc::clone(&obj.cont.gauges),
        }
    }

    /// The range and the buffer of `len` bytes at `ptr`.
    fn bind(&mut self, ptr: *mut u8, len: usize) {
        self.range = daos_range_t {
            rg_idx: self.index,
            rg_len: len as u64 / self.cell_size,
        };
        self.iov = d_iov_t {
            iov_buf: ptr.cast(),
            iov_buf_len: len,
            iov_len: len,
        };
    }

    /// Point the iod at the range and the list at the iov, from the block
    /// at its final address, right before the call.
    fn link(&mut self) {
        self.iod = daos_array_iod_t {
            arr_nr: 1,
            arr_rgs: &mut self.range,
            arr_nr_short_read: 0,
            arr_nr_read: 0,
        };
        self.sgl = d_sg_list_t {
            sg_nr: 1,
            sg_nr_out: 0,
            sg_iovs: &mut self.iov,
        };
    }
}

/// The checks of an array call before the queue is asked: a length that is
/// a whole number of cells and a range that fits the index range.
fn array_check(array: &Array, index: u64) -> impl FnOnce(usize) -> Result<()> + '_ {
    move |len| {
        let cells = array::cells_of(len, array.cell_size())?;
        array::range_fits(index, cells)
    }
}

/// A read of one range of an array.
pub(crate) struct ArrayReadOp<B> {
    io: ArrayIo,
    byte: bool,
    _buf: std::marker::PhantomData<fn() -> B>,
}

impl<B: Send + 'static> Kind for ArrayReadOp<B> {
    type Out = ArrayRead;
    type Buf = B;
    fn finish(&mut self, ev_error: i32, len: usize) -> Result<ArrayRead> {
        let r = array::read_result(&self.io.native, ev_error, self.byte, &self.io.iod);
        // A successful read counts the requested length, as the blocking
        // read does; the cells read are in the result.
        self.io.gauges.array_read.io_done(r.is_ok().then_some(len));
        r
    }
}

impl<B: IoBufMut> Launch for ArrayReadOp<B> {
    type Target = Arc<ObjInner>;
    const OP: &'static str = "daos_array_read";
    fn measure(buf: &B) -> Option<usize> {
        Some(IoBuf::len(buf))
    }
    fn zero(obj: &Arc<ObjInner>) -> Option<ArrayRead> {
        Some(ArrayRead::empty(
            obj.oid.object_type() == Some(crate::obj::ObjectType::ArrayByte),
        ))
    }
    fn wants_pointer(len: usize) -> bool {
        len > 0
    }
    fn pointer(buf: &mut B) -> *mut u8 {
        buf.stable_mut_ptr()
    }
    fn bind(&mut self, ptr: *mut u8, len: usize) {
        self.io.bind(ptr, len);
    }
    fn sent<'a>(obj: &'a Arc<ObjInner>, q: &'a EqInner) -> Sent<'a> {
        Sent::new(
            Some(&q.gauges().array_read),
            Self::OP,
            None,
            Some(&obj.cont.native),
        )
    }
    unsafe fn call(&mut self, backend: &dyn Raw, _pass: &Pass<'_>, ev: *mut daos_event_t) -> i32 {
        self.io.link();
        // SAFETY: as the caller promises; the handle is open under the pass
        // of its container, and the iod, its range, the iov and the list
        // live in the block, which does not move.
        unsafe {
            backend.daos_array_read(
                self.io.oh,
                DAOS_TX_NONE,
                &mut self.io.iod,
                &mut self.io.sgl,
                ev.cast(),
            )
        }
    }
}

/// A write of one range of an array.
pub(crate) struct ArrayWriteOp<B> {
    io: ArrayIo,
    _buf: std::marker::PhantomData<fn() -> B>,
}

impl<B: Send + 'static> Kind for ArrayWriteOp<B> {
    type Out = ();
    type Buf = B;
    fn finish(&mut self, ev_error: i32, len: usize) -> Result<()> {
        let r = array::write_result(&self.io.native, ev_error);
        self.io.gauges.array_write.io_done(r.is_ok().then_some(len));
        r
    }
}

impl<B: IoBuf> Launch for ArrayWriteOp<B> {
    type Target = Arc<ObjInner>;
    const OP: &'static str = "daos_array_write";
    fn measure(buf: &B) -> Option<usize> {
        Some(IoBuf::len(buf))
    }
    fn zero(_: &Arc<ObjInner>) -> Option<()> {
        Some(())
    }
    fn wants_pointer(len: usize) -> bool {
        len > 0
    }
    fn pointer(buf: &mut B) -> *mut u8 {
        buf.stable_ptr() as *mut u8
    }
    fn bind(&mut self, ptr: *mut u8, len: usize) {
        self.io.bind(ptr, len);
    }
    fn sent<'a>(obj: &'a Arc<ObjInner>, q: &'a EqInner) -> Sent<'a> {
        Sent::new(
            Some(&q.gauges().array_write),
            Self::OP,
            None,
            Some(&obj.cont.native),
        )
    }
    unsafe fn call(&mut self, backend: &dyn Raw, _pass: &Pass<'_>, ev: *mut daos_event_t) -> i32 {
        self.io.link();
        // SAFETY: as for a read; the library only reads the bytes.
        unsafe {
            backend.daos_array_write(
                self.io.oh,
                DAOS_TX_NONE,
                &mut self.io.iod,
                &mut self.io.sgl,
                ev.cast(),
            )
        }
    }
}

pub(crate) fn array_read_at<B: IoBufMut>(
    stamp: Stamp,
    q: &Arc<EqInner>,
    array: &Array,
    index: u64,
    buf: B,
) -> Submit<ArrayRead, B> {
    let byte = array.is_byte_array();
    submit(
        stamp,
        q,
        array.obj(),
        buf,
        array_check(array, index),
        || ArrayReadOp {
            io: ArrayIo::new(array, index),
            byte,
            _buf: std::marker::PhantomData,
        },
    )
}

pub(crate) fn array_write_at<B: IoBuf>(
    stamp: Stamp,
    q: &Arc<EqInner>,
    array: &Array,
    index: u64,
    buf: B,
) -> Submit<(), B> {
    submit(
        stamp,
        q,
        array.obj(),
        buf,
        array_check(array, index),
        || ArrayWriteOp {
            io: ArrayIo::new(array, index),
            _buf: std::marker::PhantomData,
        },
    )
}
