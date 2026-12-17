// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Submits on object, KV and array handles: what a handle gives the submit
//! path, the array kinds (`Eq::array_read_at`, `Eq::array_write_at`), the
//! key-value kinds (`Eq::kv_get`, `Eq::kv_put`, `Eq::kv_remove`) and the
//! single-value kinds (`Eq::fetch_single`, `Eq::update_single`).

use std::cell::Cell;
use std::ffi::CString;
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
use crate::kv::{self, Kv};
use crate::obj::{self, ObjInner, Object, OwnedKey};
use crate::stats::Gauges;
use crate::sys::api::Raw;
use crate::sys::{
    d_iov_t, d_sg_list_t, daos_array_iod_t, daos_event_t, daos_handle_t, daos_iod_t, daos_key_t,
    daos_range_t, DAOS_IOD_SINGLE, DAOS_REC_ANY, DAOS_TX_NONE,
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

/// The key of a KV call and what it needs besides: the library reads the
/// key string until the operation completed, so it lives in the block.
struct KvKey {
    oh: daos_handle_t,
    key: CString,
    native: Arc<Native>,
}

impl KvKey {
    fn new(kv: &Kv, key: CString) -> KvKey {
        let obj = kv.obj();
        KvKey {
            oh: obj.oh,
            key,
            native: Arc::clone(&obj.cont.native),
        }
    }
}

/// The checks of a KV call before the queue is asked; the key that passed
/// them is put in `slot` for the kind.
fn kv_check<'a>(
    key: &'a str,
    slot: &'a Cell<Option<CString>>,
    value: bool,
) -> impl FnOnce(usize) -> Result<()> + 'a {
    move |len| {
        let k = kv::ckey(key)?;
        if value {
            kv::check_value(len)?;
        }
        slot.set(Some(k));
        Ok(())
    }
}

/// The key that passed the checks.
fn checked(slot: &Cell<Option<CString>>) -> CString {
    slot.take().expect("the key passed the checks")
}

/// A read of the value of one key: into a buffer, or with an empty one a
/// query of the size.
pub(crate) struct KvGetOp<B> {
    k: KvKey,
    /// The destination; NULL for a size query.
    buf: *mut u8,
    /// In: the length of the destination. Out: the size of the value,
    /// written by the library at any time until completion.
    size: u64,
    _buf: std::marker::PhantomData<fn() -> B>,
}

impl<B: Send + 'static> Kind for KvGetOp<B> {
    type Out = Option<usize>;
    type Buf = B;
    fn finish(&mut self, ev_error: i32, len: usize) -> Result<Option<usize>> {
        let cap = (len > 0).then_some(len as u64);
        kv::get_result(&self.k.native, ev_error, self.size, cap)
    }
}

impl<B: IoBufMut> Launch for KvGetOp<B> {
    type Target = Arc<ObjInner>;
    const OP: &'static str = "daos_kv_get";
    fn measure(buf: &B) -> Option<usize> {
        Some(IoBuf::len(buf))
    }
    fn zero(_: &Arc<ObjInner>) -> Option<Option<usize>> {
        // An empty destination asks the library for the size.
        None
    }
    fn wants_pointer(len: usize) -> bool {
        len > 0
    }
    fn pointer(buf: &mut B) -> *mut u8 {
        buf.stable_mut_ptr()
    }
    fn bind(&mut self, ptr: *mut u8, len: usize) {
        self.buf = ptr;
        self.size = len as u64;
    }
    fn sent<'a>(obj: &'a Arc<ObjInner>, _q: &'a EqInner) -> Sent<'a> {
        Sent::new(None, Self::OP, None, Some(&obj.cont.native))
    }
    unsafe fn call(&mut self, backend: &dyn Raw, _pass: &Pass<'_>, ev: *mut daos_event_t) -> i32 {
        // SAFETY: as the caller promises; the handle is open under the pass
        // of its container; the key, the size and the destination live in
        // the block, which does not move, until the operation completed.
        unsafe {
            backend.daos_kv_get(
                self.k.oh,
                DAOS_TX_NONE,
                0,
                self.k.key.as_ptr(),
                &mut self.size,
                self.buf.cast(),
                ev.cast(),
            )
        }
    }
}

/// A put of one value without a condition.
pub(crate) struct KvPutOp<B> {
    k: KvKey,
    value: *const u8,
    len: u64,
    _buf: std::marker::PhantomData<fn() -> B>,
}

impl<B: Send + 'static> Kind for KvPutOp<B> {
    type Out = ();
    type Buf = B;
    fn finish(&mut self, ev_error: i32, _len: usize) -> Result<()> {
        kv::put_result(&self.k.native, ev_error)
    }
}

impl<B: IoBuf> Launch for KvPutOp<B> {
    type Target = Arc<ObjInner>;
    const OP: &'static str = "daos_kv_put";
    fn measure(buf: &B) -> Option<usize> {
        Some(IoBuf::len(buf))
    }
    fn zero(_: &Arc<ObjInner>) -> Option<()> {
        // Refused by the checks before this step.
        None
    }
    fn wants_pointer(len: usize) -> bool {
        len > 0
    }
    fn pointer(buf: &mut B) -> *mut u8 {
        buf.stable_ptr() as *mut u8
    }
    fn bind(&mut self, ptr: *mut u8, len: usize) {
        self.value = ptr;
        self.len = len as u64;
    }
    fn sent<'a>(obj: &'a Arc<ObjInner>, _q: &'a EqInner) -> Sent<'a> {
        Sent::new(None, Self::OP, None, Some(&obj.cont.native))
    }
    unsafe fn call(&mut self, backend: &dyn Raw, _pass: &Pass<'_>, ev: *mut daos_event_t) -> i32 {
        // SAFETY: as for a get; the library only reads the key and the
        // value.
        unsafe {
            backend.daos_kv_put(
                self.k.oh,
                DAOS_TX_NONE,
                0,
                self.k.key.as_ptr(),
                self.len,
                self.value.cast(),
                ev.cast(),
            )
        }
    }
}

/// A remove of one key: an operation without a buffer.
pub(crate) struct KvRemoveOp {
    k: KvKey,
}

impl Kind for KvRemoveOp {
    type Out = ();
    type Buf = ();
    fn finish(&mut self, ev_error: i32, _len: usize) -> Result<()> {
        kv::remove_result(&self.k.native, ev_error)
    }
}

impl Launch for KvRemoveOp {
    type Target = Arc<ObjInner>;
    const OP: &'static str = "daos_kv_remove";
    fn measure(_: &()) -> Option<usize> {
        None
    }
    fn zero(_: &Arc<ObjInner>) -> Option<()> {
        None
    }
    fn wants_pointer(_: usize) -> bool {
        false
    }
    fn pointer(_: &mut ()) -> *mut u8 {
        unreachable!("an operation without a buffer has no pointer")
    }
    fn bind(&mut self, _: *mut u8, _: usize) {}
    fn sent<'a>(obj: &'a Arc<ObjInner>, _q: &'a EqInner) -> Sent<'a> {
        Sent::new(None, Self::OP, None, Some(&obj.cont.native))
    }
    unsafe fn call(&mut self, backend: &dyn Raw, _pass: &Pass<'_>, ev: *mut daos_event_t) -> i32 {
        // SAFETY: as for a get; the library only reads the key.
        unsafe {
            backend.daos_kv_remove(self.k.oh, DAOS_TX_NONE, 0, self.k.key.as_ptr(), ev.cast())
        }
    }
}

pub(crate) fn kv_get<B: IoBufMut>(
    stamp: Stamp,
    q: &Arc<EqInner>,
    kv: &Kv,
    key: &str,
    buf: B,
) -> Submit<Option<usize>, B> {
    let k = Cell::new(None);
    submit(stamp, q, kv.obj(), buf, kv_check(key, &k, false), || {
        KvGetOp {
            k: KvKey::new(kv, checked(&k)),
            buf: std::ptr::null_mut(),
            size: 0,
            _buf: std::marker::PhantomData,
        }
    })
}

pub(crate) fn kv_put<B: IoBuf>(
    stamp: Stamp,
    q: &Arc<EqInner>,
    kv: &Kv,
    key: &str,
    value: B,
) -> Submit<(), B> {
    let k = Cell::new(None);
    submit(stamp, q, kv.obj(), value, kv_check(key, &k, true), || {
        KvPutOp {
            k: KvKey::new(kv, checked(&k)),
            value: std::ptr::null(),
            len: 0,
            _buf: std::marker::PhantomData,
        }
    })
}

pub(crate) fn kv_remove(stamp: Stamp, q: &Arc<EqInner>, kv: &Kv, key: &str) -> Submit<(), ()> {
    let k = Cell::new(None);
    submit(stamp, q, kv.obj(), (), kv_check(key, &k, false), || {
        KvRemoveOp {
            k: KvKey::new(kv, checked(&k)),
        }
    })
}

/// The descriptors of one single value: the library reads the keys, the
/// iod and the list until the operation completed, and a fetch writes the
/// size of the value into the iod.
struct SingleIo {
    oh: daos_handle_t,
    dkey: OwnedKey,
    akey: OwnedKey,
    dkey_iov: daos_key_t,
    iod: daos_iod_t,
    iov: d_iov_t,
    sgl: d_sg_list_t,
    native: Arc<Native>,
}

fn no_iov() -> d_iov_t {
    d_iov_t {
        iov_buf: std::ptr::null_mut(),
        iov_buf_len: 0,
        iov_len: 0,
    }
}

impl SingleIo {
    /// The descriptors of the keys `(dkey, akey)`, with `size` in the iod.
    fn new(object: &Object, (dkey, akey): (OwnedKey, OwnedKey), size: u64) -> SingleIo {
        let obj = &object.inner;
        SingleIo {
            oh: obj.oh,
            dkey,
            akey,
            dkey_iov: no_iov(),
            iod: daos_iod_t {
                iod_name: no_iov(),
                iod_type: DAOS_IOD_SINGLE,
                iod_size: size,
                iod_flags: 0,
                iod_nr: 1,
                iod_recxs: std::ptr::null_mut(),
            },
            iov: no_iov(),
            sgl: d_sg_list_t {
                sg_nr: 0,
                sg_nr_out: 0,
                sg_iovs: std::ptr::null_mut(),
            },
            native: Arc::clone(&obj.cont.native),
        }
    }

    /// The buffer of `len` bytes at `ptr`.
    fn bind(&mut self, ptr: *mut u8, len: usize) {
        self.iov = d_iov_t {
            iov_buf: ptr.cast(),
            iov_buf_len: len,
            iov_len: len,
        };
    }

    /// Point the key iovs at the keys and the list at the iov, from the
    /// block at its final address, right before the call. An integer key
    /// is pointed at the `u64` inside the block.
    fn link(&mut self) {
        self.dkey_iov = self.dkey.iov();
        self.iod.iod_name = self.akey.iov();
        self.sgl = d_sg_list_t {
            sg_nr: 1,
            sg_nr_out: 0,
            sg_iovs: &mut self.iov,
        };
    }
}

/// The checks of a single-value call before the queue is asked, in the
/// order of the blocking calls: the dkey, for an update the value, the
/// akey. The keys that passed them are put in `slot` for the kind.
fn single_check<'a>(
    object: &'a Object,
    dkey: &'a [u8],
    akey: &'a [u8],
    slot: &'a Cell<Option<(OwnedKey, OwnedKey)>>,
    value: bool,
) -> impl FnOnce(usize) -> Result<()> + 'a {
    move |len| {
        let d = object.owned_key(dkey, true)?;
        if value {
            obj::check_single_value(len)?;
        }
        let a = object.owned_key(akey, false)?;
        slot.set(Some((d, a)));
        Ok(())
    }
}

/// The keys that passed the checks.
fn checked_keys(slot: &Cell<Option<(OwnedKey, OwnedKey)>>) -> (OwnedKey, OwnedKey) {
    slot.take().expect("the keys passed the checks")
}

/// A fetch of one single value: into a buffer, or with an empty one a
/// query of the size.
pub(crate) struct FetchSingleOp<B> {
    io: SingleIo,
    /// A destination of length 0: the call passes no list.
    query: bool,
    _buf: std::marker::PhantomData<fn() -> B>,
}

impl<B: Send + 'static> Kind for FetchSingleOp<B> {
    type Out = Option<usize>;
    type Buf = B;
    fn finish(&mut self, ev_error: i32, len: usize) -> Result<Option<usize>> {
        let cap = (len > 0).then_some(len as u64);
        obj::single_result(&self.io.native, ev_error, self.io.iod.iod_size, cap)
    }
}

impl<B: IoBufMut> Launch for FetchSingleOp<B> {
    type Target = Arc<ObjInner>;
    const OP: &'static str = "daos_obj_fetch";
    fn measure(buf: &B) -> Option<usize> {
        Some(IoBuf::len(buf))
    }
    fn zero(_: &Arc<ObjInner>) -> Option<Option<usize>> {
        // An empty destination asks the library for the size.
        None
    }
    fn wants_pointer(len: usize) -> bool {
        len > 0
    }
    fn pointer(buf: &mut B) -> *mut u8 {
        buf.stable_mut_ptr()
    }
    fn bind(&mut self, ptr: *mut u8, len: usize) {
        self.io.bind(ptr, len);
        self.query = len == 0;
    }
    fn sent<'a>(obj: &'a Arc<ObjInner>, _q: &'a EqInner) -> Sent<'a> {
        Sent::new(None, Self::OP, None, Some(&obj.cont.native))
    }
    unsafe fn call(&mut self, backend: &dyn Raw, _pass: &Pass<'_>, ev: *mut daos_event_t) -> i32 {
        self.io.link();
        // A size query passes no list: with one, the library does not ask
        // for the size of a single value.
        let sgls: *mut d_sg_list_t = if self.query {
            std::ptr::null_mut()
        } else {
            &mut self.io.sgl
        };
        // SAFETY: as the caller promises; the handle is open under the pass
        // of its container; the keys, the iod, the iov and the list live in
        // the block, which does not move, until the operation completed;
        // no I/O map.
        unsafe {
            backend.daos_obj_fetch(
                self.io.oh,
                DAOS_TX_NONE,
                0,
                &mut self.io.dkey_iov,
                1,
                &mut self.io.iod,
                sgls,
                std::ptr::null_mut(),
                ev.cast(),
            )
        }
    }
}

#[cfg(all(test, feature = "mock"))]
impl<B: Send + 'static> FetchSingleOp<B> {
    /// The address of the integer dkey kept in the block of `r`, read
    /// without a borrow of the kind. Panics when the block holds the dkey
    /// as bytes.
    ///
    /// # Safety
    ///
    /// `r` is a reference to a block of this kind (as for
    /// [`Block::kind`](super::block::Block::kind)), and nothing writes the
    /// dkey meanwhile: the library only reads it.
    pub(crate) unsafe fn int_dkey_at(r: &super::block::BlockRef) -> usize {
        let b = r.as_ptr().cast::<super::block::Block<Self>>().as_ptr();
        // SAFETY: as the caller promises; the block lives while `r` does.
        match unsafe { &*std::ptr::addr_of!((*(*b).kind.get()).io.dkey) } {
            OwnedKey::U64(v) => v as *const u64 as usize,
            OwnedKey::Bytes(k) => panic!("the dkey is kept as {} bytes", k.len()),
        }
    }
}

/// An update of one single value without a condition.
pub(crate) struct UpdateSingleOp<B> {
    io: SingleIo,
    _buf: std::marker::PhantomData<fn() -> B>,
}

impl<B: Send + 'static> Kind for UpdateSingleOp<B> {
    type Out = ();
    type Buf = B;
    fn finish(&mut self, ev_error: i32, _len: usize) -> Result<()> {
        obj::update_result(&self.io.native, ev_error)
    }
}

impl<B: IoBuf> Launch for UpdateSingleOp<B> {
    type Target = Arc<ObjInner>;
    const OP: &'static str = "daos_obj_update";
    fn measure(buf: &B) -> Option<usize> {
        Some(IoBuf::len(buf))
    }
    fn zero(_: &Arc<ObjInner>) -> Option<()> {
        // Refused by the checks before this step.
        None
    }
    fn wants_pointer(len: usize) -> bool {
        len > 0
    }
    fn pointer(buf: &mut B) -> *mut u8 {
        buf.stable_ptr() as *mut u8
    }
    fn bind(&mut self, ptr: *mut u8, len: usize) {
        self.io.bind(ptr, len);
        self.io.iod.iod_size = len as u64;
    }
    fn sent<'a>(obj: &'a Arc<ObjInner>, _q: &'a EqInner) -> Sent<'a> {
        Sent::new(None, Self::OP, None, Some(&obj.cont.native))
    }
    unsafe fn call(&mut self, backend: &dyn Raw, _pass: &Pass<'_>, ev: *mut daos_event_t) -> i32 {
        self.io.link();
        // SAFETY: as for a fetch; the library only reads the keys, the
        // descriptors and the value.
        unsafe {
            backend.daos_obj_update(
                self.io.oh,
                DAOS_TX_NONE,
                0,
                &mut self.io.dkey_iov,
                1,
                &mut self.io.iod,
                &mut self.io.sgl,
                ev.cast(),
            )
        }
    }
}

pub(crate) fn fetch_single<B: IoBufMut>(
    stamp: Stamp,
    q: &Arc<EqInner>,
    object: &Object,
    dkey: &[u8],
    akey: &[u8],
    buf: B,
) -> Submit<Option<usize>, B> {
    let k = Cell::new(None);
    let check = single_check(object, dkey, akey, &k, false);
    submit(stamp, q, &object.inner, buf, check, || FetchSingleOp {
        io: SingleIo::new(object, checked_keys(&k), DAOS_REC_ANY),
        query: true,
        _buf: std::marker::PhantomData,
    })
}

pub(crate) fn update_single<B: IoBuf>(
    stamp: Stamp,
    q: &Arc<EqInner>,
    object: &Object,
    dkey: &[u8],
    akey: &[u8],
    value: B,
) -> Submit<(), B> {
    let k = Cell::new(None);
    let check = single_check(object, dkey, akey, &k, true);
    submit(stamp, q, &object.inner, value, check, || UpdateSingleOp {
        io: SingleIo::new(object, checked_keys(&k), 0),
        _buf: std::marker::PhantomData,
    })
}
