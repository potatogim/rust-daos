// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! One operation in memory: a block that holds the native event, the
//! buffer, what C writes, the uses that keep the file open and the result.
//!
//! The block is one heap allocation that never moves. The address that
//! `daos_eq_poll` returns is the address of the event, which is the first
//! field of the header, which is the first field of the block; the layout is
//! asserted below. The block is counted: the table entry of its queue (or
//! the kept list of a poll) and the `Op` hold one reference each, and the
//! last reference frees it.

use std::cell::UnsafeCell;
use std::mem::{align_of, offset_of};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::task::Waker;
use std::time::Instant;

use crate::conn::ContConn;
use crate::dfs::{MountRef, SlotUse};
use crate::error::{Error, Result};
use crate::gate::Lease;
use crate::obj::ObjInner;
use crate::sys::daos_event_t;

/// The submitting call has returned: no submitting code touches the event,
/// the mount or the file pointer any more.
pub(crate) const SUBMIT_RETURNED: u8 = 1;
/// The library is done with the event, its outputs and the buffer.
pub(crate) const NATIVE_DONE: u8 = 2;
/// Set once by the finaliser; checked only.
pub(crate) const FINALIZED: u8 = 4;
/// The result is published (set under the wait mutex).
pub(crate) const PUBLISHED: u8 = 8;
/// The submit gave the kind to the library and the finaliser has not taken
/// it back. Test builds only: a reference to the kind made in that span
/// panics.
#[cfg(all(test, feature = "mock"))]
const LENT: u8 = 16;

/// What a waiting side of an operation shares with its finaliser.
#[derive(Default)]
pub(crate) struct Wait {
    pub(crate) waker: Option<Waker>,
    pub(crate) published: bool,
    /// The `Op` was dropped before the result was published.
    pub(crate) abandoned: bool,
    /// `daos_event_fini` failed: the library still owns the event, and the
    /// buffer stays in the block for good.
    pub(crate) stuck: bool,
    /// The deadline of a `Timeout` registered in the queue's timers.
    pub(crate) timer: Option<Instant>,
}

/// What keeps the target of an operation open while the library uses it.
pub(crate) enum Keep {
    /// A file: a lease on the gate of its mount and a use of the file.
    File {
        lease: Lease<MountRef>,
        slot: SlotUse,
    },
    /// An object, KV or array handle: a lease on the gate of its container
    /// and a reference to the handle.
    Object {
        lease: Lease<ContConn>,
        obj: Arc<ObjInner>,
    },
}

/// The part of a block that does not depend on its kind.
#[repr(C)]
pub(crate) struct Header {
    /// First field: the address given to the library.
    pub(crate) ev: UnsafeCell<daos_event_t>,
    refs: AtomicUsize,
    pub(crate) state: AtomicU8,
    vtable: &'static VTable,
    pub(crate) id: u64,
    pub(crate) len: usize,
    pub(crate) started: Instant,
    pub(crate) keep: UnsafeCell<Option<Keep>>,
    pub(crate) wait: Mutex<Wait>,
    pub(crate) cv: Condvar,
    /// Counts the blocks freed for a test.
    #[cfg(all(test, feature = "mock"))]
    freed: Option<Arc<AtomicUsize>>,
}

const _: () = assert!(offset_of!(Header, ev) == 0);

impl Header {
    /// The wait state.
    pub(crate) fn wait(&self) -> MutexGuard<'_, Wait> {
        self.wait.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Set `bit`; returns the bits before.
    pub(crate) fn set(&self, bit: u8) -> u8 {
        self.state.fetch_or(bit, Ordering::SeqCst)
    }

    pub(crate) fn has(&self, bit: u8) -> bool {
        self.state.load(Ordering::SeqCst) & bit != 0
    }

    /// The kind goes to the library: called by the submit right before the
    /// native call. Marks the block in test builds only.
    pub(crate) fn lend(&self) {
        #[cfg(all(test, feature = "mock"))]
        self.set(LENT);
    }

    /// The kind is back with the crate: the finaliser, or the submit that
    /// takes the block back after a call that was never launched.
    pub(crate) fn unlend(&self) {
        #[cfg(all(test, feature = "mock"))]
        self.state.fetch_and(!LENT, Ordering::SeqCst);
    }

    /// Take the uses that keep the file open.
    ///
    /// # Safety
    ///
    /// Only by the finaliser or by the submitter before the block is
    /// shared.
    pub(crate) unsafe fn take_keep(&self) -> Option<Keep> {
        // SAFETY: as the caller promises, nobody else touches the cell.
        unsafe { (*self.keep.get()).take() }
    }
}

/// The functions of one kind.
struct VTable {
    finish: unsafe fn(NonNull<Header>) -> bool,
    fail: unsafe fn(NonNull<Header>, Error),
    free: unsafe fn(NonNull<Header>),
}

/// What a kind of operation reads from the library. A kind is not
/// required to be `Send` only because of the raw pointers it gives the
/// library (see `BlockRef`); every other field must be `Send`, since the
/// thread that drops the last reference drops the kind.
pub(crate) trait Kind: 'static {
    type Out: Send + 'static;
    type Buf: Send + 'static;
    /// The result from `ev_error` and the outputs written by C.
    fn finish(&mut self, ev_error: i32, len: usize) -> Result<Self::Out>;
}

/// The result and the buffer, at the same place for every kind with the
/// same output and buffer types.
#[repr(C)]
pub(crate) struct Out<T, B> {
    pub(crate) buf: UnsafeCell<Option<B>>,
    pub(crate) result: UnsafeCell<Option<Result<T>>>,
}

/// The leading part of every block of output `T` and buffer `B`.
#[repr(C)]
struct Prefix<T, B> {
    header: Header,
    out: Out<T, B>,
}

#[repr(C)]
pub(crate) struct Block<K: Kind> {
    header: Header,
    out: Out<K::Out, K::Buf>,
    pub(crate) kind: UnsafeCell<K>,
}

impl<K: Kind> Block<K> {
    const LAYOUT: () = {
        assert!(offset_of!(Block<K>, header) == 0);
        assert!(align_of::<Block<K>>() >= align_of::<daos_event_t>());
        assert!(offset_of!(Block<K>, out) == offset_of!(Prefix<K::Out, K::Buf>, out));
    };

    const VTABLE: VTable = VTable {
        finish: Self::finish_raw,
        fail: Self::fail_raw,
        free: Self::free_raw,
    };

    /// A new block that only the returned reference holds.
    pub(crate) fn alloc(
        kind: K,
        buf: K::Buf,
        id: u64,
        len: usize,
        #[cfg(all(test, feature = "mock"))] freed: Option<Arc<AtomicUsize>>,
    ) -> BlockRef {
        #[allow(clippy::let_unit_value)]
        let () = Self::LAYOUT;
        let b = Box::new(Block {
            header: Header {
                ev: UnsafeCell::new(daos_event_t::zeroed()),
                refs: AtomicUsize::new(1),
                state: AtomicU8::new(0),
                vtable: &Self::VTABLE,
                id,
                len,
                started: crate::gate::now(),
                keep: UnsafeCell::new(None),
                wait: Mutex::new(Wait::default()),
                cv: Condvar::new(),
                #[cfg(all(test, feature = "mock"))]
                freed,
            },
            out: Out {
                buf: UnsafeCell::new(Some(buf)),
                result: UnsafeCell::new(None),
            },
            kind: UnsafeCell::new(kind),
        });
        BlockRef(NonNull::from(Box::leak(b)).cast())
    }

    unsafe fn finish_raw(h: NonNull<Header>) -> bool {
        let b = h.cast::<Block<K>>().as_ptr();
        // SAFETY: the finaliser alone reads the event and the kind, after
        // the library is done with both.
        unsafe {
            (*b).header.unlend();
            let ev_error = (*(*b).header.ev.get()).ev_error;
            let r = (*(*b).kind.get()).finish(ev_error, (*b).header.len);
            let ok = r.is_ok();
            *(*b).out.result.get() = Some(r);
            ok
        }
    }

    unsafe fn fail_raw(h: NonNull<Header>, e: Error) {
        let b = h.cast::<Block<K>>().as_ptr();
        // SAFETY: the finaliser alone writes the result before publishing.
        unsafe { *(*b).out.result.get() = Some(Err(e)) };
    }

    unsafe fn free_raw(h: NonNull<Header>) {
        // SAFETY: the last reference; made by Box::leak in `new`.
        let mut b = unsafe { Box::from_raw(h.cast::<Block<K>>().as_ptr()) };
        #[cfg(all(test, feature = "mock"))]
        if let Some(f) = &b.header.freed {
            f.fetch_add(1, Ordering::SeqCst);
        }
        // The values of the user go last, after the block itself.
        let buf = b.out.buf.get_mut().take();
        let result = b.out.result.get_mut().take();
        drop(b);
        drop(result);
        drop(buf);
    }

    /// The kind, while only the submitter holds the block.
    ///
    /// # Safety
    ///
    /// `r` is a reference to a block of this kind that nobody else uses.
    #[allow(clippy::mut_from_ref)]
    pub(crate) unsafe fn kind(r: &BlockRef) -> &mut K {
        not_lent(r);
        let b = r.0.cast::<Block<K>>().as_ptr();
        // SAFETY: as the caller promises.
        unsafe { &mut *(*b).kind.get() }
    }

    /// The kind and the buffer, while only the submitter holds the block.
    ///
    /// # Safety
    ///
    /// As for [`Block::kind`].
    #[allow(clippy::mut_from_ref)]
    pub(crate) unsafe fn parts(r: &BlockRef) -> (&mut K, &mut Option<K::Buf>) {
        not_lent(r);
        let b = r.0.cast::<Block<K>>().as_ptr();
        // SAFETY: as the caller promises.
        unsafe { (&mut *(*b).kind.get(), &mut *(*b).out.buf.get()) }
    }
}

/// In test builds: panics when the kind of the block is with the library.
#[cfg_attr(not(all(test, feature = "mock")), allow(unused_variables))]
fn not_lent(r: &BlockRef) {
    #[cfg(all(test, feature = "mock"))]
    if r.header().has(LENT) {
        panic!("the kind is with the library");
    }
}

/// The address of a block, with the provenance of the whole block: taken
/// from a [`BlockRef`], or from an event address that the library gave
/// back (the event lies at the start of the block). Holds no count.
#[derive(Clone, Copy)]
pub(crate) struct At(NonNull<Header>);

impl At {
    /// The block whose event is `ev`.
    ///
    /// # Safety
    ///
    /// `ev` is the event of a live block, as `At::ev` gave it out.
    pub(crate) unsafe fn from_ev(ev: *mut daos_event_t) -> At {
        // SAFETY: as the caller promises, not null.
        At(unsafe { NonNull::new_unchecked(ev.cast()) })
    }

    /// The header.
    ///
    /// # Safety
    ///
    /// The block lives for `'a`.
    pub(crate) unsafe fn header<'a>(self) -> &'a Header {
        // SAFETY: as the caller promises.
        unsafe { &*self.0.as_ptr() }
    }

    /// The event, for the library.
    pub(crate) fn ev(self) -> *mut daos_event_t {
        self.0.as_ptr().cast()
    }

    /// Read the outcome and store the result; true when it is a success.
    ///
    /// # Safety
    ///
    /// Only by the finaliser of a live block, once the library is done with
    /// the event.
    pub(crate) unsafe fn finish(self) -> bool {
        // SAFETY: the vtable belongs to the kind of this block.
        unsafe { (self.header().vtable.finish)(self.0) }
    }

    /// Replace the stored result by `e`.
    ///
    /// # Safety
    ///
    /// Only by the finaliser of a live block, before the result is
    /// published.
    pub(crate) unsafe fn fail(self, e: Error) {
        // SAFETY: the vtable belongs to the kind of this block.
        unsafe { (self.header().vtable.fail)(self.0, e) }
    }
}

/// A counted reference to a block.
pub(crate) struct BlockRef(NonNull<Header>);

// SAFETY: the cells of a block are read and written only by the holder of
// the claim (the submitter before sharing, then the one finaliser, then the
// side that takes the published result under the wait mutex); the counts are
// atomic. The kind is one of these cells: its iov and list hold raw
// pointers to the iov in the block and to the bytes of the buffer, and the
// iod of an array kind points at the range in the block; only the library
// and the finaliser use them. The other fields of a kind (an object
// handle, the record of its connection, counters) are `Send`. The buffer
// stays in the block until the native I/O has ended; once the result is taken, and with it
// the buffer, nothing reads those pointers again. The buffer and the result
// are `Send` (`Kind::Buf`, `Kind::Out`), so the thread that drops the last
// reference may drop them.
unsafe impl Send for BlockRef {}
// SAFETY: as above.
unsafe impl Sync for BlockRef {}

impl BlockRef {
    pub(crate) fn header(&self) -> &Header {
        // SAFETY: the block lives while this reference does.
        unsafe { self.0.as_ref() }
    }

    pub(crate) fn at(&self) -> At {
        At(self.0)
    }

    pub(crate) fn as_ptr(&self) -> NonNull<Header> {
        self.0
    }

    /// The result and the buffer, for an `Op` of output `T` and buffer `B`.
    ///
    /// # Safety
    ///
    /// The block was made for a kind with these types, and the caller
    /// follows the rules of the cells (published, under the wait mutex).
    pub(crate) unsafe fn out<T, B>(&self) -> &Out<T, B> {
        // SAFETY: as the caller promises; the prefix has the layout of
        // every block with these types.
        unsafe { &(*self.0.cast::<Prefix<T, B>>().as_ptr()).out }
    }

    /// Give up this reference while another one is known to stay, so that
    /// it cannot be the last; the caller holds the wait mutex.
    pub(crate) fn release_not_last(self) {
        let prev = self.header().refs.fetch_sub(1, Ordering::SeqCst);
        debug_assert!(prev > 1, "an abandoned operation held the last reference");
        std::mem::forget(self);
    }
}

impl Clone for BlockRef {
    fn clone(&self) -> BlockRef {
        self.header().refs.fetch_add(1, Ordering::SeqCst);
        BlockRef(self.0)
    }
}

impl Drop for BlockRef {
    fn drop(&mut self) {
        if self.header().refs.fetch_sub(1, Ordering::SeqCst) == 1 {
            let free = self.header().vtable.free;
            // SAFETY: this was the last reference.
            unsafe { free(self.0) };
        }
    }
}
