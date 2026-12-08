// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! [`IoBuf`] and [`IoBufMut`]: buffers an operation owns while the library
//! uses their bytes.

use std::sync::Arc;

/// A buffer that an operation can own while the library uses its bytes.
///
/// A submit method calls `len()` once. If the length is above zero and the
/// request passes the checks that need no buffer (process, backend, a first
/// look at the queue), it moves the value into the operation and calls one
/// pointer method once on the value where it now is; a submit that is
/// refused before that, or has length zero, calls no pointer method. The
/// value is not moved again until the library has finished with the bytes;
/// then the operation gives it back (in [`Done`](super::Done) or
/// [`Rejected`](super::Rejected)) or drops it. `len()` and the pointer method
/// are called on the submitting thread while the crate holds none of its
/// locks; they are not called at all in a fork child.
///
/// # Safety
///
/// From that call of `len()` until the crate gives the value back or drops
/// it:
/// - the length stays the one `len()` returned;
/// - the pointer `stable_ptr()` returned addresses that many initialised
///   bytes, at an address that does not change when the value itself is
///   moved;
/// - nothing writes those bytes. The library only reads them (a write
///   request), and other readers are allowed.
///
/// Nothing is required before that call or after the value came back.
pub unsafe trait IoBuf: Send + 'static {
    /// The address of the bytes.
    fn stable_ptr(&self) -> *const u8;
    /// The number of bytes.
    fn len(&self) -> usize;
    /// `len() == 0`; the crate does not call it.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A buffer that the library can fill.
///
/// ```compile_fail
/// fn dest<B: daos::eq::IoBufMut>() {}
/// dest::<std::sync::Arc<[u8]>>();
/// ```
///
/// # Safety
///
/// As [`IoBuf`] for length and address, with the pointer `stable_mut_ptr()`
/// returned, which must allow writes to all `len()` bytes. For the same
/// period nothing but the library reads or writes those bytes: a read
/// request makes the library their only writer, and the crate reads them
/// only after the library has finished.
pub unsafe trait IoBufMut: IoBuf {
    /// The address of the bytes, for writing.
    fn stable_mut_ptr(&mut self) -> *mut u8;
}

// SAFETY: the heap bytes of a Vec do not move with the value, and nobody can
// change the length while the operation owns it.
unsafe impl IoBuf for Vec<u8> {
    fn stable_ptr(&self) -> *const u8 {
        self.as_ptr()
    }
    fn len(&self) -> usize {
        Vec::len(self)
    }
}

// SAFETY: as for `IoBuf`; the operation owns the only reference.
unsafe impl IoBufMut for Vec<u8> {
    fn stable_mut_ptr(&mut self) -> *mut u8 {
        self.as_mut_ptr()
    }
}

// SAFETY: a boxed slice keeps its bytes and its length.
unsafe impl IoBuf for Box<[u8]> {
    fn stable_ptr(&self) -> *const u8 {
        self.as_ptr()
    }
    fn len(&self) -> usize {
        <[u8]>::len(self)
    }
}

// SAFETY: as for `IoBuf`; the operation owns the only reference.
unsafe impl IoBufMut for Box<[u8]> {
    fn stable_mut_ptr(&mut self) -> *mut u8 {
        self.as_mut_ptr()
    }
}

// SAFETY: the bytes of an `Arc<[u8]>` are immutable and do not move; other
// clones only read them.
unsafe impl IoBuf for Arc<[u8]> {
    fn stable_ptr(&self) -> *const u8 {
        self.as_ptr()
    }
    fn len(&self) -> usize {
        <[u8]>::len(self)
    }
}

// SAFETY: static bytes never move or change.
unsafe impl IoBuf for &'static [u8] {
    fn stable_ptr(&self) -> *const u8 {
        self.as_ptr()
    }
    fn len(&self) -> usize {
        <[u8]>::len(self)
    }
}
