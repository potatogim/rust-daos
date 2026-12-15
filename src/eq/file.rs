// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Submits of file reads and writes (`Eq::read_at`, `Eq::write_at`): the
//! two kinds and what a file gives the submit path.

use std::sync::Arc;

use super::block::{Keep, Kind};
use super::buf::{IoBuf, IoBufMut};
use super::op::Submit;
use super::queue::EqInner;
use super::submit::{submit, Launch, Sent, Target};
use crate::error::{Error, Result};
use crate::fork::Stamp;
use crate::gate::Lease;
use crate::stats::Gauges;
use crate::sys::api::Raw;
use crate::sys::{d_iov_t, d_sg_list_t, daos_event_t, dfs_obj_t};
use crate::File;

/// A file read: what C writes, and how its result reads.
pub(crate) struct FileRead<B> {
    iov: d_iov_t,
    sgl: d_sg_list_t,
    off: u64,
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
    off: u64,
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

/// A pass of the mount of a file, with the object pointer of the file.
pub(crate) struct FilePass<'a> {
    op: crate::dfs::Op<'a>,
    obj: *mut dfs_obj_t,
}

impl Target for File {
    type Pass<'a> = FilePass<'a>;
    const OTHER_BACKEND: &'static str = "the file belongs to another backend than the queue";
    fn stamp(&self) -> Stamp {
        self.mount().stamp
    }
    fn backend(&self) -> *const () {
        Arc::as_ptr(&self.mount().backend) as *const ()
    }
    fn enter(&self) -> Result<FilePass<'_>> {
        Ok(FilePass {
            op: self.mount().enter()?,
            obj: self.obj_raw(),
        })
    }
    fn keep(&self, pass: &FilePass<'_>) -> Result<Keep> {
        match (Lease::new(self.mount(), pass.op.pass()), self.begin_use()) {
            (Some(lease), Some(slot)) => Ok(Keep::File { lease, slot }),
            (lease, slot) => {
                let e = if lease.is_none() {
                    Error::InvalidArgument("a submit inside another call of the same mount")
                } else {
                    Error::Closed
                };
                drop((lease, slot));
                Err(e)
            }
        }
    }
}

fn empty_iov() -> d_iov_t {
    d_iov_t {
        iov_buf: std::ptr::null_mut(),
        iov_buf_len: 0,
        iov_len: 0,
    }
}

fn empty_sgl() -> d_sg_list_t {
    d_sg_list_t {
        sg_nr: 0,
        sg_nr_out: 0,
        sg_iovs: std::ptr::null_mut(),
    }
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

impl<B: IoBufMut> Launch for FileRead<B> {
    type Target = File;
    const OP: &'static str = "dfs_read";
    fn measure(buf: &B) -> Option<usize> {
        Some(IoBuf::len(buf))
    }
    fn zero(_: &File) -> Option<usize> {
        Some(0)
    }
    fn wants_pointer(len: usize) -> bool {
        len > 0
    }
    fn pointer(buf: &mut B) -> *mut u8 {
        buf.stable_mut_ptr()
    }
    fn bind(&mut self, ptr: *mut u8, len: usize) {
        self.sgl = sgl_of(&mut self.iov, ptr, len);
    }
    fn sent<'a>(file: &'a File, q: &'a EqInner) -> Sent<'a> {
        Sent::new(
            Some(&q.gauges().file_read),
            Self::OP,
            Some(file.path()),
            None,
        )
    }
    unsafe fn call(
        &mut self,
        backend: &dyn Raw,
        pass: &FilePass<'_>,
        ev: *mut daos_event_t,
    ) -> i32 {
        // The list points at the iov through this borrow, which the
        // library keeps until the operation completed.
        self.sgl.sg_iovs = &mut self.iov;
        // SAFETY: as the caller promises; sgl, iov and read_size live in the
        // block, which does not move.
        unsafe {
            backend.dfs_read(
                pass.op.dfs(),
                pass.obj,
                &mut self.sgl,
                self.off,
                &mut self.read_size,
                ev.cast(),
            )
        }
    }
}

impl<B: IoBuf> Launch for FileWrite<B> {
    type Target = File;
    const OP: &'static str = "dfs_write";
    fn measure(buf: &B) -> Option<usize> {
        Some(IoBuf::len(buf))
    }
    fn zero(_: &File) -> Option<()> {
        Some(())
    }
    fn wants_pointer(len: usize) -> bool {
        len > 0
    }
    fn pointer(buf: &mut B) -> *mut u8 {
        buf.stable_ptr() as *mut u8
    }
    fn bind(&mut self, ptr: *mut u8, len: usize) {
        self.sgl = sgl_of(&mut self.iov, ptr, len);
    }
    fn sent<'a>(file: &'a File, q: &'a EqInner) -> Sent<'a> {
        Sent::new(
            Some(&q.gauges().file_write),
            Self::OP,
            Some(file.path()),
            None,
        )
    }
    unsafe fn call(
        &mut self,
        backend: &dyn Raw,
        pass: &FilePass<'_>,
        ev: *mut daos_event_t,
    ) -> i32 {
        // As for a read.
        self.sgl.sg_iovs = &mut self.iov;
        // SAFETY: as the caller promises; dfs_write only reads the bytes.
        unsafe { backend.dfs_write(pass.op.dfs(), pass.obj, &mut self.sgl, self.off, ev.cast()) }
    }
}

pub(crate) fn read_at<B: IoBufMut>(
    stamp: Stamp,
    q: &Arc<EqInner>,
    file: &File,
    buf: B,
    offset: u64,
) -> Submit<usize, B> {
    submit(
        stamp,
        q,
        file,
        buf,
        |_| Ok(()),
        || FileRead {
            iov: empty_iov(),
            sgl: empty_sgl(),
            off: offset,
            read_size: 0,
            gauges: Arc::clone(file.mount().gauges()),
            path: file.path().to_string(),
            _buf: std::marker::PhantomData,
        },
    )
}

pub(crate) fn write_at<B: IoBuf>(
    stamp: Stamp,
    q: &Arc<EqInner>,
    file: &File,
    buf: B,
    offset: u64,
) -> Submit<(), B> {
    submit(
        stamp,
        q,
        file,
        buf,
        |_| Ok(()),
        || FileWrite {
            iov: empty_iov(),
            sgl: empty_sgl(),
            off: offset,
            gauges: Arc::clone(file.mount().gauges()),
            path: file.path().to_string(),
            _buf: std::marker::PhantomData,
        },
    )
}
