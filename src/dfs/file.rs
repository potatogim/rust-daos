// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Open files and positional I/O.

use std::ffi::CStr;
use std::fmt;
use std::sync::Arc;

use super::remove::entry_exists;
use super::{parent_ptr, space, MountRef, ObjPtr, Slot, SlotUse};
use crate::dfs::metadata::Metadata;
use crate::error::{Error, Result};
use crate::path;
use crate::sys::{self, d_iov_t, d_sg_list_t, dfs_obj_t};

/// Options for [`Dfs::open_with`](crate::Dfs::open_with).
///
/// ```
/// let mut o = daos::OpenOptions::new();
/// o.read(true).write(true).create(true).mode(0o600).chunk_size(1 << 20);
/// ```
#[derive(Debug, Clone)]
pub struct OpenOptions {
    read: bool,
    write: bool,
    create: bool,
    create_new: bool,
    truncate: bool,
    create_parents: bool,
    mode: u32,
    object_class: u32,
    chunk_size: u64,
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl OpenOptions {
    /// All flags off, mode 0644, inherited object class and chunk size.
    pub fn new() -> Self {
        OpenOptions {
            read: false,
            write: false,
            create: false,
            create_new: false,
            truncate: false,
            create_parents: false,
            mode: 0o644,
            object_class: sys::OC_UNKNOWN,
            chunk_size: 0,
        }
    }
    /// Open for reading.
    pub fn read(&mut self, yes: bool) -> &mut Self {
        self.read = yes;
        self
    }
    /// Open for writing.
    pub fn write(&mut self, yes: bool) -> &mut Self {
        self.write = yes;
        self
    }
    /// Create the file if it does not exist (`O_CREAT`). Needs `write`.
    ///
    /// The crate opens the file without `O_CREAT` first and creates it only
    /// when there is none, one more request for a new file. On DAOS 2.6 and
    /// 2.8 the request that creates an entry does not see a name that a
    /// replacing [`rename`](crate::Dfs::rename) left and would put a new
    /// empty file in its place. When another client replaces the file
    /// between the two requests, this can still happen.
    pub fn create(&mut self, yes: bool) -> &mut Self {
        self.create = yes;
        self
    }
    /// Create the file, failing if it exists (`O_CREAT | O_EXCL`). Needs
    /// `write`. The crate looks for the name first, for the reason given at
    /// [`create`](OpenOptions::create) and with the same limit; of several
    /// clients that create one new name at the same time, one succeeds.
    ///
    /// In a pool without free space for metadata an existing file is `ENOSPC`
    /// as well, for programs that remove the file after `EEXIST`. The look for
    /// space has the limits given at [`truncate`](OpenOptions::truncate), so
    /// `EEXIST` does not say that a new file can be created and written: do
    /// that under another name before you remove the old one.
    pub fn create_new(&mut self, yes: bool) -> &mut Self {
        self.create_new = yes;
        self
    }
    /// Truncate to zero length (`O_TRUNC`). Needs `write`. On DAOS 2.6.4 a
    /// file of an erasure-code class can report a larger size again when an
    /// engine is lost, see [`File::set_len`].
    ///
    /// Before it empties a file the crate asks the servers whether there is
    /// free space for metadata, and the open fails with `ENOSPC` when there is
    /// none. This cannot find every lack of space:
    ///
    /// - The request goes to the targets that hold the entry of the file, not
    ///   to those of its data. When the file has data in its first chunk and
    ///   the target of that has no space for metadata, the open itself fails
    ///   with `ENOSPC` and can have removed everything behind the chunk, see
    ///   [`File::set_len`].
    /// - When the directory has copies on several targets, the answer can be
    ///   that of one of them.
    /// - The servers do not look at all when libdaos has to send the request
    ///   as a transaction. It can do that while an engine is lost, drained or
    ///   taken back into the pool.
    /// - The space for data is not looked at. A write that follows can fail
    ///   when the old content is gone, see [`Dfs::write`](crate::Dfs::write).
    pub fn truncate(&mut self, yes: bool) -> &mut Self {
        self.truncate = yes;
        self
    }
    /// Create missing parent directories first (with `create` or `create_new`).
    pub fn create_parents(&mut self, yes: bool) -> &mut Self {
        self.create_parents = yes;
        self
    }
    /// Permission bits of a new file (default 0o644). The crate adds `S_IFREG`.
    pub fn mode(&mut self, permission_bits: u32) -> &mut Self {
        self.mode = permission_bits & 0o7777;
        self
    }
    /// Object class id of a new file; 0 inherits from the directory or the
    /// container (default). It applies only when the open creates the file;
    /// an existing file is opened and keeps its class, also when the pool
    /// cannot use the class given here.
    pub fn object_class(&mut self, id: u32) -> &mut Self {
        self.object_class = id;
        self
    }
    /// Chunk size of a new file in bytes; 0 inherits (default). It applies
    /// only when the open creates the file.
    pub fn chunk_size(&mut self, bytes: u64) -> &mut Self {
        self.chunk_size = bytes;
        self
    }

    fn flags(&self) -> Result<i32> {
        let mut f = match (self.read, self.write) {
            (true, false) => libc::O_RDONLY,
            (false, true) => libc::O_WRONLY,
            (true, true) => libc::O_RDWR,
            (false, false) => return Err(Error::InvalidArgument("open needs read, write or both")),
        };
        if (self.create || self.create_new || self.truncate) && !self.write {
            return Err(Error::InvalidArgument(
                "create, create_new and truncate need write",
            ));
        }
        if self.create_new {
            f |= libc::O_CREAT | libc::O_EXCL;
        } else if self.create {
            f |= libc::O_CREAT;
        }
        if self.truncate {
            f |= libc::O_TRUNC;
        }
        Ok(f)
    }
}

/// An open DFS file.
///
/// `Send + Sync`: positional I/O takes `&self`, so threads can share one
/// handle. Overlapping writes to the same range from several threads have no
/// defined order. Dropping the handle releases it (`dfs_release`) and ignores
/// errors; [`File::close`] reports them. A failed `dfs_release` leaves the
/// object allocated in libdfs; a later close of the container may then fail
/// with the `daos_cont_close` error and leave the container handle open.
pub struct File {
    pub(super) mount: Arc<MountRef>,
    pub(super) obj: ObjPtr,
    slot: u64,
    /// The entry of `slot`, which counts the uses of the file.
    #[cfg_attr(
        not(any(feature = "eq", all(test, feature = "mock"))),
        allow(dead_code)
    )]
    entry: Arc<Slot>,
    pub(super) path: String,
    released: bool,
}

impl fmt::Debug for File {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("File").field("path", &self.path).finish()
    }
}

impl File {
    pub(crate) fn open(mount: &Arc<MountRef>, path: &str, options: &OpenOptions) -> Result<File> {
        let p = path::normalize(path)?;
        let flags = options.flags()?;
        if p == "/" {
            return Err(Error::dfs("dfs_open", libc::EISDIR, p));
        }
        path::reject_dir_syntax(path, &p)?;
        let op = mount.enter()?;
        let creating = options.create || options.create_new;
        let mode = sys::S_IFREG | options.mode;
        let open_as = |parent, name: &CStr, flags| {
            let mut obj: *mut dfs_obj_t = std::ptr::null_mut();
            // SAFETY: parent NULL (root) or a live handle under the gate;
            // NUL-terminated name; value NULL (not a symlink); out-pointer
            // to a local.
            let rc = unsafe {
                op.backend().dfs_open(
                    op.dfs(),
                    parent,
                    name.as_ptr(),
                    mode,
                    flags,
                    options.object_class,
                    options.chunk_size,
                    std::ptr::null(),
                    &mut obj,
                )
            };
            if rc != 0 {
                return Err(Error::dfs("dfs_open", rc, p.as_str()));
            }
            Ok(ObjPtr(obj))
        };
        let open_in = |parent, name: &CStr| {
            // With `O_CREAT` libdfs puts a new file in place of an entry
            // it does not see, see `entry_exists`. So the flag is
            // used only once the name was found to be free. A read-only
            // mount is left to libdfs, which refuses the flag.
            if creating && !mount.read_only {
                if options.create_new || options.truncate {
                    if !entry_exists(mount, &op, parent, name, &p)? {
                        return open_as(parent, name, flags);
                    }
                    // The content is at risk: this call empties the file,
                    // or the caller removes it because of `EEXIST`. Not
                    // without space to go on.
                    space::for_entry(mount, &op, parent, name, "dfs_open", &p)?;
                    if options.create_new {
                        return Err(Error::dfs("dfs_open", libc::EEXIST, p.as_str()));
                    }
                }
                match open_as(parent, name, flags & !libc::O_CREAT) {
                    Err(e) if e.raw_os_error() == Some(libc::ENOENT) => {}
                    r => return r,
                }
            } else if options.truncate && !mount.read_only {
                if let Err(e) = space::for_entry(mount, &op, parent, name, "dfs_open", &p) {
                    // Not opened in either case: another client may have
                    // created the file since.
                    return Err(if entry_exists(mount, &op, parent, name, &p)? {
                        e
                    } else {
                        Error::dfs("dfs_open", libc::ENOENT, p.as_str())
                    });
                }
            }
            open_as(parent, name, flags)
        };
        let is_missing = |e: &Error| e.raw_os_error() == Some(libc::ENOENT);
        let obj = if options.write {
            let (dir, name) = match mount.parent_now(&op, &p) {
                // Parents are created only when the lookup shows that one is
                // missing, so the common case costs no extra calls.
                Err(e) if options.create_parents && creating && is_missing(&e) => {
                    let (parent, _) = path::split_parent(&p).expect("non-root path");
                    crate::Dfs {
                        mount: mount.clone(),
                    }
                    .mkdir_all(&op, parent)?;
                    mount.parent_now(&op, &p)?
                }
                r => r?,
            };
            let parent = parent_ptr(dir.as_ref());
            match open_in(parent, &name) {
                // libdfs found the name taken and then free: another client
                // has removed the file in between.
                Err(e) if creating && is_missing(&e) => open_in(parent, &name)?,
                r => r?,
            }
        } else {
            mount.with_parent(&op, &p, open_in)?
        };
        let (slot, entry) = mount.track(obj);
        drop(op);
        Ok(File {
            mount: mount.clone(),
            obj,
            slot,
            entry,
            path: p,
            released: false,
        })
    }

    /// Begin a use of this file by an operation that can outlive the call
    /// that starts it. `None` once the file was closed or dropped.
    #[cfg_attr(
        not(any(feature = "eq", all(test, feature = "mock"))),
        allow(dead_code)
    )]
    pub(crate) fn begin_use(&self) -> Option<SlotUse> {
        self.entry
            .begin_use(Arc::downgrade(&self.mount), self.slot, self.mount.stamp)
    }

    /// The mount handle of this file.
    #[cfg(feature = "eq")]
    pub(crate) fn mount(&self) -> &Arc<MountRef> {
        &self.mount
    }

    /// The object pointer of this file.
    #[cfg(feature = "eq")]
    pub(crate) fn obj_raw(&self) -> *mut dfs_obj_t {
        self.obj.0
    }

    /// The object pointer, as the in-memory backend logs it.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn obj_cookie(&self) -> u64 {
        self.obj.0 as u64
    }

    /// The slot number of this file in its mount's table.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn slot_number(&self) -> u64 {
        self.slot
    }

    /// The slot of this file.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn entry(&self) -> Arc<Slot> {
        Arc::clone(&self.entry)
    }

    /// Normalised path this file was opened with.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Read up to `buf.len()` bytes at `offset` straight into `buf` (no
    /// intermediate copy). Returns the byte count; fewer than `buf.len()` only
    /// at end of file. A zero-length buffer returns `Ok(0)` without a call.
    ///
    /// The servers read each chunk on its own. When another client removes,
    /// replaces or truncates the file during the call, the chunks that are gone
    /// already can read as zeros, with the full length and without an error.
    /// The name can still be there right after that, because libdfs removes the
    /// data first. A changed [`File::size`] shows that it happened, an unchanged
    /// one does not prove that the data is complete. Keep the clients from doing
    /// both at a time, or store a checksum with the data.
    pub fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        self.mount.stamp.check()?;
        if buf.is_empty() {
            return Ok(0);
        }
        let op = self.mount.enter()?;
        let mut iov = d_iov_t {
            iov_buf: buf.as_mut_ptr().cast(),
            iov_buf_len: buf.len(),
            iov_len: buf.len(),
        };
        let mut sgl = d_sg_list_t {
            sg_nr: 1,
            sg_nr_out: 0,
            sg_iovs: &mut iov,
        };
        let mut got: u64 = 0;
        // SAFETY: live dfs_t and dfs_obj_t under the gate; one iov that
        // describes exactly `buf`, which stays borrowed mutably for the call;
        // ev NULL (blocking).
        let rc = unsafe {
            op.backend().dfs_read(
                op.dfs(),
                self.obj.0,
                &mut sgl,
                offset,
                &mut got,
                std::ptr::null_mut(),
            )
        };
        let read = (got as usize).min(buf.len());
        let gauge = &self.mount.gauges.file_read;
        gauge.count(buf.len(), (rc == 0).then_some(read));
        if rc != 0 {
            return Err(Error::dfs("dfs_read", rc, self.path.as_str()));
        }
        Ok(read)
    }

    /// As [`File::read_at`], but a short read is [`Error::ShortRead`].
    pub fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        let n = self.read_at(buf, offset)?;
        if n != buf.len() {
            return Err(Error::ShortRead {
                path: self.path.clone(),
                offset,
                wanted: buf.len(),
                got: n,
            });
        }
        Ok(())
    }

    /// Write all of `buf` at `offset`. `Ok` means that all bytes were written.
    /// After an error a part of them can have been stored; the call cannot
    /// tell how many.
    pub fn write_all_at(&self, buf: &[u8], offset: u64) -> Result<()> {
        self.mount.stamp.check()?;
        if buf.is_empty() {
            return Ok(());
        }
        let op = self.mount.enter()?;
        let mut iov = d_iov_t {
            iov_buf: buf.as_ptr() as *mut _,
            iov_buf_len: buf.len(),
            iov_len: buf.len(),
        };
        let mut sgl = d_sg_list_t {
            sg_nr: 1,
            sg_nr_out: 0,
            sg_iovs: &mut iov,
        };
        // SAFETY: as in read_at; dfs_write only reads through iov_buf.
        let rc = unsafe {
            op.backend()
                .dfs_write(op.dfs(), self.obj.0, &mut sgl, offset, std::ptr::null_mut())
        };
        let gauge = &self.mount.gauges.file_write;
        gauge.count(buf.len(), (rc == 0).then_some(buf.len()));
        if rc != 0 {
            return Err(Error::dfs("dfs_write", rc, self.path.as_str()));
        }
        Ok(())
    }

    /// File size (`dfs_get_size`).
    pub fn size(&self) -> Result<u64> {
        self.mount.stamp.check()?;
        let op = self.mount.enter()?;
        let mut size: u64 = 0;
        // SAFETY: live handles under the gate; out-pointer to a local.
        let rc = unsafe { op.backend().dfs_get_size(op.dfs(), self.obj.0, &mut size) };
        if rc != 0 {
            return Err(Error::dfs("dfs_get_size", rc, self.path.as_str()));
        }
        Ok(size)
    }

    /// Metadata of the open file (`dfs_ostat`).
    pub fn metadata(&self) -> Result<Metadata> {
        self.mount.stamp.check()?;
        let op = self.mount.enter()?;
        let mut st = sys::zeroed_stat();
        // SAFETY: live handles under the gate; out-pointer to a local.
        let rc = unsafe { op.backend().dfs_ostat(op.dfs(), self.obj.0, &mut st) };
        if rc != 0 {
            return Err(Error::dfs("dfs_ostat", rc, self.path.as_str()));
        }
        Ok(Metadata::from_stat(&st))
    }

    /// Set the size of the file to `size` bytes (`dfs_punch` to the end of
    /// the file). A smaller size drops the bytes behind it; a larger one
    /// extends the file, and the new part reads as zeros.
    ///
    /// A `size` that is one byte past the start of a chunk (`1`, and
    /// `k * chunk_size + 1` for the chunk size of this file, see
    /// [`File::layout`]) is refused with [`Error::Unsupported`]. libdaos
    /// before 2.8.1 does not truncate to such a size correctly: it keeps
    /// the rest of that chunk and writes a zero over the byte that was to
    /// stay. The crate cannot tell whether the loaded library has the
    /// correction, so it refuses these sizes on every library; size 0 and
    /// every other size are offered. With chunks of 1 MiB, the default, the
    /// refused sizes are 1, 1048577, 2097153 and so on.
    ///
    /// # Erasure-code files on DAOS 2.6.4
    ///
    /// On DAOS 2.6.4 a file of an erasure-code class that was shortened can
    /// report a size up to the old one again, without an error, while fewer
    /// fault domains are left than one redundancy group has shards. Do not
    /// rely on what is read behind the intended end. This can also happen to
    /// a file that was shortened while every engine was there, once an engine
    /// is lost, so a check of the size after the call does not help.
    /// It concerns every call that shortens a file: this one,
    /// [`File::punch`] up to the end, and opening an existing file with
    /// [`OpenOptions::truncate`], as [`Dfs::create`](crate::Dfs::create),
    /// [`Dfs::writer`](crate::Dfs::writer),
    /// [`Dfs::write`](crate::Dfs::write) and
    /// [`Dfs::write_with`](crate::Dfs::write_with) do. DAOS 2.8.1 did not show
    /// it.
    ///
    /// To replace such a file, write and close a new one under a staging name
    /// and move it over the old one with [`Dfs::rename`](crate::Dfs::rename),
    /// which needs a mount with DTX and has rules of its own. Where the old
    /// file may be gone before the new one exists, remove it and create it
    /// again with [`OpenOptions::create_new`]. The creation can fail while an
    /// engine is lost, for example for the explicit class `EC_2P1GX` with two
    /// usable targets left.
    ///
    /// # Errors
    ///
    /// The chunks of a file are shortened and removed by separate requests.
    /// After an error some of the bytes behind `size` can be gone and others
    /// not. In a pool without free space for metadata, removing a chunk works
    /// and shortening one fails with `ENOSPC`. A `size` of 0 shortens the first
    /// chunk and removes the others, so only the first one is left then; a
    /// sparse file without a first chunk is emptied. This call does not look
    /// for space first, as an open with [`OpenOptions::truncate`] does.
    ///
    /// `EPERM` from libdfs for a file opened read-only or a
    /// read-only mount; [`Error::Unsupported`] with a libdfs older than
    /// DAOS 2.6.4; [`Error::MissingSymbol`] when the library lacks
    /// `dfs_punch` or `dfs_obj_get_info`.
    pub fn set_len(&self, size: u64) -> Result<()> {
        self.punch_range(size, sys::DFS_MAX_FSIZE)
    }

    /// Punch `len` bytes at `offset` (`dfs_punch`).
    ///
    /// - A range inside the file becomes a hole that reads as zeros; the
    ///   size stays.
    /// - A range that reaches or passes the end of the file truncates the
    ///   file to `offset`.
    /// - A range that starts at or after the end does nothing.
    /// - An empty range (`len == 0`) does nothing and is not sent to libdfs:
    ///   libdaos does not return from a punch of zero bytes inside a file
    ///   (DAOS 2.8.1). The call returns `Ok` after its own checks,
    ///   also for a file opened read-only.
    ///
    /// `len == u64::MAX` is [`Error::InvalidArgument`]: libdfs reads that
    /// length as "set the size", which is [`File::set_len`].
    ///
    /// For a range that is not empty, an `offset` one byte past the start
    /// of a chunk is refused with [`Error::Unsupported`], whatever the
    /// length: whether the range reaches the end of the file, and so
    /// truncates, is worked out inside libdfs from a size the caller cannot
    /// pin, and such a truncation is wrong on libdaos before 2.8.1 (see
    /// [`File::set_len`]).
    ///
    /// Other errors as for [`File::set_len`]; after one, a part of the range
    /// can be gone.
    pub fn punch(&self, offset: u64, len: u64) -> Result<()> {
        if len == sys::DFS_MAX_FSIZE {
            return Err(Error::InvalidArgument(
                "a length of u64::MAX means \"set the size\": use set_len",
            ));
        }
        self.punch_range(offset, len)
    }

    /// `dfs_punch(offset, len)` after the checks both public calls share.
    fn punch_range(&self, offset: u64, len: u64) -> Result<()> {
        self.mount.stamp.check()?;
        let backend = self.mount.backend.as_ref();
        if !backend.line().offers_ranges() {
            return Err(Error::Unsupported {
                what:
                    "resizing and punching files with this libdfs (DAOS 2.6.4 or newer is needed)",
            });
        }
        let op = self.mount.enter()?;
        for name in ["dfs_obj_get_info", "dfs_punch"] {
            if let Some(e) = backend.lacks(name) {
                return Err(e);
            }
        }
        // Nothing to punch. libdfs would hand an empty range inside the
        // file to libdaos, which does not return from that request.
        if len == 0 {
            return Ok(());
        }
        // A read of the open handle, no request to the servers.
        let chunk = super::layout::obj_layout(&op, self.obj, false, &self.path)?.chunk_size;
        if chunk == 0 {
            return Err(Error::dfs(
                "dfs_obj_get_info",
                libc::EIO,
                self.path.as_str(),
            ));
        }
        if one_past_chunk_start(offset, chunk) {
            return Err(Error::Unsupported {
                what: "a size one byte past the start of a chunk \
                       (libdaos before 2.8.1 does not truncate to it correctly)",
            });
        }
        // SAFETY: live dfs_t and dfs_obj_t under the gate.
        let rc =
            unsafe { sys::api::opt::dfs_punch(op.backend(), op.dfs(), self.obj.0, offset, len) }?;
        if rc != 0 {
            return Err(Error::dfs("dfs_punch", rc, self.path.as_str()));
        }
        Ok(())
    }

    /// Release the handle (`dfs_release`) and report an error. After
    /// [`Dfs::close`](crate::Dfs::close) this does nothing and returns `Ok`.
    /// A failed release is reported once; the handle is gone either way, and
    /// the object stays allocated in libdfs, so a later close of the
    /// container may fail with the `daos_cont_close` error and leave the
    /// container handle open.
    ///
    /// While an operation that outlives its call still uses the file, the
    /// close returns `Ok` and the release is deferred: it runs on the helper
    /// thread when the last such operation ended, and a failure of it is
    /// counted in [`Stats::deferred_release_errors`](crate::Stats::deferred_release_errors) only.
    /// Dropping the file does the same.
    pub fn close(mut self) -> Result<()> {
        self.mount.stamp.check_cold()?;
        self.released = true;
        self.mount.release_slot(self.slot)
    }
}

/// True when a resize to `size` would keep, as its last byte, the first
/// byte of a chunk.
fn one_past_chunk_start(size: u64, chunk_size: u64) -> bool {
    size != 0 && (size - 1) % chunk_size == 0
}

#[cfg(all(test, feature = "mock"))]
mod tests {
    use super::*;
    use crate::dfs::{ConnectOptions, Dfs};
    use crate::mock::MemDfs;

    #[test]
    fn range_argument_and_line_errors() {
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        dfs.write("/f", b"ABCDEFGH").unwrap();
        let rw = dfs
            .open_with("/f", OpenOptions::new().read(true).write(true))
            .unwrap();
        // The reserved length is refused before anything else.
        for offset in [0, 1, 4, u64::MAX] {
            assert!(matches!(
                rw.punch(offset, u64::MAX),
                Err(Error::InvalidArgument(_))
            ));
        }
        assert_eq!(mem.calls("dfs_punch") + mem.calls("dfs_obj_get_info"), 0);
        // The chunk size is read from the handle, once per call that has a
        // range.
        rw.punch(2, 2).unwrap();
        assert_eq!(mem.calls("dfs_obj_get_info"), 1);
        assert_eq!(mem.calls("dfs_punch"), 1);
        // An empty range is not sent: libdaos would not return from it.
        // Also not where a range with bytes in it would be refused.
        for offset in [0, 1, 3, 5, 8, 100] {
            rw.punch(offset, 0).unwrap();
        }
        assert_eq!(mem.calls("dfs_obj_get_info"), 1);
        assert_eq!(mem.calls("dfs_punch"), 1);

        // A file opened read-only, and a read-only mount.
        let errno = |r: Result<()>| match r {
            Err(Error::Dfs {
                op: "dfs_punch",
                errno,
                ..
            }) => errno,
            other => panic!("{other:?}"),
        };
        let ro_file = dfs.open("/f").unwrap();
        assert_eq!(errno(ro_file.set_len(4)), libc::EPERM);
        assert_eq!(errno(ro_file.punch(2, 2)), libc::EPERM);
        // Without a call there is no answer of libdfs for an empty range.
        ro_file.punch(2, 0).unwrap();
        let ro_mount = ConnectOptions::new("mock", "mock").read_only(true);
        let ro_mount = Dfs::connect_mock_with(mem.clone(), &ro_mount).unwrap();
        let on_ro = ro_mount.open("/f").unwrap();
        assert_eq!(errno(on_ro.set_len(0)), libc::EPERM);
        assert_eq!(dfs.read("/f").unwrap(), b"AB\0\0EFGH");
        // A failure of the call itself.
        mem.fail_next("dfs_punch", libc::EIO);
        assert_eq!(errno(rw.set_len(4)), libc::EIO);

        // A function that is absent, before the size is looked at.
        for name in ["dfs_punch", "dfs_obj_get_info"] {
            mem.set_absent(name, true);
            for r in [rw.set_len(1), rw.set_len(4), rw.punch(2, 0)] {
                match r {
                    Err(Error::MissingSymbol { name: got, .. }) => assert_eq!(got, name),
                    other => panic!("{other:?}"),
                }
            }
            mem.set_absent(name, false);
        }
        // A library of neither line: refused before any call, also where
        // the size itself would be refused.
        let calls = mem.calls("dfs_punch") + mem.calls("dfs_obj_get_info");
        mem.set_line(sys::Line::Other);
        for r in [rw.set_len(4), rw.set_len(1), rw.punch(2, 2), rw.punch(2, 0)] {
            assert!(matches!(r, Err(Error::Unsupported { .. })), "{r:?}");
        }
        assert!(matches!(
            rw.punch(0, u64::MAX),
            Err(Error::InvalidArgument(_))
        ));
        assert_eq!(
            mem.calls("dfs_punch") + mem.calls("dfs_obj_get_info"),
            calls
        );
        // Both tested lines offer it.
        for line in [sys::Line::V26, sys::Line::V28] {
            mem.set_line(line);
            rw.set_len(8).unwrap();
            assert!(matches!(rw.set_len(1), Err(Error::Unsupported { .. })));
        }
        assert_eq!(rw.size().unwrap(), 8);
        // The rule itself.
        for (size, chunk, refused) in [
            (0, 4, false),
            (1, 4, true),
            (2, 4, false),
            (4, 4, false),
            (5, 4, true),
            (9, 4, true),
            (0, 1, false),
            (1, 1, true),
            (3, 1, true),
            (1, 1 << 20, true),
            ((1 << 20) + 1, 1 << 20, true),
            (1 << 20, 1 << 20, false),
            (u64::MAX, 4, false),
            (u64::MAX, 2, true),
        ] {
            assert_eq!(
                one_past_chunk_start(size, chunk),
                refused,
                "{size} with chunks of {chunk}"
            );
        }
        // After a close of the mount.
        dfs.close(std::time::Duration::from_secs(1)).unwrap();
        assert!(matches!(rw.set_len(4), Err(Error::Closed)));
    }
}

impl Drop for File {
    fn drop(&mut self) {
        if self.released || self.mount.stamp.is_foreign() {
            return; // fork child: leak, no lock, no libdfs call
        }
        let _ = self.mount.release_slot(self.slot);
    }
}
