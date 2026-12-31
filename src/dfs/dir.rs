// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Directory iteration with `dfs_iterate`.

use std::collections::VecDeque;
use std::ffi::{c_char, c_int, c_void, CStr, OsStr, OsString};
use std::fmt;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

use super::metadata::{FileType, Metadata};
use super::{DirHandle, MountRef};
use crate::drain::{self, Budget, Listing};
use crate::error::{Error, Result};
use crate::fork::Stamp;
use crate::path;
use crate::stats::Gauges;
use crate::sys::{self, daos_anchor_t, dfs_obj_t, dfs_t, DFS_MAX_NAME};

/// Names requested per `dfs_iterate` call.
const BATCH_NAMES: u32 = 1024;
/// Key buffer size per call: room for 1024 maximal names.
const BATCH_BYTES: usize = 1024 * (DFS_MAX_NAME + 1);
/// Consecutive empty batches without EOF before giving up with EIO.
const MAX_EMPTY_BATCHES: u32 = 64;
/// Entries requested per `dfs_readdirplus` call: each costs libdfs one
/// lookup of the entry, and one size query for a file.
const PLUS_BATCH: u32 = 128;
/// Bytes per `dfs_iterate` call that runs such a listing out. One more than
/// the longest name for each entry: names that end exactly at the end of the
/// buffer make libdfs list once more into what is left, which fails.
const PLUS_DRAIN_BYTES: usize = PLUS_BATCH as usize * (DFS_MAX_NAME + 1);

/// The position of a directory listing: the anchor and what it belongs to.
struct Position {
    mount: Arc<MountRef>,
    dir: Arc<DirHandle>,
    path: Arc<str>,
    anchor: Box<daos_anchor_t>,
    /// The anchor reached the end of the listing.
    ended: bool,
    /// Names and bytes of a `dfs_iterate` call without a callback.
    drain: (u32, usize),
}

impl Position {
    fn new(
        mount: Arc<MountRef>,
        dir: Arc<DirHandle>,
        path: String,
        drain: (u32, usize),
    ) -> Position {
        Position {
            mount,
            dir,
            path: path.into(),
            anchor: Box::new(daos_anchor_t::new()),
            ended: false,
            drain,
        }
    }
}

impl Listing for Position {
    fn stamp(&self) -> Stamp {
        self.mount.stamp
    }

    fn gauges(&self) -> &Gauges {
        self.mount.gauges()
    }

    fn holds_memory(&self) -> bool {
        !self.ended && self.anchor.da_sub_anchors != 0
    }

    fn forget_memory(&mut self) {
        self.anchor.da_sub_anchors = 0;
    }

    /// With `dfs_iterate` for every kind of listing: names only, so nothing
    /// is looked up for an entry. One call can make several list calls
    /// inside; the memory it frees is seen when it returns.
    fn run_out(&mut self, budget: &mut Budget) -> Result<()> {
        let mut empty = 0;
        while self.holds_memory() && budget.take() {
            let op = self.mount.enter()?;
            if budget.expired() {
                return Ok(());
            }
            let (mut nr, bytes) = self.drain;
            // SAFETY: live dfs_t and directory handle under the gate; the
            // anchor is owned by this listing; without a callback libdfs
            // passes the names to nobody.
            let rc = unsafe {
                op.backend().dfs_iterate(
                    op.dfs(),
                    self.dir.obj.0,
                    &mut *self.anchor,
                    &mut nr,
                    bytes,
                    None,
                    std::ptr::null_mut(),
                )
            };
            if rc != 0 {
                return Err(Error::dfs("dfs_iterate", rc, &*self.path));
            }
            drop(op);
            self.ended = self.anchor.is_eof();
            if nr > 0 {
                empty = 0;
                continue;
            }
            empty += 1;
            if empty >= MAX_EMPTY_BATCHES && self.holds_memory() {
                return Err(Error::dfs("dfs_iterate", libc::EIO, &*self.path));
            }
        }
        Ok(())
    }
}

impl Drop for Position {
    fn drop(&mut self) {
        drain::on_drop(self);
    }
}

/// One entry of a directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirEntry {
    parent: Arc<str>,
    name: OsString,
}

impl DirEntry {
    /// Entry name (bytes as stored in DFS).
    pub fn file_name(&self) -> &OsStr {
        &self.name
    }

    /// Parent path + `/` + name. Bytes of the name that are not UTF-8 are
    /// replaced with U+FFFD, so the result may not address the entry; use
    /// [`DirEntry::file_name`] for the exact bytes.
    pub fn path(&self) -> String {
        path::join(&self.parent, &self.name.to_string_lossy())
    }
}

struct Batch {
    names: Vec<OsString>,
    panicked: bool,
}

/// Filler callback. Copies the name into owned storage: the pointer is valid
/// only during the call (DAOS 2.8 passes a stack copy; DAOS 2.6 terminates
/// the name in place inside its key buffer and restores the byte after the
/// callback). It never fails on purpose: a non-zero return makes DFS stop
/// with the anchor already past the batch, so the rest of the batch is lost
/// (in 2.6 the in-place terminator is then also left in the buffer, which is
/// freed right after). A panic is caught, flagged and reported as EIO.
unsafe extern "C" fn filler(
    _dfs: *mut dfs_t,
    _obj: *mut dfs_obj_t,
    name: *const c_char,
    arg: *mut c_void,
) -> c_int {
    let r = catch_unwind(AssertUnwindSafe(|| {
        assert!(!arg.is_null(), "dfs_iterate passed a null argument");
        assert!(!name.is_null(), "dfs_iterate passed a null name");
        // SAFETY: arg is the &mut Batch passed to dfs_iterate below, alive
        // for the whole call; name is a NUL-terminated string from libdfs.
        let batch = unsafe { &mut *(arg as *mut Batch) };
        let bytes = unsafe { CStr::from_ptr(name) }.to_bytes();
        batch.names.push(OsString::from_vec(bytes.to_vec()));
    }));
    match r {
        Ok(()) => 0,
        Err(_) => {
            if !arg.is_null() {
                // SAFETY: as above.
                unsafe { (*(arg as *mut Batch)).panicked = true };
            }
            libc::EIO
        }
    }
}

/// Iterator over the names in one directory, fetched in batches of 1024.
///
/// `"."` and `".."` are not produced. The listing carries names only:
/// [`ReadDir::file_type_of`] asks for the type of one entry, and
/// [`Dfs::metadata`](crate::Dfs::metadata) for all of its metadata. After an
/// error the iterator ends.
///
/// After a close of the mount, `next` may still return names it had already
/// read; the next read from DFS returns [`Error::Closed`](crate::Error::Closed).
///
/// In a fork child `next` returns [`Error::Forked`](crate::Error::Forked)
/// once, also when names were buffered, and then `None`. An iterator that
/// had already ended with an error before the fork returns `None`. These
/// calls free nothing; dropping the iterator releases its own memory as
/// usual.
///
/// Dropping the iterator before its end while libdaos keeps memory for it,
/// as it does for a directory of an erasure-code class, continues the
/// listing for at most 64 calls, starting no call after 2 seconds; a call
/// that has started is not interrupted, so the drop is bounded in calls, not
/// in time. Memory still attached after that, or when the mount is closed,
/// stays allocated until the process exits and is counted in
/// [`Stats::enumerations_leaked`](crate::Stats::enumerations_leaked). In a
/// fork child the drop makes no call. Use `finish` to run the cleanup to
/// completion.
pub struct ReadDir {
    at: Position,
    pending: VecDeque<OsString>,
    /// An error was returned; `next` returns `None` from now on.
    failed: bool,
}

impl fmt::Debug for ReadDir {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadDir")
            .field("path", &self.at.path)
            .field("done", &(self.at.ended || self.failed))
            .finish()
    }
}

impl ReadDir {
    pub(crate) fn new(mount: Arc<MountRef>, dir: Arc<DirHandle>, path: String) -> ReadDir {
        ReadDir {
            at: Position::new(mount, dir, path, (BATCH_NAMES, BATCH_BYTES)),
            pending: VecDeque::new(),
            failed: false,
        }
    }

    /// The type of an entry this iterator produced: one `dfs_lookup_rel` on
    /// the directory handle of the listing with the exact bytes of the
    /// name, so it also works for names that are not UTF-8. A symbolic link
    /// is [`FileType::Symlink`]; it is not followed. No size is queried.
    ///
    /// An entry of another listing, also of the same directory, is
    /// [`Error::InvalidArgument`]. An entry removed since it was listed
    /// gives `ENOENT`.
    pub fn file_type_of(&self, entry: &DirEntry) -> Result<FileType> {
        if !Arc::ptr_eq(&self.at.path, &entry.parent) {
            return Err(Error::InvalidArgument(
                "the entry does not belong to this listing",
            ));
        }
        self.at.mount.stamp.check()?;
        let name = std::ffi::CString::new(entry.name.as_bytes())
            .map_err(|_| Error::InvalidArgument("the entry name contains a NUL byte"))?;
        let op = self.at.mount.enter()?;
        super::entry_type(&op, self.at.dir.obj.0, &name, &entry.path())
    }

    /// Stop this listing and let libdaos free what it keeps for it.
    ///
    /// A listing of a directory of an erasure-code class can make libdaos
    /// keep memory attached to the listing position until the listing
    /// reaches its end, or the end of one group of a directory object with
    /// several groups. This call continues the listing without returning
    /// names until no such memory is left, with no limit on the number of
    /// calls. When none is attached it returns at once. If an error leaves
    /// memory attached, the listing is counted in
    /// [`Stats::enumerations_leaked`](crate::Stats::enumerations_leaked).
    pub fn finish(mut self) -> Result<()> {
        drain::finish(&mut self.at)
    }

    /// Whether the next name has to be asked for, and is not one of those that
    /// the last request has brought.
    pub(crate) fn asks_next(&self) -> bool {
        self.pending.is_empty()
    }

    /// Fetch batches until at least one name arrives or the end is reached.
    fn fetch(&mut self) -> Result<()> {
        self.at.mount.stamp.check()?;
        let op = self.at.mount.enter()?;
        let mut empty = 0;
        loop {
            let mut batch = Batch {
                names: Vec::new(),
                panicked: false,
            };
            let mut nr = BATCH_NAMES;
            // SAFETY: live dfs_t and directory handle under the gate; the
            // anchor is owned by this iterator; `batch` outlives the call and
            // is only touched by `filler` during it.
            let rc = unsafe {
                op.backend().dfs_iterate(
                    op.dfs(),
                    self.at.dir.obj.0,
                    &mut *self.at.anchor,
                    &mut nr,
                    BATCH_BYTES,
                    Some(filler),
                    &mut batch as *mut Batch as *mut c_void,
                )
            };
            if batch.panicked {
                return Err(Error::dfs("dfs_iterate", libc::EIO, &*self.at.path));
            }
            if rc != 0 {
                return Err(Error::dfs("dfs_iterate", rc, &*self.at.path));
            }
            let got = batch.names.len();
            self.pending.extend(batch.names);
            if self.at.anchor.is_eof() {
                self.at.ended = true;
                return Ok(());
            }
            if got > 0 {
                return Ok(());
            }
            empty += 1;
            if empty >= MAX_EMPTY_BATCHES {
                return Err(Error::dfs("dfs_iterate", libc::EIO, &*self.at.path));
            }
        }
    }
}

impl Iterator for ReadDir {
    type Item = Result<DirEntry>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        if let Err(e) = self.at.mount.stamp.check() {
            // Leave the buffered names alone: freeing them could wait for an
            // allocator lock that a thread of the parent held at the fork.
            self.failed = true;
            return Some(Err(e));
        }
        loop {
            if let Some(name) = self.pending.pop_front() {
                return Some(Ok(DirEntry {
                    parent: self.at.path.clone(),
                    name,
                }));
            }
            if self.at.ended {
                return None;
            }
            if let Err(e) = self.fetch() {
                self.failed = true;
                self.pending.clear();
                return Some(Err(e));
            }
        }
    }
}

impl DirEntry {
    /// Entry name as bytes.
    pub fn name_bytes(&self) -> &[u8] {
        self.name.as_bytes()
    }
}

/// Iterator over the entries of one directory with the metadata of each
/// (`dfs_readdirplus`), fetched in batches of 128. Made by
/// [`Dfs::read_dir_plus`](crate::Dfs::read_dir_plus).
///
/// The metadata of an entry is what [`Dfs::metadata`](crate::Dfs::metadata)
/// returns for it: a symbolic link is reported as a link. `"."` and `".."`
/// are not produced.
///
/// When libdfs fails inside a batch (for example because an entry was
/// removed between its listing and its lookup), the whole batch is lost:
/// libdfs has moved its position past it. The error is returned once and
/// the iterator ends; start a new listing to try again.
///
/// A close of the mount and a fork are handled as by
/// [`ReadDir`]: entries already read may still be returned after a close
/// before [`Error::Closed`](crate::Error::Closed); in a fork child `next`
/// returns [`Error::Forked`](crate::Error::Forked) once and then `None`.
///
/// Dropping the iterator before its end while libdaos keeps memory for it,
/// as it does for a directory of an erasure-code class, continues the
/// listing for at most 64 calls, starting no call after 2 seconds; a call
/// that has started is not interrupted, so the drop is bounded in calls, not
/// in time. Memory still attached after that, or when the mount is closed,
/// stays allocated until the process exits and is counted in
/// [`Stats::enumerations_leaked`](crate::Stats::enumerations_leaked). In a
/// fork child the drop makes no call. Use `finish` to run the cleanup to
/// completion.
pub struct ReadDirPlus {
    at: Position,
    pending: VecDeque<(OsString, Metadata)>,
    /// An error was returned; `next` returns `None` from now on.
    failed: bool,
}

impl fmt::Debug for ReadDirPlus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadDirPlus")
            .field("path", &self.at.path)
            .field("done", &(self.at.ended || self.failed))
            .finish()
    }
}

impl ReadDirPlus {
    pub(crate) fn new(mount: Arc<MountRef>, dir: Arc<DirHandle>, path: String) -> ReadDirPlus {
        ReadDirPlus {
            at: Position::new(mount, dir, path, (PLUS_BATCH, PLUS_DRAIN_BYTES)),
            pending: VecDeque::new(),
            failed: false,
        }
    }

    /// Stop this listing and let libdaos free what it keeps for it.
    ///
    /// A listing of a directory of an erasure-code class can make libdaos
    /// keep memory attached to the listing position until the listing
    /// reaches its end, or the end of one group of a directory object with
    /// several groups. This call continues the listing without returning
    /// names until no such memory is left, with no limit on the number of
    /// calls. When none is attached it returns at once. If an error leaves
    /// memory attached, the listing is counted in
    /// [`Stats::enumerations_leaked`](crate::Stats::enumerations_leaked).
    pub fn finish(mut self) -> Result<()> {
        drain::finish(&mut self.at)
    }

    /// Fetch batches until at least one entry arrives or the end is
    /// reached.
    fn fetch(&mut self) -> Result<()> {
        self.at.mount.stamp.check()?;
        let op = self.at.mount.enter()?;
        let failed = |errno| Error::dfs("dfs_readdirplus", errno, &*self.at.path);
        let mut empty = 0;
        loop {
            // Zeroed for every call: after an error libdfs has written
            // neither the count nor the rest of the arrays.
            let mut dirs = vec![sys::zeroed_dirent(); PLUS_BATCH as usize];
            let mut stats = vec![sys::zeroed_stat(); PLUS_BATCH as usize];
            let mut nr = PLUS_BATCH;
            // SAFETY: live dfs_t and directory handle under the gate; the
            // anchor is owned by this iterator; both arrays hold `nr`
            // elements of the layouts libdfs writes.
            let rc = unsafe {
                crate::sys::api::opt::dfs_readdirplus(
                    op.backend(),
                    op.dfs(),
                    self.at.dir.obj.0,
                    &mut *self.at.anchor,
                    &mut nr,
                    dirs.as_mut_ptr(),
                    stats.as_mut_ptr(),
                )
            }?;
            if rc != 0 {
                return Err(failed(rc));
            }
            if nr > PLUS_BATCH {
                return Err(failed(libc::EIO));
            }
            let got = nr as usize;
            for (d, st) in dirs.iter().zip(&stats).take(got) {
                // The name ends inside its field.
                let len = d
                    .d_name
                    .iter()
                    .position(|c| *c == 0)
                    .ok_or_else(|| failed(libc::EIO))?;
                let name: Vec<u8> = d.d_name[..len].iter().map(|c| *c as u8).collect();
                self.pending
                    .push_back((OsString::from_vec(name), Metadata::from_stat(st)));
            }
            if self.at.anchor.is_eof() {
                self.at.ended = true;
                return Ok(());
            }
            if got > 0 {
                return Ok(());
            }
            empty += 1;
            if empty >= MAX_EMPTY_BATCHES {
                return Err(failed(libc::EIO));
            }
        }
    }
}

impl Iterator for ReadDirPlus {
    type Item = Result<(DirEntry, Metadata)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        if let Err(e) = self.at.mount.stamp.check() {
            // Leave the buffered entries alone: freeing them could wait for
            // an allocator lock that a thread of the parent held at the
            // fork.
            self.failed = true;
            return Some(Err(e));
        }
        loop {
            if let Some((name, metadata)) = self.pending.pop_front() {
                let entry = DirEntry {
                    parent: self.at.path.clone(),
                    name,
                };
                return Some(Ok((entry, metadata)));
            }
            if self.at.ended {
                return None;
            }
            if let Err(e) = self.fetch() {
                self.failed = true;
                self.pending.clear();
                return Some(Err(e));
            }
        }
    }
}

#[cfg(all(test, feature = "mock"))]
mod tests {
    use super::ReadDirPlus;
    use crate::fork::testing::{fork_child, wait_child};
    use crate::gate::testing;
    use crate::mock::MemDfs;
    use crate::obj::ObjectClass;
    use crate::sys::api::Raw;
    use crate::sys::Line;
    use crate::{Dfs, Error};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    /// Entries of the larger directories below. Miri needs too long for
    /// more than a little over one batch of names.
    const ENTRIES: usize = if cfg!(miri) { 1100 } else { 3000 };

    /// A directory `/ec` of an erasure-code class, made through the backend,
    /// with one file per name.
    fn ec_dir(names: impl Iterator<Item = String>) -> (Arc<MemDfs>, Dfs) {
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        make_ec_dir(&mem, &dfs);
        mem.add_files("ec", names);
        (mem, dfs)
    }

    fn make_ec_dir(mem: &MemDfs, dfs: &Dfs) {
        let raw = dfs.mount.cookie() as *mut crate::sys::dfs_t;
        // SAFETY: a live mount of this backend; NUL-terminated name; NULL
        // names the root directory.
        let rc = unsafe {
            mem.dfs_mkdir(
                raw,
                std::ptr::null_mut(),
                c"ec".as_ptr(),
                0o755,
                ObjectClass::EC_2P1G1.id(),
            )
        };
        assert_eq!(rc, 0);
    }

    fn numbered(n: usize) -> impl Iterator<Item = String> {
        (0..n).map(|i| format!("f{i:04}"))
    }

    /// A listing of `/ec` with metadata, below the check of the class.
    fn plus(dfs: &Dfs) -> ReadDirPlus {
        let op = dfs.mount.enter().unwrap();
        let dir = dfs.mount.dir_handle_checked(&op, "/ec").unwrap();
        ReadDirPlus::new(dfs.mount.clone(), dir, "/ec".to_string())
    }

    /// Tokens left and leaks counted.
    fn left(mem: &MemDfs) -> (usize, u64) {
        (mem.attached_listings(), mem.stats().enumerations_leaked)
    }

    /// Calls of `dfs_iterate` and of `dfs_readdirplus`.
    fn calls(mem: &MemDfs) -> (u64, u64) {
        (mem.calls("dfs_iterate"), mem.calls("dfs_readdirplus"))
    }

    #[test]
    fn read_dir_plus_lists_an_erasure_code_directory() {
        let (mem, dfs) = ec_dir(numbered(300));
        for line in [Line::V28, Line::V26] {
            mem.set_line(line);
            let listed: Vec<String> = dfs
                .read_dir_plus("/ec")
                .unwrap()
                .map(|e| {
                    let (entry, md) = e.unwrap();
                    assert!(md.is_file());
                    entry.file_name().to_str().unwrap().to_string()
                })
                .collect();
            assert_eq!(listed, numbered(300).collect::<Vec<_>>());
        }
        assert_eq!((calls(&mem), left(&mem)), ((0, 6), (0, 0)));
    }

    #[test]
    fn read_dir_drop_drains_an_erasure_code_directory() {
        let (mem, dfs) = ec_dir(numbered(ENTRIES));
        let mut iter = dfs.read_dir("/ec").unwrap();
        assert!(iter.next().unwrap().is_ok());
        assert_eq!((calls(&mem), left(&mem)), ((1, 0), (1, 0)));
        drop(iter);
        let all = ENTRIES.div_ceil(1024) as u64;
        assert_eq!((calls(&mem), left(&mem)), ((all, 0), (0, 0)));
        // Read to its end, and not started.
        assert_eq!(dfs.read_dir("/ec").unwrap().count(), ENTRIES);
        drop(dfs.read_dir("/ec").unwrap());
        assert_eq!((calls(&mem), left(&mem)), ((2 * all, 0), (0, 0)));
        // A directory of another class.
        dfs.create_dir("/plain").unwrap();
        mem.add_files("plain", numbered(1100));
        let mut iter = dfs.read_dir("/plain").unwrap();
        assert!(iter.next().unwrap().is_ok());
        assert_eq!(left(&mem), (0, 0));
        drop(iter);
        assert_eq!((calls(&mem), left(&mem)), ((2 * all + 1, 0), (0, 0)));
    }

    #[test]
    fn read_dir_plus_drop_drains_with_names_only() {
        let (mem, dfs) = ec_dir(numbered(ENTRIES));
        let mut iter = plus(&dfs);
        assert!(iter.next().unwrap().is_ok());
        assert_eq!((calls(&mem), left(&mem)), ((0, 1), (1, 0)));
        drop(iter);
        let rest = (ENTRIES - 128).div_ceil(128) as u64;
        assert_eq!((calls(&mem), left(&mem)), ((rest, 1), (0, 0)));
    }

    #[test]
    fn read_dir_plus_failed_batch_then_drop_drains() {
        let (mem, dfs) = ec_dir(numbered(300));
        // The second batch fails, then the first of a new listing.
        for first in [false, true] {
            let mut iter = plus(&dfs);
            if first {
                mem.fail_first_list_attached(libc::EIO);
            } else {
                for _ in 0..128 {
                    assert!(iter.next().unwrap().is_ok());
                }
                mem.fail_next("dfs_readdirplus", libc::EIO);
            }
            let e = iter.next().unwrap().unwrap_err();
            assert_eq!(e.raw_os_error(), Some(libc::EIO));
            assert_eq!(left(&mem), (1, 0));
            assert!(iter.next().is_none());
            let before = mem.calls("dfs_iterate");
            drop(iter);
            assert_eq!(left(&mem), (0, 0));
            // Both listings are past their first 128 names, the second one
            // because the call moves on before it asks for the metadata.
            assert_eq!(mem.calls("dfs_iterate") - before, 2);
        }
    }

    #[test]
    fn read_dir_finish() {
        let (mem, dfs) = ec_dir(numbered(ENTRIES));
        let mut names = dfs.read_dir("/ec").unwrap();
        assert!(names.next().unwrap().is_ok());
        let mut entries = plus(&dfs);
        assert!(entries.next().unwrap().is_ok());
        assert_eq!(left(&mem), (2, 0));
        names.finish().unwrap();
        assert_eq!(left(&mem), (1, 0));
        entries.finish().unwrap();
        assert_eq!(left(&mem), (0, 0));
        // Nothing attached: no call.
        let before = calls(&mem);
        dfs.read_dir("/ec").unwrap().finish().unwrap();
        plus(&dfs).finish().unwrap();
        assert_eq!(calls(&mem), before);

        // The longest names: 128 of them are left after the first batch.
        let (mem, dfs) = ec_dir((0..256).map(|i| format!("{i:0255}")));
        let mut entries = plus(&dfs);
        assert!(entries.next().unwrap().is_ok());
        assert_eq!(entries.pending.len(), 127);
        assert_eq!(left(&mem), (1, 0));
        entries.finish().unwrap();
        assert_eq!((calls(&mem), left(&mem)), ((1, 1), (0, 0)));
        assert_eq!(dfs.read_dir("/ec").unwrap().count(), 256);
    }

    #[test]
    fn failed_finish_of_a_directory_listing_counts_once() {
        let (mem, dfs) = ec_dir(numbered(300));
        let mut iter = plus(&dfs);
        assert!(iter.next().unwrap().is_ok());
        mem.fail_next("dfs_iterate", libc::EIO);
        let e = iter.finish().unwrap_err();
        assert_eq!(e.raw_os_error(), Some(libc::EIO));
        assert_eq!((calls(&mem), left(&mem)), ((1, 1), (1, 1)));
    }

    /// Names that come twice count twice for the limit of one request.
    #[test]
    fn names_that_come_twice_need_more_requests() {
        let half = super::BATCH_NAMES as usize / 2;
        let (mem, dfs) = ec_dir(numbered(half + 1));
        mem.list_names_twice(true);
        let before = mem.calls("dfs_iterate");
        let mut listing = dfs.read_dir("/ec").unwrap();
        for asked in [half, 1] {
            assert!(listing.asks_next());
            for _ in 0..2 * asked {
                listing.next().unwrap().unwrap();
            }
        }
        assert!(listing.next().is_none());
        assert_eq!(mem.calls("dfs_iterate"), before + 2);
    }

    #[test]
    fn directory_listing_without_progress_is_left_after_64_calls() {
        let (mem, dfs) = ec_dir(numbered(300));
        let (mut dropped, mut finished) = (plus(&dfs), plus(&dfs));
        assert!(dropped.next().unwrap().is_ok());
        assert!(finished.next().unwrap().is_ok());
        mem.set_iterate_stall(true);
        drop(dropped);
        assert_eq!((calls(&mem), left(&mem)), ((64, 2), (2, 1)));
        let e = finished.finish().unwrap_err();
        assert_eq!(e.raw_os_error(), Some(libc::EIO));
        assert_eq!((calls(&mem), left(&mem)), ((128, 2), (2, 2)));
    }

    #[test]
    fn directory_drain_that_waited_for_the_gate_too_long_makes_no_call() {
        let (mem, dfs) = ec_dir(numbered(300));
        // The time runs out between the first check of it and the gate.
        let late = || {
            testing::set("BeforeSharedLock", None, |_| {
                testing::set_clock(Some(Instant::now() + Duration::from_secs(3600)));
            });
        };
        let (mut dropped, mut finished) = (plus(&dfs), plus(&dfs));
        assert!(dropped.next().unwrap().is_ok());
        assert!(finished.next().unwrap().is_ok());
        late();
        drop(dropped);
        assert_eq!((calls(&mem), left(&mem)), ((0, 2), (2, 1)));
        // finish has no limit.
        testing::clear();
        late();
        finished.finish().unwrap();
        testing::clear();
        assert_eq!((calls(&mem), left(&mem)), ((2, 2), (1, 1)));
    }

    #[test]
    fn closed_mount_counts_a_leak() {
        let (mem, dfs) = ec_dir(numbered(300));
        let (mut dropped, mut finished) = (plus(&dfs), plus(&dfs));
        assert!(dropped.next().unwrap().is_ok());
        assert!(finished.next().unwrap().is_ok());
        dfs.close(Duration::from_secs(1)).unwrap();
        drop(dropped);
        assert_eq!((calls(&mem), left(&mem)), ((0, 2), (2, 1)));
        assert!(matches!(finished.finish(), Err(Error::Closed)));
        assert_eq!((calls(&mem), left(&mem)), ((0, 2), (2, 2)));
        assert_eq!(mem.open_objects(), 0);
    }

    #[test]
    fn fork_child_makes_no_call_for_an_attached_directory_listing() {
        let (mem, dfs) = ec_dir(numbered(300));
        let mut its = Some((plus(&dfs), plus(&dfs)));
        let (a, b) = its.as_mut().unwrap();
        assert!(a.next().unwrap().is_ok());
        assert!(b.next().unwrap().is_ok());
        let child = fork_child(|| {
            let (dropped, finished) = its.take().unwrap();
            drop(dropped);
            if !matches!(finished.finish(), Err(Error::Forked { .. })) {
                return 1;
            }
            if calls(&mem) != (0, 2) {
                return 2;
            }
            if left(&mem) != (2, 0) {
                return 3;
            }
            0
        });
        assert_eq!(wait_child(child, Duration::from_secs(30)), 0);
        drop(its);
        assert_eq!(left(&mem), (0, 0));
    }

    #[test]
    fn plus_refusal_keeps_the_buffered_entries() {
        let dfs = Dfs::connect_mock(Arc::new(MemDfs::new())).unwrap();
        dfs.create_dir("/d").unwrap();
        for name in ["a", "b", "c"] {
            dfs.write(&format!("/d/{name}"), b"x").unwrap();
        }
        let mut iter = dfs.read_dir_plus("/d").unwrap();
        assert!(matches!(iter.next(), Some(Ok(_))));
        let n = iter.pending.len();
        assert_eq!(n, 2);
        let child = fork_child(|| {
            if !matches!(iter.next(), Some(Err(Error::Forked { .. }))) {
                return 1;
            }
            if iter.pending.len() != n {
                return 2;
            }
            if iter.next().is_some() {
                return 3;
            }
            if iter.pending.len() != n {
                return 4;
            }
            // Leaves with _exit, without dropping the iterator.
            0
        });
        assert_eq!(wait_child(child, Duration::from_secs(30)), 0);
        assert!(matches!(iter.next(), Some(Ok(_))));
        assert!(matches!(iter.next(), Some(Ok(_))));
        assert!(iter.next().is_none());
    }

    #[test]
    fn plus_after_close_returns_what_was_read_then_closed() {
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        dfs.create_dir("/d").unwrap();
        for i in 0..200 {
            dfs.write(&format!("/d/f{i:03}"), b"x").unwrap();
        }
        let mut iter = dfs.read_dir_plus("/d").unwrap();
        let (first, md) = iter.next().unwrap().unwrap();
        assert_eq!(first.path(), "/d/f000");
        assert_eq!(md.len(), 1);
        assert_eq!(mem.calls("dfs_readdirplus"), 1);
        dfs.close(Duration::from_secs(1)).unwrap();
        // The rest of the first batch of 128, then the closed mount.
        for _ in 0..127 {
            assert!(matches!(iter.next(), Some(Ok(_))));
        }
        assert!(matches!(iter.next(), Some(Err(Error::Closed))));
        assert!(iter.next().is_none());
        assert_eq!(mem.calls("dfs_readdirplus"), 1);
        assert_eq!(mem.open_objects(), 0);
    }

    #[test]
    fn read_dir_plus_resolves_links_itself() {
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        dfs.write("/a/one", b"1").unwrap();
        dfs.create_dir("/a/b").unwrap();
        dfs.write("/a/b/two", b"22").unwrap();
        mem.symlink(&dfs, "/a/b/up", "..");
        mem.symlink(&dfs, "/a/b/abs", "/a");
        mem.symlink(&dfs, "/a/b/rel", "../b");
        let names = |path: &str| -> Vec<String> {
            dfs.read_dir_plus(path)
                .unwrap()
                .map(|e| e.unwrap().0.file_name().to_string_lossy().into_owned())
                .collect()
        };
        // A link to the directory above, an absolute link below the root
        // directory, and a relative one.
        assert_eq!(names("/a/b/up"), ["b", "one"]);
        assert_eq!(names("/a/b/abs"), ["b", "one"]);
        assert_eq!(names("/a/b/rel"), ["abs", "rel", "two", "up"]);
        assert_eq!(names("/a/b/up/b/up"), ["b", "one"]);
        let errno = |path: &str| match dfs.read_dir_plus(path) {
            Err(Error::Dfs {
                op: "read_dir_plus",
                errno,
                ..
            }) => errno,
            other => panic!("{other:?}"),
        };
        assert_eq!(errno("/a/missing"), libc::ENOENT);
        assert_eq!(errno("/a/one"), libc::ENOTDIR);
        assert_eq!(errno("/a/b/up/one"), libc::ENOTDIR);
        for path in ["/a/b/up", "/a/b/abs"] {
            let listed = dfs.read_dir(path).unwrap().map(|e| e.unwrap());
            let listed: Vec<_> = listed.map(|e| e.file_name().to_owned()).collect();
            assert_eq!(listed, ["b", "one"]);
        }
        // Nothing stays open: the mount and its container close.
        dfs.close(Duration::from_secs(1)).unwrap();
        assert_eq!(mem.open_objects(), 0);
        assert_eq!(mem.open_container_handles(), 0);
    }

    #[test]
    fn read_dir_plus_refuses_ec_directories() {
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        dfs.create_dir("/plain").unwrap();
        // A directory of an erasure-code class.
        make_ec_dir(&mem, &dfs);
        dfs.write("/ec/f", b"x").unwrap();
        mem.set_line(Line::Other);
        match dfs.read_dir_plus("/ec") {
            Err(Error::Unsupported { .. }) => {}
            other => panic!("{other:?}"),
        }
        assert_eq!(mem.calls("dfs_readdirplus"), 0);
        // Names alone are still listed there, and its parent lists it.
        assert_eq!(dfs.read_dir("/ec").unwrap().count(), 1);
        let listed: Vec<String> = dfs
            .read_dir_plus("/")
            .unwrap()
            .map(|e| e.unwrap().0.path())
            .collect();
        assert_eq!(listed, ["/ec", "/plain"]);
        assert_eq!(dfs.read_dir_plus("/plain").unwrap().count(), 0);
        // The function is asked for before the directory is opened.
        mem.set_absent("dfs_readdirplus", true);
        let lookups = mem.calls("dfs_lookup");
        match dfs.read_dir_plus("/nowhere") {
            Err(Error::MissingSymbol { name, .. }) => assert_eq!(name, "dfs_readdirplus"),
            other => panic!("{other:?}"),
        }
        assert_eq!(mem.calls("dfs_lookup"), lookups);
        mem.set_absent("dfs_readdirplus", false);
        // An error in a batch ends the listing after it was returned once.
        for i in 0..300 {
            dfs.write(&format!("/plain/f{i:03}"), b"x").unwrap();
        }
        let mut iter = dfs.read_dir_plus("/plain").unwrap();
        assert!(matches!(iter.next(), Some(Ok(_))));
        mem.fail_next("dfs_readdirplus", libc::EIO);
        let mut seen = 1;
        let error = loop {
            match iter.next() {
                Some(Ok(_)) => seen += 1,
                Some(Err(e)) => break e,
                None => panic!("the listing ended without the error"),
            }
        };
        assert_eq!(seen, 128);
        assert_eq!(error.raw_os_error(), Some(libc::EIO));
        assert!(iter.next().is_none());
    }

    #[test]
    fn refusal_keeps_the_buffered_names() {
        let dfs = Dfs::connect_mock(Arc::new(MemDfs::new())).unwrap();
        dfs.create_dir("/d").unwrap();
        for name in ["a", "b", "c"] {
            dfs.write(&format!("/d/{name}"), b"x").unwrap();
        }
        let mut iter = dfs.read_dir("/d").unwrap();
        assert!(matches!(iter.next(), Some(Ok(_))));
        let n = iter.pending.len();
        assert_eq!(n, 2);
        let child = fork_child(|| {
            if !matches!(iter.next(), Some(Err(Error::Forked { .. }))) {
                return 1;
            }
            if iter.pending.len() != n {
                return 2;
            }
            if iter.next().is_some() {
                return 3;
            }
            if iter.pending.len() != n {
                return 4;
            }
            // Leaves with _exit, without dropping the iterator.
            0
        });
        assert_eq!(wait_child(child, Duration::from_secs(30)), 0);
        assert!(matches!(iter.next(), Some(Ok(_))));
        assert!(matches!(iter.next(), Some(Ok(_))));
        assert!(iter.next().is_none());
    }
}
