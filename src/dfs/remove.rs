// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Removal of entries, and the checks that go before a conditional request.
//!
//! A `dfs_move` with DTX that replaces an entry removes the name and enters
//! it again in one transaction. The servers of DAOS 2.6 and 2.8 take such a
//! name for absent when a request depends on whether it exists, while
//! lookups and listings see it, until they have tidied up the history of the
//! name in the background. libdfs makes such requests
//!
//! - to create a file or a directory, on every mount: the request succeeds
//!   and the new, empty entry takes the place of the one that is there;
//! - to change the attributes of an entry (`dfs_osetattr`), on every mount:
//!   `ENOENT`, and nothing is changed;
//! - to remove a name, also the old one of a move, on a mount without DTX:
//!   `ENOENT`, with the object of the entry already emptied by a removal and
//!   the new name already entered by a move.
//!
//! [`entry_exists`] looks before a creation, and [`is_seen`] uses the second
//! kind to find out before the third.

use std::collections::HashSet;
use std::ffi::{CStr, CString};
use std::os::unix::ffi::OsStrExt;
use std::sync::Arc;

use super::walk::object_id;
use super::{
    parent_ptr, Dfs, DirHandle, EffectiveConsistency, Expect, FileType, Mount, ObjPtr, Op, ReadDir,
};
use crate::error::{Error, Result};
use crate::obj::ObjectId;
use crate::path;
use crate::sys::api::opt;
use crate::sys::{self, dfs_obj_t};

/// Listings of one directory before a removal gives up with `ENOTEMPTY`.
const MAX_LISTINGS: u32 = 4;

/// Attempts of a removal or a move while other clients put something else in
/// the place of the entry.
pub(super) const MAX_ATTEMPTS: u32 = 4;

/// The type of the entry `name` of `parent` (NULL: the root directory), without
/// following a link, and whether its handle could be released. What the type
/// tells comes before a failure of that.
///
/// By a lookup: `dfs_stat` also reads the size, and fails with `EINVAL` for a
/// file that has lost a part of its data. It only stands in where the library
/// has no `dfs_lookup_rel`.
pub(super) fn entry_kind(
    mount: &Mount,
    op: &Op<'_>,
    parent: *mut dfs_obj_t,
    name: &CStr,
    path: &str,
) -> Result<(FileType, Result<()>)> {
    if op.backend().lacks("dfs_lookup_rel").is_none() {
        let (obj, mode) = open_entry(mount, op, parent, name, path)?;
        return Ok((FileType::from_mode(mode), release(op, obj, path)));
    }
    let mut st = sys::zeroed_stat();
    // SAFETY: parent is NULL or a live handle under the gate; NUL-terminated
    // name; out-pointer to a local.
    let rc = unsafe {
        op.backend()
            .dfs_stat(op.dfs(), parent, name.as_ptr(), &mut st)
    };
    if rc != 0 {
        return Err(Error::dfs("dfs_stat", rc, path));
    }
    Ok((FileType::from_mode(st.st_mode), Ok(())))
}

/// Whether `parent` has an entry `name`, as a lookup sees it.
pub(super) fn entry_exists(
    mount: &Mount,
    op: &Op<'_>,
    parent: *mut dfs_obj_t,
    name: &CStr,
    path: &str,
) -> Result<bool> {
    match entry_kind(mount, op, parent, name, path) {
        Ok((_, released)) => released.map(|()| true),
        Err(e) if e.raw_os_error() == Some(libc::ENOENT) => Ok(false),
        Err(e) => Err(e),
    }
}

/// The refusal for a name that conditional requests do not see.
fn unseen() -> Error {
    Error::Unsupported {
        what: "removing or moving, on a mount without a distributed transaction, an entry whose \
               name a replacing move left (use a mount with effective_consistency() Dtx, or try \
               again later)",
    }
}

/// Open the entry `name` of `parent` without following a link: the handle
/// and the mode.
pub(super) fn open_entry(
    mount: &Mount,
    op: &Op<'_>,
    parent: *mut dfs_obj_t,
    name: &CStr,
    path: &str,
) -> Result<(ObjPtr, u32)> {
    let mut obj: *mut dfs_obj_t = std::ptr::null_mut();
    let mut mode: sys::mode_t = 0;
    // SAFETY: parent NULL or live under the gate; NUL-terminated name;
    // out-pointers to locals; stbuf may be NULL.
    let rc = unsafe {
        opt::dfs_lookup_rel(
            op.backend(),
            op.dfs(),
            parent,
            name.as_ptr(),
            mount.lookup_flags() | libc::O_NOFOLLOW,
            &mut obj,
            &mut mode,
            std::ptr::null_mut(),
        )
    }?;
    if rc != 0 {
        return Err(Error::dfs("dfs_lookup_rel", rc, path));
    }
    Ok((ObjPtr(obj), mode))
}

/// Release a handle of [`open_entry`] that nothing else knows.
pub(super) fn release(op: &Op<'_>, obj: ObjPtr, path: &str) -> Result<()> {
    // SAFETY: a live handle, owned by the caller, which does not use it again.
    let rc = unsafe { op.backend().dfs_release(obj.0) };
    if rc != 0 {
        return Err(Error::dfs("dfs_release", rc, path));
    }
    Ok(())
}

/// The first result, or the failure to release a handle after it. An error is
/// not hidden by a later one.
pub(super) fn then_released<T>(first: Result<T>, released: Result<()>) -> Result<T> {
    first.and_then(|value| released.map(|()| value))
}

/// Why something failed, for example the removal of an entry, and whether the
/// handle that was open meanwhile could be released. A call that ends here
/// returns the error. One that goes on has to look at the other as well.
pub(super) struct Failed {
    pub(super) error: Error,
    released: std::result::Result<(), Box<Error>>,
}

impl Failed {
    pub(super) fn new(error: Error, released: Result<()>) -> Failed {
        let released = released.map_err(Box::new);
        Failed { error, released }
    }

    /// For a call that goes on.
    pub(super) fn passed_over(self) -> Result<()> {
        self.released.map_err(|e| *e)
    }
}

impl From<Error> for Failed {
    fn from(error: Error) -> Failed {
        Failed::new(error, Ok(()))
    }
}

impl From<Failed> for Error {
    fn from(failed: Failed) -> Error {
        failed.error
    }
}

/// The answer of [`is_seen`].
pub(super) enum Look {
    /// A conditional request sees the entry.
    Seen,
    /// It does not, or the entry has just been changed:
    /// [`what_took_the_place`] tells the two apart.
    NotSeen,
    /// The name leads to something else by now, or to nothing.
    Changed,
}

/// Whether a conditional request sees the entry of the file `obj`, before
/// anything is changed. The handle was opened for writing.
///
/// `dfs_osetattr` with the owning group that the file has. It is a conditional
/// request and sets nothing else but the time of the last change, which
/// libdfs also reports as the one of the last access. It goes by the handle, so
/// it follows no link, and it fails with `ENOENT` also when the name leads to
/// another object by now. The time of the last modification would not do:
/// libdfs then also notes the state of the data in the entry, and a later move
/// changes the time that the file reports.
///
/// libdfs compares the object and then writes by the name, on the condition
/// that the name exists. What another client puts there between the two steps
/// gets the group of the old file, and this answers `Seen`. Every flag of the
/// call has this gap.
///
/// Both functions also ask for the size. For a file that has lost a part of
/// its data this fails with `EINVAL` through a handle that was opened for
/// reading only, but not through this one.
pub(super) fn is_seen(op: &Op<'_>, obj: ObjPtr, path: &str) -> Result<Look> {
    let mut st = sys::zeroed_stat();
    // SAFETY: a live handle under the gate; pointer to a local.
    match unsafe { op.backend().dfs_ostat(op.dfs(), obj.0, &mut st) } {
        0 => {}
        // It reads the entry and compares the object. The update below answers
        // `ENOENT` also for a name that it does not see.
        libc::ENOENT => return Ok(Look::Changed),
        rc => return Err(Error::dfs("dfs_ostat", rc, path)),
    }
    // SAFETY: as above; the function reads and fills the local.
    let rc = unsafe {
        opt::dfs_osetattr(
            op.backend(),
            op.dfs(),
            obj.0,
            &mut st,
            sys::DFS_SET_ATTR_GID,
        )
    }?;
    match rc {
        0 => Ok(Look::Seen),
        libc::ENOENT => Ok(Look::NotSeen),
        rc => Err(Error::dfs("dfs_osetattr", rc, path)),
    }
}

/// What has the name `name` of `parent` now: the handle and the mode. `ENOENT`
/// with `what` as the failed operation when nothing has it.
fn open_again(
    mount: &Mount,
    op: &Op<'_>,
    parent: *mut dfs_obj_t,
    name: &CStr,
    what: &'static str,
    path: &str,
) -> Result<(ObjPtr, u32)> {
    open_entry(mount, op, parent, name, path).map_err(|e| match e.raw_os_error() {
        Some(libc::ENOENT) => Error::dfs(what, libc::ENOENT, path),
        _ => e,
    })
}

/// After a conditional request for the entry `name` of `parent`, whose object
/// was `id`, has failed with `ENOENT`: the handle and the mode of what another
/// client has put there. [`Error::Unsupported`] when the name still leads to
/// the same object, so the request did not see it; `ENOENT` as from
/// [`open_again`].
pub(super) fn what_took_the_place(
    mount: &Mount,
    op: &Op<'_>,
    parent: *mut dfs_obj_t,
    name: &CStr,
    id: ObjectId,
    what: &'static str,
    path: &str,
) -> Result<(ObjPtr, u32)> {
    let (obj, mode) = open_again(mount, op, parent, name, what, path)?;
    let refused = match object_id(op, obj, path) {
        Ok(found) if found != id => return Ok((obj, mode)),
        same => same.and(Err(unseen())),
    };
    then_released(refused, release(op, obj, path))
}

/// Whether libdfs removes a name of this mount with a conditional request.
fn conditional(mount: &Mount) -> bool {
    !mount.read_only && mount.effective != EffectiveConsistency::Dtx
}

/// `dfs_remove` of the entry `name` of `parent`. Without DTX the content of a
/// file is lost when the name is not seen: [`is_seen`] comes first.
fn remove_entry(
    op: &Op<'_>,
    parent: *mut dfs_obj_t,
    name: &CStr,
    force: bool,
    path: &str,
) -> Result<()> {
    // SAFETY: parent NULL or live under the gate; NUL-terminated name; oid
    // is NULL (not wanted).
    let rc = unsafe {
        op.backend()
            .dfs_remove(op.dfs(), parent, name.as_ptr(), force, std::ptr::null_mut())
    };
    if rc != 0 {
        return Err(Error::dfs("dfs_remove", rc, path));
    }
    Ok(())
}

/// Remove the entry `name` of `parent`, whose handle is `entry` with its mode.
/// Releases the handle.
///
/// On a mount without DTX, what another client puts in its place meanwhile is
/// removed as well, checked like the first one, unless a directory takes the
/// place of something else (`EISDIR`) or the other way round (`ENOTDIR`).
/// `EAGAIN` when there is something new after each of `attempts`.
fn remove_opened(
    mount: &Mount,
    op: &Op<'_>,
    entry: (ObjPtr, u32),
    parent: *mut dfs_obj_t,
    name: &CStr,
    path: &str,
    attempts: u32,
) -> std::result::Result<(), Failed> {
    let is_dir = |mode: u32| mode & sys::S_IFMT == sys::S_IFDIR;
    let (mut obj, mut mode) = entry;
    if !conditional(mount) {
        release(op, obj, path)?;
        return Ok(remove_entry(op, parent, name, false, path)?);
    }
    let what = "dfs_remove";
    let mut made = 0;
    loop {
        let refused = match (is_dir(entry.1), is_dir(mode)) {
            (false, true) => Some(libc::EISDIR),
            (true, false) => Some(libc::ENOTDIR),
            _ if made == attempts => Some(libc::EAGAIN),
            _ => None,
        };
        if let Some(errno) = refused {
            let error = Error::dfs(what, errno, path);
            return Err(Failed::new(error, release(op, obj, path)));
        }
        made += 1;
        let look = object_id(op, obj, path).and_then(|id| {
            // Only a file has content to lose; the rest can be tried.
            if mode & sys::S_IFMT != sys::S_IFREG {
                return Ok((id, None));
            }
            match is_seen(op, obj, path) {
                // A full pool. The servers ask for free space for this
                // request, and not for a removal, which makes room.
                Err(e) if e.raw_os_error() == Some(libc::ENOSPC) => Ok((id, None)),
                look => Ok((id, Some(look?))),
            }
        });
        let released = release(op, obj, path);
        let (id, look) = match look {
            Ok(found) => found,
            Err(e) => return Err(Failed::new(e, released)),
        };
        released?;
        if matches!(look, None | Some(Look::Seen)) {
            match remove_entry(op, parent, name, false, path) {
                Err(e) if e.raw_os_error() == Some(libc::ENOENT) => {}
                r => return Ok(r?),
            }
        }
        (obj, mode) = match look {
            None | Some(Look::NotSeen) => {
                what_took_the_place(mount, op, parent, name, id, what, path)?
            }
            // Changed after the look, or before it: whatever is there now is
            // looked at like the first one.
            Some(Look::Seen | Look::Changed) => open_again(mount, op, parent, name, what, path)?,
        };
    }
}

/// `Ok` when the name of `level` in `parent` still leads to its directory, with
/// the result of the release of the handle for this look. `ENOENT` when the name
/// is gone or leads to another directory, `ENOTDIR` when to something else.
fn still_there(
    mount: &Mount,
    op: &Op<'_>,
    level: &Level,
    parent: *mut dfs_obj_t,
) -> std::result::Result<Result<()>, Failed> {
    let (what, path) = ("dfs_remove", level.path.as_str());
    let (obj, mode) = open_again(mount, op, parent, &level.name, what, path)?;
    let found = if mode & sys::S_IFMT != sys::S_IFDIR {
        Err(Error::dfs(what, libc::ENOTDIR, path))
    } else {
        match object_id(op, obj, path) {
            Ok(found) if found != level.id => Err(Error::dfs(what, libc::ENOENT, path)),
            r => r.map(|_| ()),
        }
    };
    let released = release(op, obj, path);
    match found {
        Ok(()) => Ok(released),
        Err(error) => Err(Failed::new(error, released)),
    }
}

/// Remove the directory of `level`, emptied by now, by its name in `parent`.
/// `dfs_remove` goes by the name and takes a file as well, so this looks first
/// where the name leads, see [`still_there`].
///
/// `ENOTEMPTY` when entries came meanwhile. The name still leads to the
/// directory then, so the caller can go on with it.
fn remove_emptied(
    mount: &Mount,
    op: &Op<'_>,
    level: &Level,
    parent: *mut dfs_obj_t,
) -> std::result::Result<(), Failed> {
    let (name, path) = (&level.name, level.path.as_str());
    still_there(mount, op, level, parent)??;
    let (error, released) = match remove_entry(op, parent, name, false, path) {
        // Or this is the answer for another directory that has just got the
        // name, and the one of `level` is somewhere else with the entries it
        // has there.
        Err(e) if e.raw_os_error() == Some(libc::ENOTEMPTY) => {
            (e, still_there(mount, op, level, parent)?)
        }
        Err(e) if conditional(mount) && e.raw_os_error() == Some(libc::ENOENT) => {
            let what = "dfs_remove";
            let (obj, _) = what_took_the_place(mount, op, parent, name, level.id, what, path)?;
            (e, release(op, obj, path))
        }
        r => return Ok(r?),
    };
    Err(Failed::new(error, released))
}

/// Whether a removal in a tree failed because another client has put something
/// else, or nothing, under the name. The directory above is listed again when it
/// is not empty at the end, and what is there then is found.
fn changed_meanwhile(e: &Error) -> bool {
    matches!(
        e.raw_os_error(),
        Some(libc::ENOENT | libc::ENOTDIR | libc::EISDIR | libc::EAGAIN)
    )
}

/// A directory being emptied by [`Dfs::remove_tree`].
struct Level {
    dir: Arc<DirHandle>,
    id: ObjectId,
    listing: ReadDir,
    /// Name in the directory above.
    name: CString,
    path: String,
    listings: u32,
    /// The names that were worked on since `listing` last asked for some.
    taken: HashSet<CString>,
}

impl Dfs {
    /// Remove a file. `EISDIR` for a directory.
    ///
    /// On DAOS 2.6 and 2.8 a mount without DTX cannot remove a name that a
    /// replacing [`rename`](Dfs::rename) left: libdfs would empty the file
    /// and leave the name. The call finds this out first, with a request
    /// that sets the owning group to the one the file has (`dfs_osetattr`),
    /// and returns [`Error::Unsupported`]; the file keeps its content. Remove
    /// it through a mount whose
    /// [`effective_consistency`](Dfs::effective_consistency) is
    /// [`EffectiveConsistency::Dtx`]. The refusal ends some time after the
    /// replace, see "Names that a replace leaves" at `rename`. When another
    /// client replaces the file between the two requests, the call can return
    /// the same error with the content lost.
    ///
    /// The request sets the group that the file had a moment before, and it
    /// goes by the name. So it can undo a change of the group that another
    /// client makes at the same time. When another client removes the file and
    /// creates a file or directory of the same name at that moment, the new
    /// entry can get the group of the old one, and keep it when it stays, for
    /// example as a directory with entries. While a file is removed, do not
    /// change its group and do not reuse its name for an entry with another
    /// group; or remove it through a mount with DTX, which does without the
    /// request.
    ///
    /// Do not move the file either while it is removed without DTX, and do not
    /// use its name again. libdfs empties the file first and then removes the
    /// name, whatever has it by then. A file that another client moves in
    /// between is empty under its new name. The removal returns `ENOENT`, or
    /// `Ok` after it has removed the name of an entry that came in its place,
    /// even of a directory with entries, which no path leads to then. An error
    /// of the servers between the two steps leaves the file empty under its
    /// name.
    ///
    /// On every mount libdfs looks the name up once more to remove it, and does
    /// not know what the call has found before. An empty directory that takes
    /// the place of the file at that moment is removed.
    ///
    /// When another client removes the file during the call and creates it
    /// anew, a call without DTX can remove the new one. It tries this with four
    /// files at most. When it then finds yet another one, it fails with `EAGAIN`.
    ///
    /// `dfs_osetattr` writes to the metadata of the pool. In a pool without free
    /// space for it the file is removed without the check, because a removal is
    /// what makes room. If a replacing `rename` left its name, the file is then
    /// emptied, the name stays, and the call returns [`Error::Unsupported`] all
    /// the same. The error does not tell whether the file still has its
    /// content: read it before you rely on either.
    ///
    /// [`Error::MissingSymbol`] on a writable mount without DTX when the library
    /// lacks `dfs_osetattr`, `dfs_lookup_rel` or `dfs_obj2id`, which every release
    /// of DAOS 2.6 and 2.8 has.
    ///
    /// A file that has lost a part of its data together with a target of the
    /// pool can in general be removed, although [`metadata`](Dfs::metadata) fails
    /// for it.
    ///
    /// See [`Dfs`] for what other clients must not do during the call, and for
    /// errors after a removal that is complete.
    pub fn remove_file(&self, path: &str) -> Result<()> {
        self.remove_impl(path, Expect::File, false)
    }

    /// Remove an empty directory. `ENOTDIR` for a file, `ENOTEMPTY` when not
    /// empty. An entry that another client creates in it during the call can
    /// be lost, see [`Dfs`]. So can a file that takes the place of the
    /// directory just before the removal: libdfs looks the name up once more
    /// and removes a file as well. Without DTX it can even be a directory with
    /// entries that loses its name, as at
    /// [`remove_file`](Dfs::remove_file). [`Error::Unsupported`] on a mount without
    /// DTX for an empty directory whose name a replacing
    /// [`rename_dir`](Dfs::rename_dir) left, see
    /// [`remove_file`](Dfs::remove_file).
    pub fn remove_dir(&self, path: &str) -> Result<()> {
        self.remove_impl(path, Expect::Dir, false)
    }

    /// Remove a directory and everything below it. `ENOTDIR` for a file.
    ///
    /// With DTX on DAOS 2.8 this is one `dfs_remove` with force. Elsewhere
    /// the crate lists the directories and removes the entries one by one: on
    /// a mount without DTX to make the check of
    /// [`remove_file`](Dfs::remove_file) for each file, and on DAOS 2.6
    /// because the recursion of libdfs before 2.6.5 passes over entries,
    /// whose data then takes up space in the pool under no name. It takes
    /// more requests for each entry.
    ///
    /// An error ends the call. Where the entries are removed one by one, what was
    /// removed until then stays removed, and entries that other clients remove
    /// meanwhile are passed over. A directory that still has entries after four
    /// listings is `ENOTEMPTY`. One that is found below itself, which a failed
    /// [`rename`](Dfs::rename) without DTX can leave, is `ELOOP`. With DTX on DAOS
    /// 2.8 libdfs does not notice such a directory, and the process can run out of
    /// stack.
    ///
    /// An error can also follow a removal that is complete, when libdfs cannot
    /// close its transaction or a handle, as for every removal. Look at what has
    /// the name before you repeat the call: it can be something new.
    /// [`Error::Closed`] when the mount is closed meanwhile.
    ///
    /// [`Error::Unsupported`] when an entry can only be removed through a mount
    /// with DTX. A directory has lost its entries by then. The error says nothing
    /// about the content of a file, see [`remove_file`](Dfs::remove_file).
    ///
    /// Other clients must leave the tree and the directories above it alone
    /// during the call. What another client puts into the tree, or in place of an
    /// entry between the look and the removal, can be removed. This is also true
    /// for `path` itself: for a file that takes its place just before the removal,
    /// and with DTX on DAOS 2.8 for a whole tree.
    ///
    /// Where the entries are removed one by one, the call reads up to 1024 names at
    /// a time. Before it uses them, it checks that the directories from `path`
    /// down are still in place. When `path` itself is not, the call fails
    /// with `ENOTDIR` or `ENOENT`. For one further down it goes on with the
    /// directory above. It can miss a move that comes later, and then removes
    /// entries from the directory at its new place, also new ones. It does not
    /// notice when a directory above `path` is moved.
    pub fn remove_dir_all(&self, path: &str) -> Result<()> {
        self.remove_impl(path, Expect::Dir, true)
    }

    /// Remove a file as [`remove_file`](Dfs::remove_file), or a directory
    /// with everything below it as [`remove_dir_all`](Dfs::remove_dir_all).
    /// Refuses the container root with `EBUSY`. A `/` at the end of `path` makes
    /// no difference: it does not keep a file from being removed.
    pub fn remove_all(&self, path: &str) -> Result<()> {
        self.remove_impl(path, Expect::Any, true)
    }

    fn remove_impl(&self, path: &str, expect: Expect, force: bool) -> Result<()> {
        self.mount.stamp.check()?;
        let p = path::normalize(path)?;
        if expect == Expect::File {
            path::reject_dir_syntax(path, &p)?;
        }
        if p == "/" {
            return Err(Error::dfs("dfs_remove", libc::EBUSY, p));
        }
        let mount = &self.mount;
        let op = mount.enter()?;
        // One `dfs_remove` does what is asked, or refuses a read-only mount.
        let simple = mount.read_only
            || mount.effective == EffectiveConsistency::Dtx
                && op.backend().line() == sys::Line::V28;
        // `remove_all` names the same operation for a missing entry whichever
        // request finds it out. The lookup of a missing directory above the
        // entry has another name and keeps it.
        let missing = |e: Error| match e {
            Error::Dfs {
                op: "dfs_lookup_rel" | "dfs_stat",
                errno: libc::ENOENT,
                ..
            } if expect == Expect::Any => Error::dfs("dfs_remove", libc::ENOENT, p.as_str()),
            e => e,
        };
        // The parent stays the same to the end: a moment later the path can
        // lead to another directory, with another entry of this name.
        let (dir, name) = mount.parent_now(&op, &p)?;
        let parent = parent_ptr(dir.as_ref());
        // Handles of what goes away, before the removal and after it: another
        // thread of this mount may cache one meanwhile, and a removal that
        // fails may have removed directories below `p`.
        let evict = || {
            if !mount.read_only {
                mount.evict(&p);
            }
        };
        if simple && expect == Expect::Any {
            evict();
            let r = remove_entry(&op, parent, &name, force, &p);
            evict();
            return r.map_err(missing);
        }
        let (kind, released) = entry_kind(mount, &op, parent, &name, &p).map_err(missing)?;
        let is_dir = kind == FileType::Dir;
        match expect {
            Expect::File if is_dir => return Err(Error::dfs("dfs_remove", libc::EISDIR, p)),
            Expect::Dir if !is_dir => return Err(Error::dfs("dfs_remove", libc::ENOTDIR, p)),
            _ => released?,
        }
        let one_by_one = is_dir && force && !simple;
        let checked = conditional(mount);
        // Every function the call will use, before the first change.
        let needed = [
            (one_by_one || checked, "dfs_lookup_rel"),
            (one_by_one || checked, "dfs_obj2id"),
            (checked && (one_by_one || !is_dir), "dfs_osetattr"),
        ];
        for (used, name) in needed {
            if let Some(e) = op.backend().lacks(name).filter(|_| used) {
                return Err(e);
            }
        }
        evict();
        let r = if one_by_one || checked {
            self.remove_known(op, dir, name, is_dir, one_by_one, &p)
        } else {
            // Without force where the recursion of libdfs is not to be used:
            // another client may have just put a directory in place of the
            // file.
            remove_entry(&op, parent, &name, force && simple, &p)
        };
        evict();
        r.map_err(missing)
    }

    /// Open and check the entry `name` of `dir` (`None`: the root), whose type
    /// was `is_dir`, and remove it by its name in the same directory; with
    /// `one_by_one` a directory with everything below it.
    fn remove_known(
        &self,
        op: Op<'_>,
        dir: Option<Arc<DirHandle>>,
        name: CString,
        is_dir: bool,
        one_by_one: bool,
        p: &str,
    ) -> Result<()> {
        let mount = &self.mount;
        let parent = parent_ptr(dir.as_ref());
        let (obj, mode) = open_entry(mount, &op, parent, &name, p)?;
        // Another client may have just put something else there.
        let now_dir = mode & sys::S_IFMT == sys::S_IFDIR;
        if now_dir != is_dir {
            let errno = if now_dir { libc::EISDIR } else { libc::ENOTDIR };
            let refused = Err(Error::dfs("dfs_remove", errno, p));
            return then_released(refused, release(&op, obj, p));
        }
        if !one_by_one {
            let entry = (obj, mode);
            return Ok(remove_opened(
                mount,
                &op,
                entry,
                parent,
                &name,
                p,
                MAX_ATTEMPTS,
            )?);
        }
        let top = self.level(&op, mount.adopt_dir(obj), name, p.to_string())?;
        drop(op);
        self.remove_tree(top, dir)
    }

    fn level(
        &self,
        op: &Op<'_>,
        dir: Arc<DirHandle>,
        name: CString,
        path: String,
    ) -> Result<Level> {
        Ok(Level {
            id: object_id(op, dir.obj, &path)?,
            listing: ReadDir::new(self.mount.clone(), Arc::clone(&dir), path.clone()),
            dir,
            name,
            path,
            listings: 1,
            taken: HashSet::new(),
        })
    }

    /// Look for each of `levels` in the one above it, and for the first in `dir`.
    /// The first one that is not there any more ends with all below it. `true`
    /// when all are there, with the result of the release for the last look. The
    /// top has no other to go on with: its error is returned.
    fn end_moved(
        &self,
        levels: &mut Vec<Level>,
        dir: Option<&Arc<DirHandle>>,
    ) -> Result<(bool, Result<()>)> {
        let mount = &self.mount;
        let op = mount.enter()?;
        let mut above = dir;
        let mut there = 0;
        let mut last = Ok(());
        for level in levels.iter() {
            std::mem::replace(&mut last, Ok(()))?;
            match still_there(mount, &op, level, parent_ptr(above)) {
                Ok(released) => last = released,
                Err(f) if there > 0 && changed_meanwhile(&f.error) => {
                    f.passed_over()?;
                    break;
                }
                Err(f) => return Err(f.error),
            }
            above = Some(&level.dir);
            there += 1;
        }
        drop(op);
        let all = there == levels.len();
        while levels.len() > there {
            self.end_level(levels.pop().expect("more than `there`"))?;
        }
        Ok((all, last))
    }

    fn end_level(&self, level: Level) -> Result<()> {
        drop(level.listing);
        // Here and not by the drop of the handle, which reports nothing.
        self.mount.release_slot(level.dir.slot)
    }

    /// Remove the directory `top`, which is in `dir` (`None`: the root), with
    /// everything below it, one entry at a time and the entries of a directory
    /// before it. Each step enters the mount on its own. The path is not looked
    /// up again.
    fn remove_tree(&self, top: Level, dir: Option<Arc<DirHandle>>) -> Result<()> {
        let mount = &self.mount;
        let gone = |e: &Error| e.raw_os_error() == Some(libc::ENOENT);
        let mut levels = vec![top];
        while let Some(level) = levels.last_mut() {
            let asks = level.listing.asks_next();
            if let Some(entry) = level.listing.next() {
                let entry = entry?;
                if asks {
                    level.taken.clear();
                }
                // A directory that another client has moved away can give
                // names that never belonged to the tree. This finds a move that
                // came before the names were read, unless more moves follow. It
                // does not find a later one before the next names are read: a
                // look for each entry would not close the gap either.
                if asks {
                    let (all, released) = self.end_moved(&mut levels, dir.as_ref())?;
                    released?;
                    if !all {
                        continue;
                    }
                }
                let level = levels.last_mut().expect("none has ended");
                let path = entry.path();
                let name = CString::new(entry.file_name().as_bytes())
                    .map_err(|_| Error::InvalidArgument("the entry name contains a NUL byte"))?;
                // One request can bring a name twice when the directory has an
                // erasure-code class. It can lead to something new by now, which
                // is left to the next request and its look at the directories.
                if !level.taken.insert(name.clone()) {
                    continue;
                }
                let op = mount.enter()?;
                let parent = level.dir.obj.0;
                let (obj, mode) = match open_entry(mount, &op, parent, &name, &path) {
                    Ok(found) => found,
                    // Removed by another client, or listed again.
                    Err(e) if gone(&e) => continue,
                    Err(e) => return Err(e),
                };
                if mode & sys::S_IFMT == sys::S_IFDIR {
                    let below = self.level(&op, mount.adopt_dir(obj), name, path)?;
                    drop(op);
                    let met = levels.iter().any(|l| l.id == below.id);
                    levels.push(below);
                    // A failed move without DTX can leave a directory below
                    // itself, and the way down would have no end. It can also
                    // have come here by a move since the last look.
                    if met {
                        let (all, released) = self.end_moved(&mut levels, dir.as_ref())?;
                        if all {
                            let below = levels.pop().expect("just added");
                            return Err(Error::dfs("dfs_remove", libc::ELOOP, below.path));
                        }
                        released?;
                    }
                    continue;
                }
                // What another client has put in the place of the entry is left
                // to the next listing, with a new look at the directories.
                match remove_opened(mount, &op, (obj, mode), parent, &name, &path, 1) {
                    Ok(()) => {}
                    Err(f) if changed_meanwhile(&f.error) => f.passed_over()?,
                    Err(f) => return Err(f.error),
                }
                continue;
            }
            // The listing has ended: the directory should be empty now.
            let op = mount.enter()?;
            let above = levels.len().checked_sub(2).map(|i| &levels[i]);
            let level = levels.last().expect("the loop runs on a level");
            let parent = parent_ptr(above.map(|l| &l.dir).or(dir.as_ref()));
            let removed = remove_emptied(mount, &op, level, parent);
            let first = above.is_none();
            drop(op);
            let level = levels.last_mut().expect("as above");
            match removed {
                Ok(()) => {}
                Err(f) if !first && changed_meanwhile(&f.error) => f.passed_over()?,
                // Entries that came meanwhile.
                Err(f)
                    if f.error.raw_os_error() == Some(libc::ENOTEMPTY)
                        && level.listings < MAX_LISTINGS =>
                {
                    f.passed_over()?;
                    level.listings += 1;
                    level.listing =
                        ReadDir::new(mount.clone(), Arc::clone(&level.dir), level.path.clone());
                    continue;
                }
                Err(f) => return Err(f.error),
            }
            self.end_level(levels.pop().expect("as above"))?;
        }
        Ok(())
    }
}

#[cfg(all(test, feature = "mock"))]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::dfs::{ConnectOptions, Consistency, OpenOptions};
    use crate::mock::MemDfs;
    use crate::sys::Line;

    /// One container mounted without and with DTX, and read-only.
    fn mounts(line: Line) -> (Arc<MemDfs>, Dfs, Dfs, Dfs) {
        mounts_caching(line, 1024)
    }

    /// As `mounts`, with room for `cached` directory handles in each mount.
    /// A cached handle keeps the object of a directory that another mount
    /// removed.
    fn mounts_caching(line: Line, cached: usize) -> (Arc<MemDfs>, Dfs, Dfs, Dfs) {
        let mem = Arc::new(MemDfs::new());
        mem.set_line(line);
        let options = ConnectOptions::new("mock", "mock").dir_cache_capacity(cached);
        let plain = Dfs::connect_mock_with(mem.clone(), &options).unwrap();
        let balanced = options.clone().consistency(Consistency::Balanced);
        let dtx = Dfs::connect_mock_with(mem.clone(), &balanced).unwrap();
        let ro = Dfs::connect_mock_with(mem.clone(), &options.read_only(true)).unwrap();
        assert_eq!(plain.effective_consistency(), EffectiveConsistency::NoDtx);
        assert_eq!(dtx.effective_consistency(), EffectiveConsistency::Dtx);
        (mem, plain, dtx, ro)
    }

    /// A file at `path` whose name a replacing move left.
    fn replaced_file(dtx: &Dfs, path: &str, data: &[u8]) {
        dtx.write(path, b"old").unwrap();
        dtx.write("/staged", data).unwrap();
        dtx.rename("/staged", path).unwrap();
    }

    /// A directory at `path` with the file `in`, left by a replacing move.
    fn replaced_dir(dtx: &Dfs, path: &str) {
        dtx.create_dir_all(path).unwrap();
        dtx.write("/staged.d/in", b"inside").unwrap();
        dtx.rename_dir("/staged.d", path).unwrap();
    }

    fn unsupported(r: Result<()>) {
        assert!(matches!(r, Err(Error::Unsupported { .. })), "{r:?}");
    }

    fn errno<T: std::fmt::Debug>(r: Result<T>, op: &str) -> i32 {
        match r {
            Err(Error::Dfs { op: got, errno, .. }) if got == op => errno,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn creating_calls_keep_what_a_replace_left() {
        let (mem, plain, dtx, _ro) = mounts(Line::V28);
        for (i, dfs) in [&plain, &dtx].into_iter().enumerate() {
            let (f, d) = (format!("/f{i}"), format!("/d{i}"));
            replaced_file(&dtx, &f, b"content");
            replaced_dir(&dtx, &d);
            let objects = mem.stored().0;
            let opened = dfs
                .open_with(&f, OpenOptions::new().read(true).write(true).create(true))
                .unwrap();
            assert_eq!(opened.size().unwrap(), 7);
            opened.close().unwrap();
            let new = dfs.open_with(&f, OpenOptions::new().write(true).create_new(true));
            assert_eq!(errno(new.map(drop), "dfs_open"), libc::EEXIST);
            assert_eq!(errno(dfs.create_dir(&f), "dfs_mkdir"), libc::EEXIST);
            assert_eq!(errno(dfs.create_dir_all(&f), "dfs_mkdir"), libc::EEXIST);
            assert_eq!(errno(dfs.create_dir(&d), "dfs_mkdir"), libc::EEXIST);
            dfs.create_dir_all(&d).unwrap();
            assert_eq!(dfs.read(&f).unwrap(), b"content");
            assert_eq!(dfs.read(&format!("{d}/in")).unwrap(), b"inside");
            // A write replaces the content of the same object.
            dfs.write(&f, b"new").unwrap();
            assert_eq!(dfs.read(&f).unwrap(), b"new");
            assert_eq!(mem.stored().0, objects, "no object was added or left");
        }
    }

    #[test]
    fn creating_costs_one_request_more_only_for_a_new_entry() {
        let (mem, plain, _dtx, _ro) = mounts(Line::V28);
        let calls = || ["dfs_open", "dfs_lookup_rel", "dfs_mkdir"].map(|op| mem.calls(op));
        let cost = |f: &dyn Fn()| {
            let before = calls();
            f();
            let after = calls();
            [0, 1, 2].map(|i| after[i] - before[i])
        };
        assert_eq!(cost(&|| plain.write("/f", b"1").unwrap()), [1, 1, 0]);
        assert_eq!(cost(&|| plain.write("/f", b"2").unwrap()), [1, 1, 0]);
        let plainly = || {
            let mut o = OpenOptions::new();
            plain.open_with("/h", o.write(true).create(true)).unwrap()
        };
        assert_eq!(cost(&|| drop(plainly())), [2, 0, 0]);
        assert_eq!(cost(&|| drop(plainly())), [1, 0, 0]);
        let new = || {
            let mut o = OpenOptions::new();
            plain.open_with("/g", o.write(true).create_new(true))
        };
        assert_eq!(cost(&|| drop(new().unwrap())), [1, 1, 0]);
        assert_eq!(cost(&|| assert!(new().is_err())), [0, 1, 0]);
        assert_eq!(cost(&|| plain.create_dir("/d").unwrap()), [0, 1, 1]);
        assert_eq!(cost(&|| plain.create_dir_all("/d").unwrap()), [0, 2, 0]);
    }

    #[test]
    fn an_existing_file_opens_with_a_class_that_cannot_be_placed() {
        let (_mem, plain, _dtx, _ro) = mounts(Line::V28);
        plain.write("/f", b"kept").unwrap();
        let mut o = OpenOptions::new();
        // Sixteen data cells and two of parity need more than the 8 targets.
        o.write(true)
            .create(true)
            .object_class(crate::ObjectClass::EC_16P2G1.id());
        plain.open_with("/f", &o).unwrap();
        assert_eq!(plain.read("/f").unwrap(), b"kept");
        assert_eq!(errno(plain.open_with("/g", &o), "dfs_open"), libc::EINVAL);
    }

    #[test]
    fn removal_and_move_without_dtx_refuse_what_a_replace_left() {
        let (mem, plain, dtx, _ro) = mounts_caching(Line::V28, 0);
        replaced_file(&dtx, "/f", b"content");
        replaced_dir(&dtx, "/d");
        dtx.create_dir("/empty").unwrap();
        dtx.create_dir("/moved").unwrap();
        dtx.rename_dir("/moved", "/empty").unwrap();
        let removals = mem.calls("dfs_remove");
        unsupported(plain.remove_file("/f"));
        unsupported(plain.remove_all("/f"));
        unsupported(plain.rename("/f", "/g"));
        assert_eq!(mem.calls("dfs_remove"), removals);
        assert_eq!(plain.read("/f").unwrap(), b"content");
        assert!(!plain.exists("/g").unwrap());
        unsupported(plain.remove_dir("/empty"));
        unsupported(plain.remove_dir_all("/empty"));
        assert_eq!(errno(plain.remove_dir("/d"), "dfs_remove"), libc::ENOTEMPTY);
        // The entries below go, the directory itself stays.
        unsupported(plain.remove_dir_all("/d"));
        assert_eq!(plain.read_dir("/d").unwrap().count(), 0);
        for gone in ["/f", "/d", "/empty"] {
            dtx.remove_all(gone).unwrap();
            assert!(!plain.exists(gone).unwrap());
        }
        // A name that was removed and entered anew is an ordinary one.
        plain.write("/f", b"again").unwrap();
        plain.rename("/f", "/g").unwrap();
        plain.remove_file("/g").unwrap();
        assert_eq!(mem.stored(), (1, 0));
    }

    #[test]
    fn a_tree_with_a_replaced_file_keeps_that_file() {
        let (mem, plain, dtx, _ro) = mounts_caching(Line::V28, 0);
        dtx.write("/t/a/x", b"x").unwrap();
        dtx.create_dir("/t/b").unwrap();
        replaced_file(&dtx, "/t/b/kept", b"content");
        unsupported(plain.remove_dir_all("/t"));
        assert_eq!(plain.read("/t/b/kept").unwrap(), b"content");
        dtx.remove_dir_all("/t").unwrap();
        assert_eq!(mem.stored(), (1, 0));
    }

    #[test]
    fn recursive_removal_leaves_no_object() {
        for line in [Line::V28, Line::V26, Line::Other] {
            let (mem, plain, dtx, _ro) = mounts(line);
            for dfs in [&plain, &dtx] {
                for i in 0..40 {
                    dfs.write(&format!("/t/d{}/file{i}", i % 3), &[1; 100])
                        .unwrap();
                }
                dfs.create_dir_all("/t/deep/er/still").unwrap();
                dfs.write("/kept", b"kept").unwrap();
                mem.symlink(dfs, "/t/link", "/kept");
                mem.symlink(dfs, "/t/dangling", "nowhere");
                let open = mem.open_objects();
                let removals = mem.calls("dfs_remove");
                dfs.remove_dir_all("/t").unwrap();
                let one =
                    line == Line::V28 && dfs.effective_consistency() == EffectiveConsistency::Dtx;
                let removals = mem.calls("dfs_remove") - removals;
                // 40 files, 7 directories, 2 links.
                assert_eq!(removals, if one { 1 } else { 49 }, "{line:?}");
                assert!(!dfs.exists("/t").unwrap());
                assert_eq!(
                    dfs.read("/kept").unwrap(),
                    b"kept",
                    "links are not followed"
                );
                dfs.remove_all("/kept").unwrap();
                assert!(mem.open_objects() <= open);
                assert_eq!(mem.stored(), (1, 0), "{line:?}");
            }
        }
    }

    #[test]
    fn recursive_removal_beside_other_clients() {
        let (mem, plain, _dtx, _ro) = mounts(Line::V28);
        // An entry that is gone when it is looked up, after two lookups of the
        // directory and one more behind the listing.
        plain.write("/t/a", b"a").unwrap();
        mem.fail_nth("dfs_lookup_rel", 3, libc::ENOENT, 1);
        let checks = mem.calls("dfs_osetattr");
        let listings = mem.calls("dfs_iterate");
        plain.remove_dir_all("/t").unwrap();
        assert!(!plain.exists("/t").unwrap());
        // The directory was listed again as it still had the entry.
        assert!(mem.calls("dfs_iterate") >= listings + 2);
        assert_eq!(mem.calls("dfs_osetattr"), checks + 1);
        // Entries keep coming.
        plain.create_dir("/t").unwrap();
        mem.fail_nth("dfs_remove", 0, libc::ENOTEMPTY, MAX_LISTINGS);
        let e = plain.remove_dir_all("/t");
        assert_eq!(errno(e, "dfs_remove"), libc::ENOTEMPTY);
        plain.remove_dir_all("/t").unwrap();
        // Another error ends the call; it can be repeated.
        plain.write("/t/d/a", b"a").unwrap();
        mem.fail_next("dfs_osetattr", libc::EIO);
        assert_eq!(errno(plain.remove_dir_all("/t"), "dfs_osetattr"), libc::EIO);
        assert_eq!(plain.read("/t/d/a").unwrap(), b"a");
        plain.remove_dir_all("/t").unwrap();
        assert_eq!(
            errno(plain.remove_dir_all("/t"), "dfs_lookup_rel"),
            libc::ENOENT
        );
        assert_eq!(errno(plain.remove_all("/t"), "dfs_remove"), libc::ENOENT);
    }

    /// A replace between the two steps of the check is noticed: the handle
    /// is of the old object.
    #[test]
    fn a_replace_during_the_check_is_noticed() {
        let (mem, plain, dtx, _ro) = mounts(Line::V28);
        plain.write("/f", b"old").unwrap();
        let paused = mem.pause_next("dfs_osetattr");
        std::thread::scope(|s| {
            let removal = s.spawn(|| plain.remove_file("/f"));
            assert!(paused.wait_entered(Duration::from_secs(10)));
            replaced_file(&dtx, "/f", b"new");
            drop(paused);
            unsupported(removal.join().unwrap());
        });
        assert_eq!(dtx.read("/f").unwrap(), b"new");
    }

    /// Another client puts a directory in place of the file after it was
    /// looked at.
    #[test]
    fn a_directory_that_took_the_place_of_the_file_stays() {
        let (mem, plain, dtx, _ro) = mounts(Line::V28);
        plain.write("/f", b"file").unwrap();
        let first = mem.pause_next("dfs_lookup_rel");
        std::thread::scope(|s| {
            let removal = s.spawn(|| plain.remove_file("/f"));
            assert!(first.wait_entered(Duration::from_secs(10)));
            let second = mem.pause_next("dfs_lookup_rel");
            drop(first);
            assert!(second.wait_entered(Duration::from_secs(10)));
            dtx.remove_file("/f").unwrap();
            dtx.create_dir("/f").unwrap();
            drop(second);
            let e = removal.join().unwrap();
            assert_eq!(errno(e, "dfs_remove"), libc::EISDIR);
        });
        assert!(dtx.metadata("/f").unwrap().is_dir());
    }

    /// Another client puts a file in place of the directory after it was
    /// looked at.
    #[test]
    fn a_file_that_took_the_place_of_the_directory_stays() {
        let (mem, plain, dtx, _ro) = mounts(Line::V28);
        plain.create_dir("/t").unwrap();
        for removal in [Dfs::remove_dir, Dfs::remove_dir_all] {
            let first = mem.pause_next("dfs_lookup_rel");
            std::thread::scope(|s| {
                let removal = s.spawn(|| removal(&plain, "/t"));
                assert!(first.wait_entered(Duration::from_secs(10)));
                let second = mem.pause_next("dfs_lookup_rel");
                drop(first);
                assert!(second.wait_entered(Duration::from_secs(10)));
                dtx.remove_dir("/t").unwrap();
                dtx.write("/t", b"file").unwrap();
                drop(second);
                let e = removal.join().unwrap();
                assert_eq!(errno(e, "dfs_remove"), libc::ENOTDIR);
            });
            assert_eq!(dtx.read("/t").unwrap(), b"file");
            dtx.remove_file("/t").unwrap();
            dtx.create_dir("/t").unwrap();
        }
    }

    /// `ENOENT` from a conditional request, while another client puts `with` in
    /// the place of `/f`.
    fn replaced_during(
        mem: &MemDfs,
        request: &str,
        call: impl FnOnce() -> Result<()> + Send,
        with: impl FnOnce(),
    ) -> Result<()> {
        let paused = mem.pause_failing(request, libc::ENOENT);
        std::thread::scope(|s| {
            let call = s.spawn(call);
            assert!(paused.wait_entered(Duration::from_secs(10)));
            with();
            drop(paused);
            call.join().unwrap()
        })
    }

    /// Clients without DTX that remove and create the same name: that is not
    /// a name left by a replace. What is there by then is removed or moved.
    #[test]
    fn an_entry_that_was_made_anew_is_not_refused() {
        let (mem, plain, _dtx, _ro) = mounts_caching(Line::V28, 0);
        let open = mem.open_objects();
        let anew = || {
            plain.remove_all("/f").unwrap();
            plain.write("/f", b"new").unwrap();
        };
        for removal in [Dfs::remove_file, Dfs::remove_all] {
            for request in ["dfs_osetattr", "dfs_remove"] {
                plain.write("/f", b"old").unwrap();
                replaced_during(&mem, request, || removal(&plain, "/f"), anew).unwrap();
                assert!(!plain.exists("/f").unwrap());
            }
        }
        plain.write("/f", b"old").unwrap();
        let moved = || plain.rename("/f", "/g");
        replaced_during(&mem, "dfs_osetattr", moved, anew).unwrap();
        assert_eq!(plain.read("/g").unwrap(), b"new");
        assert!(!plain.exists("/f").unwrap());
        plain.remove_file("/g").unwrap();
        // A directory, also in a tree.
        let anew = || {
            plain.remove_dir("/d").unwrap();
            plain.create_dir("/d").unwrap();
        };
        plain.create_dir("/d").unwrap();
        replaced_during(&mem, "dfs_remove", || plain.remove_dir("/d"), anew).unwrap();
        plain.create_dir("/d").unwrap();
        let e = replaced_during(&mem, "dfs_remove", || plain.remove_dir_all("/d"), anew);
        assert_eq!(errno(e, "dfs_remove"), libc::ENOENT);
        plain.remove_dir("/d").unwrap();
        // A directory in place of a file of a tree is emptied as well.
        plain.write("/t/a", b"old").unwrap();
        let below = || {
            plain.remove_file("/t/a").unwrap();
            plain.write("/t/a/b/c", b"new").unwrap();
        };
        replaced_during(&mem, "dfs_osetattr", || plain.remove_dir_all("/t"), below).unwrap();
        assert!(!plain.exists("/t").unwrap());
        assert_eq!(mem.stored(), (1, 0));
        assert_eq!(mem.open_objects(), open);
    }

    /// The same, but nothing is there, or something of another type, or
    /// there is no end to it.
    #[test]
    fn an_entry_that_is_gone_is_told_from_one_that_is_not_seen() {
        let (mem, plain, dtx, _ro) = mounts_caching(Line::V28, 0);
        let remove = || plain.remove_file("/f");
        let moved = || plain.rename("/f", "/g");
        for request in ["dfs_osetattr", "dfs_remove"] {
            plain.write("/f", b"old").unwrap();
            let e = replaced_during(&mem, request, remove, || dtx.remove_file("/f").unwrap());
            assert_eq!(errno(e, "dfs_remove"), libc::ENOENT);
            plain.write("/f", b"old").unwrap();
            let e = replaced_during(&mem, request, remove, || {
                dtx.remove_file("/f").unwrap();
                dtx.create_dir("/f").unwrap();
            });
            assert_eq!(errno(e, "dfs_remove"), libc::EISDIR);
            dtx.remove_dir("/f").unwrap();
            // The entry is still the one that the call has found.
            plain.write("/f", b"old").unwrap();
            let same = replaced_during(&mem, request, remove, || {});
            if request == "dfs_osetattr" {
                unsupported(same);
            } else {
                // The look has seen it, so the call begins again.
                same.unwrap();
                assert!(!plain.exists("/f").unwrap());
            }
        }
        plain.write("/f", b"old").unwrap();
        let e = replaced_during(&mem, "dfs_osetattr", moved, || {
            dtx.remove_file("/f").unwrap()
        });
        assert_eq!(errno(e, "rename"), libc::ENOENT);
        plain.write("/f", b"old").unwrap();
        unsupported(replaced_during(&mem, "dfs_osetattr", moved, || {}));
        plain.create_dir("/d").unwrap();
        let e = replaced_during(
            &mem,
            "dfs_remove",
            || plain.remove_dir("/d"),
            || {
                dtx.remove_dir("/d").unwrap();
                dtx.write("/d", b"file").unwrap();
            },
        );
        assert_eq!(errno(e, "dfs_remove"), libc::ENOTDIR);
        assert_eq!(dtx.read("/d").unwrap(), b"file");
        // A new file each time.
        for call in [&remove as &(dyn Fn() -> Result<()> + Sync), &moved] {
            let open = mem.open_objects();
            let mut pauses: Vec<_> = (0..MAX_ATTEMPTS)
                .map(|_| mem.pause_failing("dfs_osetattr", libc::ENOENT))
                .collect();
            std::thread::scope(|s| {
                let call = s.spawn(call);
                for paused in pauses.drain(..) {
                    assert!(paused.wait_entered(Duration::from_secs(10)));
                    dtx.remove_file("/f").unwrap();
                    dtx.write("/f", b"new").unwrap();
                    drop(paused);
                }
                let e = call.join().unwrap().unwrap_err();
                assert_eq!(e.raw_os_error(), Some(libc::EAGAIN));
            });
            assert_eq!(plain.read("/f").unwrap(), b"new");
            assert_eq!(mem.open_objects(), open);
        }
    }

    /// An entry that has changed before the conditional request is looked at
    /// again. That it is the same one by then says nothing about the request.
    #[test]
    fn an_entry_that_changes_during_the_look_is_looked_at_again() {
        let (mem, plain, _dtx, _ro) = mounts_caching(Line::V28, 0);
        plain.write("/f", b"data").unwrap();
        let moved = || plain.rename("/f", "/g");
        let removed = || plain.remove_file("/g");
        let calls: [&(dyn Fn() -> Result<()> + Sync); 2] = [&moved, &removed];
        for call in calls {
            let before = ["dfs_ostat", "dfs_osetattr"].map(|f| mem.calls(f));
            replaced_during(&mem, "dfs_ostat", call, || {}).unwrap();
            let after = ["dfs_ostat", "dfs_osetattr"].map(|f| mem.calls(f));
            // Two looks. The first has not come to the second request.
            assert_eq!([after[0] - before[0], after[1] - before[1]], [2, 1]);
        }
        assert_eq!(mem.stored(), (1, 0));
        // So is one that is gone at the removal, and what is found then counts.
        plain.write("/f", b"data").unwrap();
        let remove = || plain.remove_file("/f");
        let e = replaced_during(&mem, "dfs_remove", remove, || {
            mem.fail_next("dfs_osetattr", libc::EIO)
        });
        assert_eq!(errno(e, "dfs_osetattr"), libc::EIO);
        assert_eq!(plain.read("/f").unwrap(), b"data");
    }

    /// A handle that cannot be released does not hide what went wrong before.
    #[test]
    fn a_failed_release_does_not_hide_the_refusal() {
        let (mem, plain, dtx, _ro) = mounts_caching(Line::V28, 0);
        let remove = || plain.remove_file("/f");
        plain.write("/f", b"old").unwrap();
        // The first one belongs to the look.
        unsupported(replaced_during(&mem, "dfs_osetattr", remove, || {
            mem.fail_nth("dfs_release", 1, libc::EIO, 1)
        }));
        let e = replaced_during(&mem, "dfs_remove", remove, || {
            dtx.remove_file("/f").unwrap();
            dtx.create_dir("/f").unwrap();
            mem.fail_next("dfs_release", libc::EIO);
        });
        assert_eq!(errno(e, "dfs_remove"), libc::EISDIR);
        // The type that the first look has found.
        plain.write("/g", b"file").unwrap();
        for (call, path, expected) in [
            (Dfs::remove_file as fn(&Dfs, &str) -> _, "/f", libc::EISDIR),
            (Dfs::remove_dir, "/g", libc::ENOTDIR),
            (Dfs::remove_dir_all, "/g", libc::ENOTDIR),
        ] {
            mem.fail_next("dfs_release", libc::EIO);
            assert_eq!(errno(call(&plain, path), "dfs_remove"), expected);
        }
        // Each of the five has met the handle that could not be released.
        let failed = mem.log_of("dfs_release");
        let failed = failed.iter().filter(|c| c.returned == Some(libc::EIO));
        assert_eq!(failed.count(), 5);
        // Nothing else went wrong.
        mem.fail_next("dfs_release", libc::EIO);
        assert_eq!(errno(plain.remove_dir("/f"), "dfs_release"), libc::EIO);
        assert!(plain.exists("/f").unwrap());
    }

    /// The tree is moved away while a file in it is looked at, and the name of
    /// the file is used again there.
    #[test]
    fn a_new_file_in_a_directory_that_was_moved_stays() {
        for (line, twice) in [(Line::V26, false), (Line::V28, false), (Line::V28, true)] {
            let (mem, plain, dtx, _ro) = mounts_caching(line, 0);
            // Every name comes twice, as from an erasure-coded directory.
            mem.list_names_twice(twice);
            for moved in ["/t", "/t/a"] {
                plain.write("/t/a/f", b"old").unwrap();
                let look = mem.pause_next("dfs_ostat");
                let removed = std::thread::scope(|s| {
                    let removal = s.spawn(|| plain.remove_dir_all("/t"));
                    assert!(look.wait_entered(Duration::from_secs(10)));
                    dtx.rename_dir(moved, "/keep").unwrap();
                    let file = "/t/a/f".replacen(moved, "/keep", 1);
                    dtx.remove_file(&file).unwrap();
                    dtx.write(&file, b"new").unwrap();
                    drop(look);
                    let removed = removal.join().unwrap();
                    assert_eq!(dtx.read(&file).unwrap(), b"new", "{moved} {twice}");
                    removed
                });
                match moved {
                    "/t" => assert_eq!(errno(removed, "dfs_remove"), libc::ENOENT),
                    _ => removed.unwrap(),
                }
                assert!(!dtx.exists("/t").unwrap());
                dtx.remove_all("/keep").unwrap();
            }
        }
    }

    /// Another client brings a directory that is being emptied under a name that
    /// the call has read in one below it. It is never below itself, also when the
    /// other client puts it back before the call looks again.
    #[test]
    fn a_directory_that_was_moved_is_not_below_itself() {
        for back in [false, true] {
            moved_below_a_name(back);
        }
    }

    fn moved_below_a_name(back: bool) {
        let (mem, plain, dtx, _ro) = mounts_caching(Line::V28, 0);
        plain.create_dir_all("/t/a/b/x").unwrap();
        let open = mem.open_objects();
        let wait = Duration::from_secs(10);
        let mut listing = mem.pause_next("dfs_iterate");
        std::thread::scope(|s| {
            let removal = s.spawn(|| plain.remove_dir_all("/t"));
            for _ in 1..3 {
                assert!(listing.wait_entered(wait));
                listing = mem.pause_next("dfs_iterate");
            }
            assert!(listing.wait_entered(wait));
            // The look at `t`, `a` and `b`, and then the lookup of `x`.
            let before = mem.rel_lookups().len();
            let names = || -> Vec<_> { mem.rel_lookups().into_iter().map(|l| l.0).collect() };
            let looks = [(); 4].map(|()| mem.pause_also("dfs_lookup_rel"));
            drop(listing);
            for (i, look) in looks.into_iter().enumerate() {
                assert!(look.wait_entered(wait));
                if i == 3 {
                    assert_eq!(names()[before..], [b"t", b"a", b"b"]);
                    let listings = mem.calls("dfs_iterate");
                    dtx.rename_dir("/t/a/b", "/t/z").unwrap();
                    dtx.remove_dir("/t/z/x").unwrap();
                    dtx.rename_dir("/t/a", "/t/z/x").unwrap();
                    if back {
                        let again = mem.pause_next("dfs_lookup_rel");
                        drop(look);
                        assert!(again.wait_entered(wait));
                        // `x` is known as `a`, and not listed again.
                        assert_eq!(names().last().unwrap(), b"x");
                        assert_eq!(mem.calls("dfs_iterate"), listings);
                        dtx.rename_dir("/t/z/x", "/t/a").unwrap();
                        dtx.rename_dir("/t/z", "/t/a/b").unwrap();
                    }
                }
            }
            removal.join().unwrap().unwrap();
        });
        assert!(!dtx.exists("/t").unwrap());
        assert_eq!(mem.open_objects(), open);
    }

    /// A move without DTX fails between its two steps, and the directory that
    /// another client has put in the place of the file is below itself then.
    #[test]
    fn a_directory_below_itself_ends_the_removal() {
        let (mem, plain, dtx, _ro) = mounts_caching(Line::V28, 0);
        plain.write("/d/a/x", b"x").unwrap();
        plain.write("/f", b"file").unwrap();
        let moving = mem.pause_next("dfs_move");
        std::thread::scope(|s| {
            let call = s.spawn(|| plain.rename("/f", "/d/a/sub"));
            assert!(moving.wait_entered(Duration::from_secs(10)));
            dtx.remove_file("/f").unwrap();
            dtx.rename_dir("/d", "/f").unwrap();
            mem.fail_move_after("insert");
            drop(moving);
            assert_eq!(errno(call.join().unwrap(), "dfs_move"), libc::EIO);
        });
        assert_eq!(plain.read("/f/a/sub/a/sub/a/x").unwrap(), b"x");
        let open = mem.open_objects();
        // Not for ever if the call does not notice it.
        mem.fail_nth("dfs_iterate", 20, libc::EIO, 1);
        let removed = plain.remove_dir_all("/f");
        assert_eq!(errno(removed, "dfs_remove"), libc::ELOOP);
        assert_eq!(mem.open_objects(), open);
        // Four releases, and three more when the directories are looked at again.
        // With the last look it is certain.
        for (passed, expected, looks) in [
            (5, ("dfs_release", libc::EIO), &["sub", "f", "a"][..]),
            (6, ("dfs_remove", libc::ELOOP), &["sub", "f", "a", "sub"]),
        ] {
            mem.fail_nth("dfs_release", passed, libc::EIO, 1);
            let removed = plain.remove_dir_all("/f");
            assert_eq!(errno(removed, expected.0), expected.1, "{passed}");
            let names: Vec<_> = mem.rel_lookups().into_iter().map(|l| l.0).collect();
            let looks: Vec<_> = looks.iter().map(|n| n.as_bytes().to_vec()).collect();
            assert!(names.ends_with(&looks), "{passed}");
        }
        assert_eq!(mem.open_objects(), open + 2);
    }

    /// The removal of a tree goes on after some failures. Then a handle that
    /// could not be released is what the caller hears of.
    #[test]
    fn a_failed_release_in_a_tree_is_not_passed_over() {
        let (mem, plain, dtx, _ro) = mounts_caching(Line::V28, 0);
        // The directory stays the same, but gets entries. One release is for
        // the first look at it. Then there are two for each listing: before
        // the removal and after it.
        for (listing, expected) in [
            (1, ("dfs_release", libc::EIO)),
            (MAX_LISTINGS, ("dfs_remove", libc::ENOTEMPTY)),
        ] {
            plain.create_dir("/t").unwrap();
            mem.fail_nth("dfs_remove", 0, libc::ENOTEMPTY, MAX_LISTINGS);
            mem.fail_nth("dfs_release", 2 * listing, libc::EIO, 1);
            let before = mem.log_of("dfs_release").len();
            let calls = || (mem.calls("dfs_iterate"), mem.calls("dfs_remove"));
            let (listings, removals) = calls();
            let e = plain.remove_dir_all("/t");
            assert_eq!(errno(e, expected.0), expected.1, "{listing}");
            let made = (calls().0 - listings, calls().1 - removals);
            assert_eq!(made, (listing.into(), listing.into()));
            // Only the handle of the directory itself is released after it.
            let released = mem.log_of("dfs_release").split_off(before);
            let released = released
                .iter()
                .filter_map(|c| Some((c.returned?, c.cookie)));
            let (released, handles): (Vec<_>, Vec<_>) = released.unzip();
            let last = 2 * listing as usize + 1;
            let mut all = vec![0; last + 1];
            all[last - 1] = libc::EIO;
            assert_eq!(released, all, "{listing}");
            let listed = mem.log_of("dfs_iterate").last().unwrap().cookie;
            assert_eq!(handles[last], listed, "{listing}");
            assert_ne!(handles[last - 1], listed, "{listing}");
            mem.clear_faults();
            plain.remove_dir("/t").unwrap();
        }
        // A file has the name of the directory below.
        plain.create_dir_all("/t/d").unwrap();
        let first = mem.pause_next("dfs_iterate");
        std::thread::scope(|s| {
            let wait = Duration::from_secs(10);
            let removal = s.spawn(|| plain.remove_dir_all("/t"));
            assert!(first.wait_entered(wait));
            let second = mem.pause_next("dfs_iterate");
            drop(first);
            assert!(second.wait_entered(wait));
            dtx.remove_dir("/t/d").unwrap();
            dtx.write("/t/d", b"file").unwrap();
            mem.fail_next("dfs_release", libc::EIO);
            drop(second);
            assert_eq!(errno(removal.join().unwrap(), "dfs_release"), libc::EIO);
        });
        // A directory has the name of the file.
        let e = replaced_during(
            &mem,
            "dfs_osetattr",
            || plain.remove_dir_all("/t"),
            || {
                dtx.remove_file("/t/d").unwrap();
                dtx.create_dir("/t/d").unwrap();
                // After the one of the file.
                mem.fail_nth("dfs_release", 1, libc::EIO, 1);
            },
        );
        assert_eq!(errno(e, "dfs_release"), libc::EIO);
        // The look at a file fails in a way that the walk passes over.
        plain.write("/t/f", b"file").unwrap();
        let look = mem.pause_failing("dfs_ostat", libc::EAGAIN);
        std::thread::scope(|s| {
            let removal = s.spawn(|| plain.remove_dir_all("/t"));
            assert!(look.wait_entered(Duration::from_secs(10)));
            mem.fail_next("dfs_release", libc::EIO);
            drop(look);
            assert_eq!(errno(removal.join().unwrap(), "dfs_release"), libc::EIO);
        });
        plain.remove_dir_all("/t").unwrap();
        assert!(!plain.exists("/t").unwrap());
    }

    /// A directory is moved out of the tree before it is listed, and gets a new
    /// file in its new place.
    #[test]
    fn a_directory_that_has_left_the_tree_is_not_emptied() {
        for (line, with_dtx) in [(Line::V26, true), (Line::V26, false), (Line::V28, false)] {
            let (mem, plain, dtx, _ro) = mounts_caching(line, 0);
            let ours = if with_dtx { &dtx } else { &plain };
            // The directory that is listed, and the one that is moved.
            for (listed, moved) in [(1, "/t"), (2, "/t/a"), (3, "/t/a"), (3, "/t/a/b")] {
                dtx.write("/t/a/b/f", b"old").unwrap();
                let open = mem.open_objects();
                let mut listing = mem.pause_next("dfs_iterate");
                let removed = std::thread::scope(|s| {
                    let removal = s.spawn(|| ours.remove_dir_all("/t"));
                    for _ in 1..listed {
                        assert!(listing.wait_entered(Duration::from_secs(10)));
                        listing = mem.pause_next("dfs_iterate");
                    }
                    assert!(listing.wait_entered(Duration::from_secs(10)));
                    dtx.rename_dir(moved, "/keep").unwrap();
                    let below = ["/t", "/t/a", "/t/a/b"][listed - 1];
                    let place = below.replacen(moved, "/keep", 1);
                    dtx.write(&format!("{place}/new"), b"new").unwrap();
                    drop(listing);
                    let removed = removal.join().unwrap();
                    assert_eq!(dtx.read(&format!("{place}/new")).unwrap(), b"new");
                    removed
                });
                let what = format!("{moved} moved at listing {listed}, {line:?}");
                let kept = "/t/a/b/f".replacen(moved, "/keep", 1);
                assert_eq!(dtx.read(&kept).unwrap(), b"old", "{what}");
                match moved {
                    "/t" => assert_eq!(errno(removed, "dfs_remove"), libc::ENOENT, "{what}"),
                    _ => removed.unwrap(),
                }
                assert!(!dtx.exists("/t").unwrap(), "{what}");
                assert_eq!(mem.open_objects(), open, "{what}");
                dtx.remove_all("/keep").unwrap();
            }
        }
    }

    /// The emptied directory is moved away and gets new entries, and another
    /// one with entries has its name.
    #[test]
    fn a_directory_that_was_moved_away_is_not_emptied_again() {
        // Where the entries are removed one by one: with DTX before DAOS 2.8,
        // and without it.
        for (line, with_dtx) in [(Line::V26, true), (Line::V26, false), (Line::V28, false)] {
            let (mem, plain, dtx, _ro) = mounts_caching(line, 0);
            // Only a mount with DTX moves directories.
            let other = &dtx;
            let ours = if with_dtx { &dtx } else { &plain };
            for emptied in ["/t", "/t/d"] {
                ours.create_dir_all(emptied).unwrap();
                let paused = mem.pause_next("dfs_remove");
                let removed = std::thread::scope(|s| {
                    let removal = s.spawn(|| ours.remove_dir_all("/t"));
                    assert!(paused.wait_entered(Duration::from_secs(10)));
                    other.rename_dir(emptied, "/keep").unwrap();
                    other.write("/keep/f", b"data").unwrap();
                    other.write(&format!("{emptied}/new"), b"new").unwrap();
                    drop(paused);
                    removal.join().unwrap()
                });
                assert_eq!(other.read("/keep/f").unwrap(), b"data", "{emptied}");
                if emptied == "/t" {
                    assert_eq!(errno(removed, "dfs_remove"), libc::ENOENT);
                    assert_eq!(other.read("/t/new").unwrap(), b"new");
                } else {
                    // What is below the path of the call belongs to the tree.
                    removed.unwrap();
                    assert!(!other.exists("/t").unwrap());
                }
                for rest in ["/t", "/keep"] {
                    if other.exists(rest).unwrap() {
                        other.remove_all(rest).unwrap();
                    }
                }
            }
        }
    }

    /// The same, and with another directory, while the directory is listed:
    /// at the path of the call and further down. The removal goes by the name,
    /// and would take the file.
    #[test]
    fn what_took_the_place_of_an_emptied_directory_stays() {
        let (mem, plain, dtx, _ro) = mounts_caching(Line::V28, 0);
        let wait = Duration::from_secs(10);
        for (other, dir, expected) in [
            (&plain, false, libc::ENOTDIR),
            (&dtx, false, libc::ENOTDIR),
            (&plain, true, libc::ENOENT),
        ] {
            plain.create_dir("/t").unwrap();
            let paused = mem.pause_next("dfs_iterate");
            std::thread::scope(|s| {
                let removal = s.spawn(|| plain.remove_dir_all("/t"));
                assert!(paused.wait_entered(wait));
                other.remove_dir("/t").unwrap();
                if dir {
                    other.create_dir("/t").unwrap();
                } else {
                    other.write("/t", b"file").unwrap();
                }
                drop(paused);
                assert_eq!(errno(removal.join().unwrap(), "dfs_remove"), expected);
            });
            if !dir {
                assert_eq!(dtx.read("/t").unwrap(), b"file");
            }
            assert_eq!(dtx.metadata("/t").unwrap().is_dir(), dir);
            dtx.remove_all("/t").unwrap();
        }
        // Below the path of the call the new entry belongs to the tree.
        plain.create_dir_all("/t/d").unwrap();
        let first = mem.pause_next("dfs_iterate");
        std::thread::scope(|s| {
            let removal = s.spawn(|| plain.remove_dir_all("/t"));
            assert!(first.wait_entered(wait));
            let second = mem.pause_next("dfs_iterate");
            drop(first);
            assert!(second.wait_entered(wait));
            dtx.remove_dir("/t/d").unwrap();
            replaced_file(&dtx, "/t/d", b"file");
            drop(second);
            unsupported(removal.join().unwrap());
        });
        assert_eq!(dtx.read("/t/d").unwrap(), b"file");
        dtx.remove_dir("/t").unwrap_err();
        dtx.remove_file("/t/d").unwrap();
        dtx.write("/t/d", b"file").unwrap();
        plain.remove_dir_all("/t").unwrap();
        assert_eq!(mem.stored(), (1, 0));
    }

    /// A close of the mount ends the walk of a tree: nothing is removed after
    /// it, and the handles of the walk are released.
    #[test]
    fn a_close_ends_the_removal_of_a_tree() {
        a_close_ends_the_removal_of("/t");
        a_close_ends_the_removal_of("/parent/t");
    }

    fn a_close_ends_the_removal_of(tree: &str) {
        let (mem, plain, dtx, _ro) = mounts_caching(Line::V28, 0);
        let wait = Duration::from_secs(10);
        dtx.create_dir_all(tree).unwrap();
        for name in ["a", "b", "c"] {
            dtx.write(&format!("{tree}/{name}"), b"data").unwrap();
        }
        let open = mem.open_objects();
        let paused = mem.pause_next("dfs_iterate");
        std::thread::scope(|s| {
            let removal = s.spawn(|| plain.remove_dir_all(tree));
            assert!(paused.wait_entered(wait));
            let close = s.spawn(|| plain.close(wait));
            let end = std::time::Instant::now() + wait;
            while plain.mount.gate.closers() == 0 {
                assert!(std::time::Instant::now() < end, "no close is waiting");
                std::thread::yield_now();
            }
            drop(paused);
            let removed = removal.join().unwrap();
            assert!(matches!(removed, Err(Error::Closed)), "{removed:?}");
            close.join().unwrap().unwrap();
        });
        assert_eq!(mem.open_objects(), open);
        assert_eq!(dtx.read_dir(tree).unwrap().count(), 3);
    }

    /// More entries than one list call gives: none is passed over while the
    /// ones before it go.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn a_long_directory_goes_in_one_pass() {
        let (mem, plain, _dtx, _ro) = mounts(Line::V28);
        plain.create_dir("/t").unwrap();
        for i in 0..3000 {
            plain.create(&format!("/t/{i}")).unwrap();
        }
        let removals = mem.calls("dfs_remove");
        plain.remove_dir_all("/t").unwrap();
        assert_eq!(mem.calls("dfs_remove") - removals, 3001);
        assert_eq!(mem.stored(), (1, 0));
    }

    #[test]
    fn a_failed_release_of_a_directory_is_reported() {
        let (mem, plain, _dtx, _ro) = mounts_caching(Line::V28, 0);
        plain.create_dir("/t").unwrap();
        let slots = plain.mount.slot_numbers();
        // After those of the handles for the type of the entry and for the
        // look before the removal.
        mem.fail_nth("dfs_release", 2, libc::EIO, 1);
        assert_eq!(errno(plain.remove_dir_all("/t"), "dfs_release"), libc::EIO);
        assert!(!plain.exists("/t").unwrap());
        assert_eq!(plain.mount.slot_numbers(), slots);
    }

    /// The check needs free space for its request, and a removal does not: a
    /// full pool can be emptied. A move needs space itself and is refused.
    #[test]
    fn a_full_pool_does_not_keep_a_file_from_being_removed() {
        let (mem, plain, dtx, _ro) = mounts(Line::V28);
        for (removal, path) in [
            (Dfs::remove_file as fn(&Dfs, &str) -> Result<()>, "/t/f"),
            (Dfs::remove_all, "/t/f"),
            (Dfs::remove_dir_all, "/t"),
        ] {
            plain.write("/t/f", b"content").unwrap();
            mem.fail_next("dfs_osetattr", libc::ENOSPC);
            removal(&plain, path).unwrap();
            assert!(!plain.exists("/t/f").unwrap());
        }
        plain.write("/f", b"content").unwrap();
        mem.fail_next("dfs_osetattr", libc::ENOSPC);
        assert_eq!(
            errno(plain.rename("/f", "/g"), "dfs_osetattr"),
            libc::ENOSPC
        );
        // Any other failure of the request ends the removal before it.
        let removals = mem.calls("dfs_remove");
        mem.fail_next("dfs_osetattr", libc::EIO);
        assert_eq!(errno(plain.remove_file("/f"), "dfs_osetattr"), libc::EIO);
        assert_eq!(mem.calls("dfs_remove"), removals);
        assert_eq!(plain.read("/f").unwrap(), b"content");
        // Without the check a name that a replace left is found out too late
        // for the content, and still not taken for one that is gone.
        replaced_file(&dtx, "/f", b"new");
        mem.fail_next("dfs_osetattr", libc::ENOSPC);
        unsupported(plain.remove_file("/f"));
        assert_eq!(dtx.read("/f").unwrap(), b"");
        dtx.remove_file("/f").unwrap();
    }

    /// On DAOS 2.6 the recursion of libdfs is not used either when a
    /// directory takes the place of the file at the last moment.
    #[test]
    fn a_tree_that_took_the_place_of_the_file_stays() {
        let (mem, plain, dtx, _ro) = mounts_caching(Line::V26, 0);
        plain.write("/f", b"file").unwrap();
        let paused = mem.pause_next("dfs_remove");
        std::thread::scope(|s| {
            let removal = s.spawn(|| dtx.remove_all("/f"));
            assert!(paused.wait_entered(Duration::from_secs(10)));
            plain.remove_file("/f").unwrap();
            for i in 0..4 {
                plain.write(&format!("/f/{i}"), b"below").unwrap();
            }
            drop(paused);
            let e = removal.join().unwrap();
            assert_eq!(errno(e, "dfs_remove"), libc::ENOTEMPTY);
        });
        assert_eq!(plain.read_dir("/f").unwrap().count(), 4);
        dtx.remove_all("/f").unwrap();
        assert_eq!(mem.stored(), (1, 0));
    }

    /// A file that has lost data can be removed and moved like any other, and
    /// nothing else is put in its place.
    #[test]
    fn a_file_that_lost_data_can_be_removed_and_moved() {
        for line in [Line::V26, Line::V28] {
            let (mem, plain, dtx, _ro) = mounts_caching(line, 0);
            for dfs in [&plain, &dtx] {
                for name in ["a", "b", "c", "d", "sub/e"] {
                    dfs.write(&format!("/t/{name}"), b"data").unwrap();
                }
                mem.lose_data();
                assert_eq!(errno(dfs.metadata("/t/a"), "dfs_stat"), libc::EINVAL);
                let read_only = dfs.open("/t/a").unwrap();
                assert_eq!(errno(read_only.metadata(), "dfs_ostat"), libc::EINVAL);
                drop(read_only);
                let mut new = OpenOptions::new();
                let e = dfs.open_with("/t/a", new.write(true).create_new(true));
                assert_eq!(errno(e.map(drop), "dfs_open"), libc::EEXIST);
                assert_eq!(errno(dfs.create_dir("/t/a"), "dfs_mkdir"), libc::EEXIST);
                let e = dfs.create_dir_all("/t/a");
                assert_eq!(errno(e, "dfs_mkdir"), libc::EEXIST);
                dfs.remove_file("/t/a").unwrap();
                dfs.remove_all("/t/b").unwrap();
                dfs.rename("/t/c", "/t/moved").unwrap();
                assert_eq!(dfs.read_dir("/t").unwrap().count(), 3);
                dfs.remove_dir_all("/t").unwrap();
                assert!(!dfs.exists("/t").unwrap());
            }
            assert_eq!(mem.stored(), (1, 0));
        }
    }

    /// The name of such a file is checked as well.
    #[test]
    fn a_replaced_file_that_lost_data_is_refused() {
        let (mem, plain, dtx, _ro) = mounts_caching(Line::V28, 0);
        replaced_file(&dtx, "/t/f", b"content");
        mem.lose_data();
        let changes = || ["dfs_remove", "dfs_move"].map(|op| mem.calls(op));
        let before = changes();
        unsupported(plain.remove_file("/t/f"));
        unsupported(plain.remove_all("/t/f"));
        unsupported(plain.remove_dir_all("/t"));
        unsupported(plain.rename("/t/f", "/t/g"));
        assert_eq!(changes(), before);
        dtx.remove_all("/t").unwrap();
    }

    #[test]
    fn a_failed_check_changes_nothing_and_modes_survive() {
        let (mem, plain, dtx, ro) = mounts(Line::V28);
        let mut o = OpenOptions::new();
        o.write(true).create(true).mode(0o1640);
        dtx.write("/f", b"old").unwrap();
        plain.open_with("/s", &o).unwrap().close().unwrap();
        dtx.rename("/s", "/f").unwrap();
        unsupported(plain.remove_file("/f"));
        assert_eq!(plain.metadata("/f").unwrap().mode() & 0o7777, 0o1640);
        // A read-only mount is refused by libdfs, without the checks.
        let checks = || ["dfs_osetattr", "dfs_lookup_rel"].map(|op| mem.calls(op));
        let calls = checks();
        assert_eq!(errno(ro.remove_all("/f"), "dfs_remove"), libc::EPERM);
        assert_eq!(errno(ro.create_dir("/f"), "dfs_mkdir"), libc::EPERM);
        assert_eq!(errno(ro.write("/f", b""), "dfs_open"), libc::EPERM);
        assert_eq!(calls, checks());
    }

    /// Without a function that the checks need nothing is removed or moved.
    #[test]
    fn a_library_without_the_functions_of_the_checks_is_refused() {
        let (mem, plain, dtx, _ro) = mounts(Line::V28);
        let (mem26, _, dtx26, _) = mounts(Line::V26);
        replaced_file(&dtx, "/t/f", b"content");
        dtx26.write("/t/f", b"content").unwrap();
        // Listed before the file, and removed without a check.
        dtx.create_dir("/t/d").unwrap();
        dtx26.create_dir("/t/d").unwrap();
        let missing = |r: Result<()>, op: &str| match r {
            Err(Error::MissingSymbol { name, .. }) => assert_eq!(name, op),
            other => panic!("{other:?}"),
        };
        let changes = || ["dfs_remove", "dfs_move"].map(|op| mem.calls(op));
        let before = changes();
        for op in ["dfs_osetattr", "dfs_lookup_rel", "dfs_obj2id"] {
            mem.set_absent(op, true);
            mem26.set_absent(op, true);
            missing(plain.remove_dir_all("/t"), op);
            missing(plain.remove_all("/t"), op);
            missing(plain.rename("/t/f", "/t/g"), op);
            missing(plain.remove_file("/t/f"), op);
            missing(plain.remove_all("/t/f"), op);
            if op != "dfs_osetattr" {
                missing(dtx26.remove_dir_all("/t"), op);
            }
            mem.set_absent(op, false);
            mem26.set_absent(op, false);
        }
        assert_eq!(changes(), before);
        assert_eq!(mem26.calls("dfs_remove"), 0);
        assert_eq!(plain.read("/t/f").unwrap(), b"content");
        assert!(!plain.exists("/t/g").unwrap());
        // Where no check is made, none of them is needed.
        for op in ["dfs_osetattr", "dfs_lookup_rel", "dfs_obj2id"] {
            mem.set_absent(op, true);
        }
        plain.create_dir("/d").unwrap();
        plain.create_dir_all("/d").unwrap();
        dtx.remove_dir("/d").unwrap();
        dtx.remove_dir_all("/t").unwrap();
    }

    #[test]
    fn a_missing_entry_and_a_missing_parent_are_told_apart() {
        let (_mem, plain, dtx, _ro) = mounts(Line::V28);
        plain.create_dir("/d").unwrap();
        for dfs in [&plain, &dtx] {
            assert_eq!(errno(dfs.remove_all("/d/f"), "dfs_remove"), libc::ENOENT);
            match dfs.remove_all("/none/f") {
                Err(Error::Dfs {
                    op, errno, path, ..
                }) => {
                    assert_eq!((op, errno), ("dfs_lookup", libc::ENOENT));
                    assert_eq!(path.as_deref(), Some("/none"));
                }
                other => panic!("{other:?}"),
            }
        }
    }

    /// The same when another client removes the entry after it was looked at.
    #[test]
    fn an_entry_that_goes_missing_is_reported_as_a_missing_one() {
        // Without a cache, so that `dfs_lookup_rel` is only sent for the entry.
        let (mem, plain, dtx, _ro) = mounts_caching(Line::V28, 0);
        plain.create_dir("/d").unwrap();
        for dir in [false, true] {
            if dir {
                plain.create_dir("/d/e").unwrap();
            } else {
                plain.write("/d/e", b"file").unwrap();
            }
            let first = mem.pause_next("dfs_lookup_rel");
            std::thread::scope(|s| {
                let removal = s.spawn(|| plain.remove_all("/d/e"));
                assert!(first.wait_entered(Duration::from_secs(10)));
                let second = mem.pause_next("dfs_lookup_rel");
                drop(first);
                assert!(second.wait_entered(Duration::from_secs(10)));
                dtx.remove_all("/d/e").unwrap();
                drop(second);
                let e = removal.join().unwrap();
                assert_eq!(errno(e, "dfs_remove"), libc::ENOENT, "directory: {dir}");
            });
        }
    }

    /// The check sets the group that the file has, not the one of the caller.
    #[test]
    fn the_check_keeps_the_group_of_the_file() {
        let (mem, plain, _dtx, _ro) = mounts(Line::V28);
        plain.write("/f", b"1").unwrap();
        let group = |path: &str| plain.metadata(path).unwrap().gid();
        let other = group("/f") + 4242;
        mem.set_group(other);
        mem.fail_next("dfs_remove", libc::EIO);
        assert_eq!(errno(plain.remove_file("/f"), "dfs_remove"), libc::EIO);
        assert_eq!(group("/f"), other);
        plain.rename("/f", "/g").unwrap();
        assert_eq!(group("/g"), other);
        assert_eq!(mem.calls("dfs_osetattr"), 2);
    }

    /// The check moves the times of the last change and of the last access
    /// forward, also when the removal then fails, and leaves the third alone.
    #[test]
    fn a_failed_removal_keeps_the_time_of_the_last_write() {
        let (mem, plain, dtx, _ro) = mounts(Line::V28);
        for (dfs, checks) in [(&plain, true), (&dtx, false)] {
            dfs.write("/f", b"1").unwrap();
            mem.age(1000);
            let before = dfs.metadata("/f").unwrap();
            mem.fail_next("dfs_remove", libc::EIO);
            assert_eq!(errno(dfs.remove_file("/f"), "dfs_remove"), libc::EIO);
            let after = dfs.metadata("/f").unwrap();
            assert_eq!(after.modified(), before.modified());
            assert_eq!(after.changed() > before.changed(), checks);
            assert_eq!(after.accessed() > before.accessed(), checks);
            dfs.remove_file("/f").unwrap();
        }
    }

    #[test]
    fn a_move_keeps_the_time_of_the_last_write() {
        let (mem, plain, dtx, _ro) = mounts(Line::V28);
        for dfs in [&plain, &dtx] {
            dfs.write("/f", b"1").unwrap();
            let now = dfs.metadata("/f").unwrap().modified();
            mem.age(1000);
            let written = dfs.metadata("/f").unwrap().modified();
            assert!(written < now);
            dfs.rename("/f", "/g").unwrap();
            assert_eq!(dfs.metadata("/g").unwrap().modified(), written);
            // To discard the data is a write as well.
            dfs.create("/g").unwrap().close().unwrap();
            let discarded = dfs.metadata("/g").unwrap().modified();
            assert!(discarded >= now);
            mem.age(1000);
            let discarded = dfs.metadata("/g").unwrap().modified();
            dfs.rename("/g", "/h").unwrap();
            assert_eq!(dfs.metadata("/h").unwrap().modified(), discarded);
            dfs.remove_file("/h").unwrap();
        }
    }
}
