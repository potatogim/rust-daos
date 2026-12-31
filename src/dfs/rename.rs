// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Moving entries inside one mount (`dfs_move`).
//!
//! libdfs checks little before it moves: in DAOS 2.6.4 and 2.8.0 a move of
//! an entry onto itself removes it, a directory can replace a file or be
//! moved below itself, and without a distributed transaction a failure
//! between the steps leaves two names for one object. The checks here are
//! made on handles the call opens itself, component by component, and the
//! native call is issued at most once.

use std::sync::atomic::Ordering;

use super::metadata::FileType;
use super::remove::{self, Look};
use super::walk::{object_id, resolve_twice, Last, Walk};
use super::{Dfs, EffectiveConsistency, Op};
use crate::error::{Error, Result};
use crate::path;
use crate::sys::api::opt;

/// Which of the two public calls runs.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Moved {
    File,
    Dir,
}

impl Dfs {
    /// Move the regular file `from` to `to`, inside this mount.
    ///
    /// The checks and the move are separate requests to the servers: the
    /// caller must keep other writers from changing the two entries and the
    /// directories of both paths (creating the destination, moving a
    /// directory on either path) until the call returns. This includes the
    /// directory that will hold `to` and every directory above it: if
    /// another client removes or replaces one of them after this call
    /// resolved the path, libdfs still moves the entry into the directory
    /// object it was given. The call can then return `Ok` and leave the
    /// file under neither name that can be opened; it can also fail, for
    /// example with `ENOENT`. This happens with and without DTX.
    ///
    /// The two paths are resolved one after the other. When both have been
    /// resolved and a link, a directory or another entry that they share was
    /// not the same each time, another client has replaced it, and both are
    /// resolved again. So the file does not go from the directory behind an
    /// old link to the one behind the new. A path that leads to no directory
    /// at that moment ends the call at once, with `ENOENT` or `ENOTDIR`.
    ///
    /// There are four attempts, also when another client replaces `from`
    /// itself and the mount has no DTX. If the last one ends like this the
    /// call has changed nothing. It fails with `EAGAIN` when the paths did not
    /// agree, and with `ENOENT` when `from` was replaced.
    ///
    /// After that libdfs reads both names once more, in the directories that
    /// were found, and does not compare them with what was checked. What
    /// another client has put there by then is moved or replaced. If `from`
    /// has become a symbolic link, the call can return `Ok` and nothing has
    /// moved.
    ///
    /// Atomic replacement is promised only on a mount whose
    /// [`effective_consistency`](Dfs::effective_consistency) is
    /// [`EffectiveConsistency::Dtx`], and under that condition.
    ///
    /// - `to` absent: the file gets the new name, on any mount. Without DTX
    ///   libdfs inserts the new name and then removes the old one. A
    ///   failure between the two leaves both names, sharing one object:
    ///   reads and writes work through either, and
    ///   [`remove_file`](Dfs::remove_file) on one of them empties the
    ///   object, so the other name then reads as an empty file. To recover,
    ///   read the content through either name, write it to a third name,
    ///   then remove both old names. Extended attributes belong to the
    ///   entry and are copied after the insert; when they matter, take them
    ///   from the original name, which always has them. A later `rename`
    ///   between those two names is refused with [`Error::Unsupported`] on
    ///   every mount. A caller that needs the move to be atomic checks
    ///   `effective_consistency() == Dtx` first; asking for
    ///   [`Consistency::Balanced`](crate::Consistency::Balanced) is not
    ///   enough, because `DFS_USE_DTX=0` overrides it on a container created
    ///   relaxed.
    ///
    ///   A file that another client creates under `to` during the call can be
    ///   lost, also without DTX: libdfs removes what it finds there by then,
    ///   and the call returns `Ok`. A name that appears later still makes the
    ///   move fail without DTX, with `EEXIST` and `op` `"dfs_move"`, and `from`
    ///   stays as it was.
    /// - `to` a regular file: it is replaced. This needs DTX; on any other
    ///   mount the call returns [`Error::Unsupported`] before it changes
    ///   anything. The object of the old destination is emptied: a
    ///   [`File`](crate::File) opened on `to` before the call keeps its
    ///   handle to that object, reads no data afterwards and never sees the
    ///   new content. Readers that must finish with the old content have to
    ///   be done before the replace. See "Names that a replace leaves" below
    ///   for what other clients can no longer do with the name.
    /// - `from` and `to` name the same entry (the same name in the same
    ///   directory, also when the two paths reach it through different links):
    ///   `Ok`, without a `dfs_move`.
    ///
    /// A [`File`](crate::File) opened on `from` before the move keeps its
    /// object: `read_at`, `read_exact_at`, `write_all_at` and `size` work as
    /// before. [`File::metadata`](crate::File::metadata) does not: libdfs
    /// answers it through the directory and the name the handle was opened
    /// with and compares the object id, so after the move it returns
    /// `ENOENT`, also when a new entry was created under the old name.
    /// [`File::path`](crate::File::path) keeps the old spelling. Open the
    /// new name for these.
    ///
    /// Errors, as [`Error::Dfs`] with `op` `"rename"` unless noted: a
    /// read-only mount (`EPERM`); the root as either path (`EBUSY`); `from`
    /// missing (`ENOENT`); `to` a directory (`EISDIR`); more than 40 symbolic
    /// links on a path (`ELOOP`). [`Error::InvalidArgument`] when `from` is a
    /// directory (use [`rename_dir`](Dfs::rename_dir)). [`Error::Unsupported`]
    /// when `from` is a symbolic link or a special entry (libdfs does not
    /// complete its transaction for a link), when `to` is one, or when both
    /// are names of one object. A missing directory on a path is `ENOENT` with
    /// `op` `"dfs_lookup_rel"`, and a failure of the move itself has `op`
    /// `"dfs_move"`. [`Error::MissingSymbol`] when the library lacks
    /// `dfs_lookup_rel`, `dfs_obj2id`, `dfs_get_symlink_value` or `dfs_move`,
    /// or on a mount without DTX `dfs_osetattr`.
    ///
    /// The handles opened for the checks are released after the move. When
    /// that fails, the error has `op` `"dfs_release"` although the entry may
    /// have moved: look at both names before you repeat the call or recover.
    ///
    /// Symbolic links in the directories of both paths are followed by this
    /// crate, one component at a time, so links with absolute values work
    /// in any directory.
    ///
    /// # Names that a replace leaves
    ///
    /// A replace removes the name and enters it again in one transaction.
    /// On DAOS 2.6.0 to 2.6.5 and 2.8.0 to 2.8.1 (seen on 2.6.4 and 2.8.1;
    /// DAOS-20232) requests that depend on whether a name exists then take
    /// it for absent, while lookups, listings, reads and writes work as
    /// usual. This lasts until the servers have tidied up the history of the
    /// name, for which nothing sets a limit: in tests it was over after 45
    /// seconds in which nothing used the pool, and still there after 90
    /// seconds while other containers of the pool were in use, and after 110
    /// seconds with a request every two seconds. This crate checks the name
    /// before it creates, removes or moves an entry:
    ///
    /// - Creating, on every mount, also with DTX: libdfs would put a new
    ///   empty file or directory in place of the entry, and the old content
    ///   would be lost. The crate looks for the name first, so
    ///   [`create`](crate::OpenOptions::create) opens the existing file (and
    ///   empties it only with `truncate`, as [`Dfs::create`] and
    ///   [`Dfs::write`] do), and [`create_new`](crate::OpenOptions::create_new) and
    ///   [`create_dir`](Dfs::create_dir) return `EEXIST`.
    /// - Removing or moving the entry on a mount without DTX: libdfs would
    ///   answer `ENOENT`, with the file already emptied or with a second
    ///   name entered. The crate returns [`Error::Unsupported`], and a file
    ///   keeps its content and its one name; only a removal in a full pool
    ///   empties it, see [`remove_file`](Dfs::remove_file). A recursive
    ///   removal can have removed other entries before it meets this one, and
    ///   a directory with such a name has lost its entries by then, see
    ///   [`remove_dir_all`](Dfs::remove_dir_all). Remove or move the entry
    ///   through a mount with DTX; in a pool that is in use, waiting may not
    ///   help.
    ///
    ///   The check writes to the metadata of the pool, and may move the times
    ///   of the last change and of the last access of the file forward, also
    ///   when the call fails later. It sets the owning group that the file
    ///   had, by the name: it can undo a change of the group that another
    ///   client makes at the same time, and an entry that another client puts
    ///   there at that moment can get and keep the group of the old one. In a
    ///   pool without free space for the check a move fails with `ENOSPC` and
    ///   `op` `"dfs_osetattr"`, and nothing has moved.
    ///
    ///   A name that another client removes and enters again during the call
    ///   is not refused: the call goes on with the new entry. When that has
    ///   happened to four entries in a row, the call returns `ENOENT`,
    ///   although there can be a fifth by then.
    ///
    /// [`set_dir_defaults`](Dfs::set_dir_defaults), which needs DAOS 2.6.4 or
    /// later, returns the `ENOENT` of libdfs for a directory that has replaced
    /// another one, on every mount, also with DTX, and changes nothing. In a
    /// pool without free space for metadata it is `ENOSPC`, as for every
    /// directory. Set the defaults before the move.
    ///
    /// The check and the request are two steps: a replace by another client
    /// between them has the effect described for libdfs. Programs that do
    /// not use this crate have no such check. A default dfuse mount, for
    /// example, runs without DTX: the removal of such a file fails there and
    /// empties the file.
    ///
    /// # Publishing a file
    ///
    /// To put a file under its final name in one step, write it under a
    /// staging name in the same container that no other writer uses, close
    /// it, and move it over the final name on a mount that runs with DTX.
    /// Lookups of the final name then see the old file or the new one.
    ///
    /// ```no_run
    /// use daos::{ConnectOptions, Consistency, Dfs, EffectiveConsistency, Error, OpenOptions};
    ///
    /// fn publish(staging: &str, data: &[u8]) -> daos::Result<()> {
    ///     let options = ConnectOptions::new("tank", "data").consistency(Consistency::Balanced);
    ///     let dfs = Dfs::connect_with(&options)?;
    ///     // The request alone is not enough: DFS_USE_DTX=0 overrides it on a
    ///     // container created relaxed.
    ///     if dfs.effective_consistency() != EffectiveConsistency::Dtx {
    ///         return Err(Error::InvalidArgument("this mount does not run with DTX"));
    ///     }
    ///     dfs.create_dir_all("/checkpoints")?;
    ///     let file = dfs.open_with(staging, OpenOptions::new().write(true).create_new(true))?;
    ///     file.write_all_at(data, 0)?;
    ///     file.close()?;
    ///     dfs.rename(staging, "/checkpoints/latest")
    /// }
    /// ```
    ///
    /// A reader that opened the final name before the move keeps the old
    /// object, which the move empties: its later `read_at` calls return no
    /// data and no error, and `read_exact_at` returns
    /// [`Error::ShortRead`]. [`Dfs::read`] can return an empty `Vec` when the
    /// move falls between its open and its size query. A reader that can take
    /// the new content drops what it has read, opens the name again and reads
    /// from the start; it should be able to tell from the content that a file
    /// is complete. Readers that must finish with the old content need an
    /// agreement with the writer, or files under names of their own that stay
    /// until those readers are done.
    ///
    /// # Replacing a file without DTX
    ///
    /// Write the new content under a staging name and close it, remove the old
    /// file, and move the new one to the name. In between readers find no file.
    /// From the removal on, the file under the staging name can be the only one
    /// with content, so keep it until the move has returned `Ok`:
    ///
    /// - When [`remove_file`](Dfs::remove_file) returns [`Error::Unsupported`],
    ///   a replace had put the old file there, and its name stays. In a full
    ///   pool the file can be empty by then: look at it before you rely on its
    ///   content.
    /// - When the move fails with `ENOSPC` and `op` `"dfs_osetattr"`, nothing has
    ///   moved. It can be repeated when the pool has space again.
    /// - After any other error of the move, compare `object_id` of
    ///   [`layout`](Dfs::layout) for the two names before you remove one of them
    ///   or repeat the steps. If it is the same, both are names of one object,
    ///   and removing either empties the other: recover as described above for an
    ///   absent `to`. [`Error::Unsupported`] does not tell this case from a file
    ///   that another client has put under the name.
    pub fn rename(&self, from: &str, to: &str) -> Result<()> {
        move_entry(self, from, to, Moved::File)
    }

    /// Move the directory `from` to `to`, inside this mount. `to` is absent
    /// or an empty directory, which is replaced. For some time afterwards the
    /// name of a replaced directory can be removed only through a mount with
    /// DTX, see "Names that a replace leaves" at [`rename`](Dfs::rename).
    ///
    /// The checks and the move are separate requests to the servers: the
    /// caller must keep other writers from changing the two entries and the
    /// directories of both paths until the call returns. This includes the
    /// directory that will hold `to` and every directory above it: if
    /// another client removes or replaces one of them after this call
    /// resolved the path, the call can return `Ok` and leave the moved
    /// directory, with everything below it, unreachable; it can also fail,
    /// for example with `ENOENT`. The DTX this call needs does not prevent
    /// this. Atomic replacement is promised only under that condition. A
    /// link or a directory that is replaced while the two paths are resolved
    /// is treated as in [`rename`](Dfs::rename).
    ///
    /// Every move between two different entries needs a mount whose
    /// [`effective_consistency`](Dfs::effective_consistency) is
    /// [`EffectiveConsistency::Dtx`], also when `to` does not exist;
    /// otherwise the call returns [`Error::Unsupported`] before it changes
    /// anything. Without DTX libdfs inserts the new name before it removes
    /// the old one, and a failure in between would leave one directory
    /// under two names, which a later move could put below itself.
    ///
    /// libdfs lets a directory replace a file and lets a directory be moved
    /// below itself; this call refuses both. The second check compares the
    /// object id of `from` with every directory on the resolved path of
    /// `to`, after symbolic links. Both checks come before the move and hold
    /// only when no other client changes the paths. The directory replaces a
    /// file that one creates under `to` after the check. And when one moves the
    /// directory of `to` below `from` after the check, no path leads to either
    /// of them any more, nor to what is in them.
    ///
    /// After the call (also a failed one that reached libdfs) every mount
    /// of this process drops its cached directory handles, so paths below
    /// the old name stop resolving at once. Mounts in other processes keep
    /// theirs (see
    /// [`ConnectOptions::dir_cache_capacity`](crate::ConnectOptions::dir_cache_capacity)),
    /// and handles a caller holds ([`File`](crate::File),
    /// [`ReadDir`](crate::ReadDir)) follow their object as before.
    ///
    /// Errors, as [`Error::Dfs`] with `op` `"rename"` unless noted: a
    /// read-only mount (`EPERM`); the root as either path (`EBUSY`); `from`
    /// missing (`ENOENT`); `to` not a directory (`ENOTDIR`); `to` inside
    /// `from` (`EINVAL`); more than 40 symbolic links on a path (`ELOOP`).
    /// `to` not empty is `ENOTEMPTY` from libdfs, with `op` `"dfs_move"`.
    /// [`Error::InvalidArgument`] when `from` is a regular file (use
    /// [`rename`](Dfs::rename)); [`Error::Unsupported`] when it is a symbolic
    /// link or a special entry. A missing directory on a path is `ENOENT` with
    /// `op` `"dfs_lookup_rel"`.
    ///
    /// The handles opened for the checks are released after the move. When
    /// that fails, the error has `op` `"dfs_release"` although the entry may
    /// have moved: look at both names before you repeat the call or recover.
    pub fn rename_dir(&self, from: &str, to: &str) -> Result<()> {
        move_entry(self, from, to, Moved::Dir)
    }
}

fn move_entry(dfs: &Dfs, from: &str, to: &str, moved: Moved) -> Result<()> {
    let mount = &dfs.mount;
    mount.stamp.check()?;
    if mount.read_only {
        return Err(Error::dfs("rename", libc::EPERM, from));
    }
    let src = path::normalize(from)?;
    let dst = path::normalize(to)?;
    if moved == Moved::File {
        path::reject_dir_syntax(from, &src)?;
        path::reject_dir_syntax(to, &dst)?;
    }
    for p in [&src, &dst] {
        if p == "/" {
            return Err(Error::dfs("rename", libc::EBUSY, p.as_str()));
        }
    }
    let mut errno = libc::ENOENT;
    for _ in 0..remove::MAX_ATTEMPTS {
        // One pass from the first lookup to the release of the last handle.
        let op = mount.enter()?;
        let Some(mut walks) = resolve_twice(mount, &op, &[&src, &dst], false, "rename")? else {
            errno = libc::EAGAIN;
            continue;
        };
        errno = libc::ENOENT;
        let b = walks.pop().expect("a walk for each path");
        let a = walks.pop().expect("a walk for each path");
        let result = check_and_move(dfs, &op, &a, &src, &b, &dst, moved);
        // Both are released whatever happened; a failed release is reported
        // only when nothing failed before it.
        let released_b = b.finish();
        let released_a = a.finish();
        let done = result?;
        released_b.and(released_a)?;
        if done {
            return Ok(());
        }
    }
    // Each time another client removed the file that was found (`ENOENT`) or
    // changed where the paths lead (`EAGAIN`).
    Err(Error::dfs("rename", errno, src))
}

/// `false` when another client has put another file in the place of the source
/// before anything was changed.
fn check_and_move(
    dfs: &Dfs,
    op: &Op<'_>,
    a: &Walk<'_>,
    src: &str,
    b: &Walk<'_>,
    dst: &str,
    moved: Moved,
) -> Result<bool> {
    let unsupported = |what| Err(Error::Unsupported { what });
    let (src_obj, src_mode) = match a.last() {
        Last::Entry { obj, mode } => (*obj, *mode),
        Last::Absent | Last::Parent => return Err(Error::dfs("rename", libc::ENOENT, src)),
    };
    match (FileType::from_mode(src_mode), moved) {
        (FileType::File, Moved::File) | (FileType::Dir, Moved::Dir) => {}
        (FileType::Dir, Moved::File) => {
            return Err(Error::InvalidArgument(
                "the source is a directory: use rename_dir",
            ))
        }
        (FileType::File, Moved::Dir) => {
            return Err(Error::InvalidArgument(
                "the source is a regular file: use rename",
            ))
        }
        (FileType::Symlink, _) => return unsupported("moving a symbolic link"),
        (FileType::Other, _) => {
            return unsupported("moving an entry that is neither a regular file nor a directory")
        }
    }
    // The same entry: nothing to do. Only DAOS 2.8.1 has this check in
    // libdfs; older libraries would remove the entry.
    if a.parent().id == b.parent().id && a.name() == b.name() {
        return Ok(true);
    }
    let src_id = object_id(op, src_obj, src)?;
    let replaces = match b.last() {
        Last::Absent => false,
        Last::Parent => return Err(Error::dfs("rename", libc::EBUSY, dst)),
        Last::Entry { obj, mode } => {
            match (moved, FileType::from_mode(*mode)) {
                (Moved::File, FileType::File) | (Moved::Dir, FileType::Dir) => {}
                (Moved::File, FileType::Dir) => {
                    return Err(Error::dfs("rename", libc::EISDIR, dst))
                }
                (Moved::File, _) => {
                    return unsupported("replacing a symbolic link or a special entry")
                }
                // libdfs would let a directory replace a file.
                (Moved::Dir, _) => return Err(Error::dfs("rename", libc::ENOTDIR, dst)),
            }
            // Two names of one object: the replace would empty the object
            // that the moved name keeps using.
            if object_id(op, *obj, dst)? == src_id {
                return unsupported("a move between two names of one object");
            }
            true
        }
    };
    let dtx = dfs.mount.effective == EffectiveConsistency::Dtx;
    match moved {
        Moved::File if replaces && !dtx => {
            return unsupported(
                "replacing a file on a mount without a distributed transaction \
                 (effective_consistency() is not Dtx)",
            )
        }
        Moved::Dir if !dtx => {
            return unsupported(
                "moving a directory on a mount without a distributed transaction \
                 (effective_consistency() is not Dtx)",
            )
        }
        _ => {}
    }
    // Without DTX libdfs enters the new name, and only then finds out
    // whether it can remove the old one.
    if !dtx {
        // The check is a write: not for a move that cannot follow.
        if let Some(e) = op.backend().lacks("dfs_move") {
            return Err(e);
        }
        match remove::is_seen(op, src_obj, src)? {
            Look::Seen => {}
            Look::Changed => return Ok(false),
            Look::NotSeen => {
                let mount = &dfs.mount;
                let (parent, name) = (a.parent().obj.0, a.name());
                let (other, _) =
                    remove::what_took_the_place(mount, op, parent, name, src_id, "rename", src)?;
                remove::release(op, other, src)?;
                return Ok(false);
            }
        }
    }
    // libdfs does not check that a directory stays outside itself.
    if moved == Moved::Dir && b.ancestors().any(|id| id == src_id) {
        return Err(Error::dfs("rename", libc::EINVAL, dst));
    }
    // SAFETY: live directory handles of both walks under the gate;
    // NUL-terminated names; the object id of a replaced entry is not wanted.
    let rc = unsafe {
        opt::dfs_move(
            op.backend(),
            op.dfs(),
            a.parent().obj.0,
            a.name().as_ptr(),
            b.parent().obj.0,
            b.name().as_ptr(),
            std::ptr::null_mut(),
        )
    };
    if moved == Moved::Dir && rc.is_ok() {
        // Whatever libdfs answered: cached handles of every mount of this
        // backend may now name directories under their old paths.
        op.backend()
            .registry()
            .dir_epoch
            .fetch_add(1, Ordering::SeqCst);
    }
    let rc = rc?;
    if rc != 0 {
        return Err(Error::dfs("dfs_move", rc, src));
    }
    Ok(true)
}

#[cfg(all(test, feature = "mock"))]
mod tests {
    use super::*;
    use crate::dfs::{ConnectOptions, Consistency};
    use crate::mock::MemDfs;
    use std::sync::Arc;

    /// Mounts of one container: without DTX, with DTX, with an unknown
    /// mode, and read-only.
    struct Mounts {
        mem: Arc<MemDfs>,
        nodtx: Dfs,
        dtx: Dfs,
        unknown: Dfs,
        ro: Dfs,
    }

    fn mounts() -> Mounts {
        let mem = Arc::new(MemDfs::new());
        let options = ConnectOptions::new("mock", "mock");
        let nodtx = Dfs::connect_mock_with(mem.clone(), &options).unwrap();
        // The variable turns DTX on for a relaxed request and off for a
        // balanced one; for the latter the query is needed, and absent.
        mem.set_variable("DFS_USE_DTX", Some(b"1"));
        let relaxed = options.clone().consistency(Consistency::Relaxed);
        let dtx = Dfs::connect_mock_with(mem.clone(), &relaxed).unwrap();
        mem.set_variable("DFS_USE_DTX", Some(b"0"));
        mem.set_absent("dfs_query", true);
        let balanced = options.clone().consistency(Consistency::Balanced);
        let unknown = Dfs::connect_mock_with(mem.clone(), &balanced).unwrap();
        mem.set_absent("dfs_query", false);
        mem.set_variable("DFS_USE_DTX", None);
        let ro = Dfs::connect_mock_with(mem.clone(), &options.clone().read_only(true)).unwrap();
        assert_eq!(nodtx.effective_consistency(), EffectiveConsistency::NoDtx);
        assert_eq!(dtx.effective_consistency(), EffectiveConsistency::Dtx);
        assert_eq!(
            unknown.effective_consistency(),
            EffectiveConsistency::Unknown
        );
        Mounts {
            mem,
            nodtx,
            dtx,
            unknown,
            ro,
        }
    }

    /// Every entry below `dir` with its type, and the bytes of each file.
    fn snapshot(dfs: &Dfs, dir: &str, out: &mut Vec<(String, String)>) {
        let mut listing = dfs.read_dir(dir).unwrap();
        let mut entries: Vec<_> = listing.by_ref().map(|e| e.unwrap()).collect();
        entries.sort_by_key(|e| e.path());
        for e in entries {
            let p = e.path();
            match listing.file_type_of(&e).unwrap() {
                FileType::Dir => {
                    out.push((p.clone(), "dir".into()));
                    snapshot(dfs, &p, out);
                }
                FileType::File => {
                    let bytes = dfs.read(&p).unwrap();
                    out.push((p, format!("file {}", String::from_utf8_lossy(&bytes))));
                }
                other => out.push((p, format!("{other:?}"))),
            }
        }
    }

    fn tree(dfs: &Dfs) -> Vec<(String, String)> {
        let mut out = Vec::new();
        snapshot(dfs, "/", &mut out);
        out
    }

    fn errno(r: Result<()>, op: &str) -> i32 {
        match r {
            Err(Error::Dfs { op: got, errno, .. }) if got == op => errno,
            other => panic!("{other:?}"),
        }
    }

    fn unsupported(r: Result<()>) {
        assert!(matches!(r, Err(Error::Unsupported { .. })), "{r:?}");
    }

    fn invalid(r: Result<()>) {
        assert!(matches!(r, Err(Error::InvalidArgument(_))), "{r:?}");
    }

    #[test]
    fn rename_refusals_leave_the_tree_unchanged() {
        let m = mounts();
        let d = &m.dtx;
        d.write("/f", b"ff").unwrap();
        d.write("/g", b"gg").unwrap();
        d.write("/d/x", b"xx").unwrap();
        d.create_dir_all("/d/child/deep").unwrap();
        d.create_dir("/e").unwrap();
        m.mem.symlink(d, "/lnk", "f");
        m.mem.symlink(d, "/e/rel", "../d/child");
        m.mem.symlink(d, "/e/abs", "/d/child");
        m.mem.symlink(d, "/loop1", "loop2");
        m.mem.symlink(d, "/loop2", "loop1");
        let before = tree(d);
        // The handles the cached directories hold; the walks add none.
        let open = m.mem.open_objects();
        let check = |what: &str| {
            assert_eq!(m.mem.calls("dfs_move"), 0, "{what}");
            assert_eq!(tree(d), before, "{what}");
            assert_eq!(m.mem.open_objects(), open, "{what}");
        };

        // A missing source, and the root on either side.
        assert_eq!(errno(d.rename("/missing", "/n"), "rename"), libc::ENOENT);
        assert_eq!(
            errno(d.rename_dir("/missing", "/n"), "rename"),
            libc::ENOENT
        );
        assert_eq!(errno(d.rename("/", "/n"), "rename"), libc::EBUSY);
        assert_eq!(errno(d.rename("/f", "/"), "rename"), libc::EBUSY);
        assert_eq!(errno(d.rename_dir("/", "/n"), "rename"), libc::EBUSY);
        assert_eq!(errno(d.rename_dir("/e", "/"), "rename"), libc::EBUSY);
        check("missing source and root");
        // The wrong call for the kind of the source.
        invalid(d.rename("/d", "/n"));
        invalid(d.rename_dir("/f", "/n"));
        invalid(m.nodtx.rename_dir("/f", "/n"));
        assert!(matches!(
            d.rename("/f/", "/n"),
            Err(Error::InvalidPath { .. })
        ));
        assert!(matches!(
            d.rename("/f", "/n/"),
            Err(Error::InvalidPath { .. })
        ));
        // A symbolic link is not moved.
        unsupported(d.rename("/lnk", "/n"));
        unsupported(d.rename_dir("/lnk", "/n"));
        check("kinds of the source");
        // What may replace what.
        assert_eq!(errno(d.rename("/f", "/d"), "rename"), libc::EISDIR);
        assert_eq!(errno(d.rename_dir("/e", "/f"), "rename"), libc::ENOTDIR);
        assert_eq!(errno(d.rename_dir("/e", "/lnk"), "rename"), libc::ENOTDIR);
        unsupported(d.rename("/f", "/lnk"));
        check("kinds of the destination");
        // A replace and every directory move need DTX.
        unsupported(m.nodtx.rename("/f", "/g"));
        unsupported(m.unknown.rename("/f", "/g"));
        unsupported(m.nodtx.rename_dir("/e", "/n"));
        unsupported(m.unknown.rename_dir("/e", "/n"));
        unsupported(m.nodtx.rename_dir("/d/child/deep", "/e"));
        check("moves that need a transaction");
        // A directory never ends up below itself: by its own path, through
        // a relative link and through an absolute link in a subdirectory.
        assert_eq!(
            errno(d.rename_dir("/d", "/d/child/new"), "rename"),
            libc::EINVAL
        );
        assert_eq!(
            errno(d.rename_dir("/d", "/d/child/deep"), "rename"),
            libc::EINVAL
        );
        assert_eq!(
            errno(d.rename_dir("/d", "/e/rel/new"), "rename"),
            libc::EINVAL
        );
        assert_eq!(
            errno(d.rename_dir("/d", "/e/abs/deep/new"), "rename"),
            libc::EINVAL
        );
        assert_eq!(
            errno(d.rename_dir("/d/child", "/e/abs/new"), "rename"),
            libc::EINVAL
        );
        check("a directory below itself");
        // Paths that do not resolve.
        assert_eq!(errno(d.rename("/loop1/x", "/n"), "rename"), libc::ELOOP);
        assert_eq!(errno(d.rename("/f", "/loop2/n"), "rename"), libc::ELOOP);
        assert_eq!(errno(d.rename("/f/x", "/n"), "rename"), libc::ENOTDIR);
        assert_eq!(errno(d.rename("/f", "/g/n"), "rename"), libc::ENOTDIR);
        assert_eq!(
            errno(d.rename("/f", "/nodir/n"), "dfs_lookup_rel"),
            libc::ENOENT
        );
        check("unresolved paths");
        // A read-only mount.
        assert_eq!(errno(m.ro.rename("/f", "/n"), "rename"), libc::EPERM);
        assert_eq!(errno(m.ro.rename_dir("/e", "/n"), "rename"), libc::EPERM);
        check("read-only mount");
        // A library without the move itself refuses after all checks.
        m.mem.set_absent("dfs_move", true);
        match d.rename("/f", "/n") {
            Err(Error::MissingSymbol { name, .. }) => assert_eq!(name, "dfs_move"),
            other => panic!("{other:?}"),
        }
        m.mem.set_absent("dfs_move", false);
        check("absent function");
    }

    #[test]
    fn link_expansion_counts_the_directories_above() {
        let m = mounts();
        let d = &m.dtx;
        // 2,814 bytes of directories, and a relative link below them whose
        // value alone would fit.
        let deep: String = (0..14).map(|_| format!("/{}", "x".repeat(200))).collect();
        d.create_dir_all(&deep).unwrap();
        let value = vec!["y".repeat(200); 7].join("/");
        m.mem.symlink(d, &format!("{deep}/long"), &value);
        m.mem.symlink(d, &format!("{deep}/short"), "y");
        d.write("/f", b"ff").unwrap();
        let lookups = m.mem.calls("dfs_lookup_rel");
        // Expanded, the path has 4,096 bytes or more: refused at the link.
        assert_eq!(
            errno(d.rename(&format!("{deep}/long/f"), "/n"), "rename"),
            libc::ENAMETOOLONG
        );
        // The root of the walk, the 14 directories and the link.
        assert_eq!(m.mem.calls("dfs_lookup_rel"), lookups + 15);
        assert_eq!(
            errno(d.rename("/f", &format!("{deep}/long/n")), "rename"),
            libc::ENAMETOOLONG
        );
        // A short value at the same depth is followed.
        assert_eq!(
            errno(d.rename(&format!("{deep}/short/f"), "/n"), "dfs_lookup_rel"),
            libc::ENOENT
        );
        // The same long value near the root fits.
        m.mem.symlink(d, "/long", &value);
        assert_eq!(
            errno(d.rename("/long/f", "/n"), "dfs_lookup_rel"),
            libc::ENOENT
        );
        // An absolute value starts again at the root.
        m.mem
            .symlink(d, &format!("{deep}/abs"), &format!("/{value}"));
        assert_eq!(
            errno(d.rename(&format!("{deep}/abs/f"), "/n"), "dfs_lookup_rel"),
            libc::ENOENT
        );
    }

    #[test]
    fn rename_same_entry_is_a_no_op() {
        let m = mounts();
        let d = &m.nodtx;
        d.write("/d/x", b"xx").unwrap();
        d.create_dir("/d/sub").unwrap();
        d.write("/d/sub/y", b"yy").unwrap();
        m.mem.symlink(d, "/ld", "d");
        m.mem.symlink(d, "/d/sub/up", "/d");
        let before = tree(d);
        let open = m.mem.open_objects();
        // The same spelling.
        d.rename("/d/x", "/d/x").unwrap();
        d.rename("/d/x", "//d/./x").unwrap();
        d.rename_dir("/d/sub", "/d/sub").unwrap();
        // The same entry reached through links in the directories.
        d.rename("/d/x", "/ld/x").unwrap();
        d.rename("/ld/x", "/d/sub/up/x").unwrap();
        d.rename_dir("/ld/sub", "/d/sub/up/sub").unwrap();
        m.dtx.rename("/d/x", "/ld/x").unwrap();
        assert_eq!(m.mem.calls("dfs_move"), 0);
        assert_eq!(tree(d), before);
        assert_eq!(d.read("/d/x").unwrap(), b"xx");
        assert_eq!(m.mem.open_objects(), open);
    }

    #[test]
    fn failed_move_without_dtx_leaves_two_names() {
        let m = mounts();
        let (n, d) = (&m.nodtx, &m.dtx);
        n.write("/a", b"data").unwrap();
        // With the handle a listing of the root leaves in each cache.
        tree(n);
        tree(d);
        let open = m.mem.open_objects();
        m.mem.fail_move_after("insert");
        assert_eq!(errno(n.rename("/a", "/b"), "dfs_move"), libc::EIO);
        // Both names exist and share one object.
        assert_eq!(n.read("/a").unwrap(), b"data");
        assert_eq!(n.read("/b").unwrap(), b"data");
        let f = n
            .open_with("/b", crate::OpenOptions::new().write(true))
            .unwrap();
        f.write_all_at(b"DATA+", 0).unwrap();
        f.close().unwrap();
        assert_eq!(n.read("/a").unwrap(), b"DATA+");
        // A move between the two names would empty the object both use.
        let moves = m.mem.calls("dfs_move");
        unsupported(d.rename("/a", "/b"));
        unsupported(d.rename("/b", "/a"));
        unsupported(n.rename("/a", "/b"));
        assert_eq!(m.mem.calls("dfs_move"), moves);
        assert_eq!(d.read("/a").unwrap(), b"DATA+");
        assert_eq!(d.read("/b").unwrap(), b"DATA+");
        // Removing one name empties the object of the other.
        n.remove_file("/a").unwrap();
        assert_eq!(n.read("/b").unwrap(), b"");

        // With DTX a failure after any step changes nothing.
        d.write("/c", b"keep").unwrap();
        d.write("/old", b"old").unwrap();
        let before = tree(d);
        m.mem.fail_move_after("insert");
        assert_eq!(errno(d.rename("/c", "/fresh"), "dfs_move"), libc::EIO);
        assert_eq!(tree(d), before);
        m.mem.fail_move_after("remove");
        assert_eq!(errno(d.rename("/c", "/old"), "dfs_move"), libc::EIO);
        assert_eq!(tree(d), before);
        m.mem.fail_move_after("insert");
        assert_eq!(errno(d.rename("/c", "/old"), "dfs_move"), libc::EIO);
        assert_eq!(tree(d), before);
        assert_eq!(d.read("/old").unwrap(), b"old");
        d.rename("/c", "/old").unwrap();
        assert_eq!(d.read("/old").unwrap(), b"keep");
        assert_eq!(m.mem.open_objects(), open);
    }

    #[test]
    fn directory_move_reaches_cached_handles_of_other_mounts() {
        let m = mounts();
        let (a, b) = (&m.nodtx, &m.dtx);
        let looked_up = || m.mem.calls("dfs_lookup") + m.mem.calls("dfs_lookup_rel");
        a.write("/a/sub/f", b"bytes").unwrap();
        // A, the unknown mount and the read-only mount cache /a/sub.
        a.metadata("/a/sub/f").unwrap();
        m.unknown.metadata("/a/sub/f").unwrap();
        m.ro.metadata("/a/sub/f").unwrap();
        let lookups = looked_up();
        a.metadata("/a/sub/f").unwrap();
        assert_eq!(looked_up(), lookups, "served from the cache");

        b.rename_dir("/a", "/b").unwrap();
        // The old path is gone for every mount, at once; a cached handle
        // would still reach the file and remove it.
        assert!(a.remove_file("/a/sub/f").unwrap_err().is_not_found());
        assert!(m.unknown.metadata("/a/sub/f").unwrap_err().is_not_found());
        assert!(m.ro.metadata("/a/sub/f").unwrap_err().is_not_found());
        assert_eq!(b.read("/b/sub/f").unwrap(), b"bytes");
        assert_eq!(a.read("/b/sub/f").unwrap(), b"bytes");
        // A new directory under the old name is a different one.
        a.write("/a/sub/g", b"new").unwrap();
        assert!(!b.exists("/b/sub/g").unwrap());
        assert_eq!(a.read("/a/sub/g").unwrap(), b"new");

        // A failed move that reached libdfs empties the caches as well.
        a.metadata("/b/sub/f").unwrap();
        let of_the_root = m.mem.calls("dfs_lookup");
        m.mem.fail_next("dfs_move", libc::EIO);
        assert_eq!(errno(b.rename_dir("/b", "/c"), "dfs_move"), libc::EIO);
        assert!(
            m.mem.calls("dfs_lookup") > of_the_root,
            "the walks look the root up"
        );
        let after_move = looked_up();
        a.metadata("/b/sub/f").unwrap();
        assert!(looked_up() > after_move);
        // A refused move never reached libdfs and leaves the caches alone.
        let lookups = looked_up();
        a.metadata("/b/sub/f").unwrap();
        assert_eq!(looked_up(), lookups);
        unsupported(a.rename_dir("/b", "/c"));
        let after_refusal = looked_up();
        a.metadata("/b/sub/f").unwrap();
        assert_eq!(looked_up(), after_refusal);

        // A mount without a cache is not affected by any of this.
        let options = ConnectOptions::new("mock", "mock")
            .consistency(Consistency::Balanced)
            .dir_cache_capacity(0);
        let uncached = Dfs::connect_mock_with(Arc::new(MemDfs::new()), &options).unwrap();
        uncached.write("/x/y/f", b"1").unwrap();
        uncached.rename_dir("/x", "/z").unwrap();
        assert_eq!(uncached.read("/z/y/f").unwrap(), b"1");
    }
}
