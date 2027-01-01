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
    /// Other clients must leave both entries and the directories of both paths
    /// alone until the call has returned, with and without DTX. "Moves and
    /// other clients" below tells what can be lost otherwise. Under this
    /// condition:
    ///
    /// - `to` absent: the file gets the new name, on any mount. Without DTX
    ///   libdfs enters the new name, copies the extended attributes and then
    ///   removes the old name. A failure in between leaves both names, see "Two
    ///   names for one file" below.
    /// - `to` a regular file: it is replaced in one step. This needs DTX; on any
    ///   other mount the call returns [`Error::Unsupported`] before it changes
    ///   anything. The move empties the object of the old destination, and a
    ///   [`File`](crate::File) opened on `to` before stays with that object. It
    ///   reads no more of the old data and never the new content, and what is
    ///   written through it does not reach the new file. Readers that must finish
    ///   with the old content, and all writers, have to be done before the
    ///   replace. `to` loses its extended attributes and takes those of `from`. See
    ///   "Names that a replace leaves" below for what other clients can no longer do
    ///   with the name.
    /// - `from` and `to` name the same entry (the same name in the same
    ///   directory, also when the two paths reach it through different links):
    ///   `Ok`, without a `dfs_move`.
    ///
    /// A mount has DTX when its
    /// [`effective_consistency`](Dfs::effective_consistency) is
    /// [`EffectiveConsistency::Dtx`]. A caller that needs the move to be atomic
    /// checks this first. Asking for
    /// [`Consistency::Balanced`](crate::Consistency::Balanced) is not enough,
    /// because `DFS_USE_DTX=0` overrides it on a container created relaxed.
    ///
    /// Nothing reads the content of the file. A file that has lost data
    /// together with a target of the pool can be moved too, and can replace a
    /// good one.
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
    /// missing (`ENOENT`); `to` a directory (`EISDIR`); something else than a
    /// directory before the last component of a path (`ENOTDIR`); more than 40
    /// symbolic links on a path (`ELOOP`); changes by other clients at every
    /// attempt (`EAGAIN`, see below). [`Error::InvalidArgument`] when `from` is a
    /// directory (use [`rename_dir`](Dfs::rename_dir)). [`Error::Unsupported`]
    /// when `from` or `to` is a symbolic link, or when both are names of one
    /// object. An entry of another type,
    /// which libdfs does not create, is `EINVAL` with `op` `"dfs_lookup_rel"`. A
    /// missing directory on a path is `ENOENT` with this `op`, and a failure of
    /// the move itself has `op` `"dfs_move"`. [`Error::MissingSymbol`] when the
    /// library lacks `dfs_lookup_rel`, `dfs_obj2id`, `dfs_get_symlink_value` or
    /// `dfs_move`, or on a mount without DTX `dfs_osetattr`.
    ///
    /// An error can also follow a move that is complete: with `op`
    /// `"dfs_release"` when a handle of the checks cannot be released, and with
    /// `"dfs_move"` when libdfs cannot close its transaction. Look at each of the
    /// two names before you repeat the call or recover.
    ///
    /// Symbolic links in the directories of both paths are followed by this
    /// crate, one component at a time, so links with absolute values work
    /// in any directory.
    ///
    /// # Moves and other clients
    ///
    /// The call resolves both paths, checks the two entries and has libdfs move
    /// them by their names. It resolves both paths twice and begins again when the
    /// results do not fit together, because another client has changed the paths
    /// then. This keeps it from taking one path from before a change and the other
    /// from after it. Without DTX a change of `from` at the last check can
    /// also make it begin again. After four such attempts it fails with `EAGAIN`,
    /// and nothing has moved. A change that is undone
    /// between the lookups can stay unnoticed.
    ///
    /// libdfs then reads both names once more and does not compare them with what
    /// was checked. When another client changes something after the checks, the
    /// call can do harm and still return `Ok`, for example:
    ///
    /// - The file goes into a directory that was moved, removed or replaced. It
    ///   can be that no path leads to it then.
    /// - What has come under `to` is replaced: another file, whose content is
    ///   lost, or a symbolic link. Without DTX the move can also fail with
    ///   `EEXIST`.
    /// - What has come under `from` is moved: another file, or a directory with
    ///   everything in it, even below itself, where no path leads to it.
    ///
    /// With DTX the call can also go on for ever, on DAOS 2.6.0 to 2.8.1
    /// (DAOS-20224; seen on 2.8.1, and for the others by the source of DAOS). This
    /// can happen when libdfs finds nothing under `to`, and another client puts an
    /// entry there before the move is committed that the move can replace. libdfs then
    /// starts its transaction again with other operations, and libdaos keeps trying to
    /// send a request that it cannot put together. So the servers do not get this move,
    /// and `from` stays. An entry that the move cannot replace makes the call fail, for
    /// example a directory in the way of a file with `EINVAL`. This crate has no time
    /// limit for the call and cannot end it. In a test in which several processes moved
    /// files to one new name at the same time, this happened within seconds, and the
    /// calls had not returned when the processes were stopped after 340 seconds. In the
    /// same test with a name for each file all moves were complete, in 1,231 rounds. So
    /// let only one client at a time move something to a name that does not exist yet,
    /// and no other one create it meanwhile. Threads of one process count as clients too.
    ///
    /// By the source of DAOS the same defect can crash the process in a move with DTX,
    /// when the entry has extended attributes. This was not seen in a test. There are two
    /// ways to it:
    ///
    /// - An attribute is so large that it does not go in the request itself: more than
    ///   about 4,800 bytes, and in some erasure-code classes of the directory of `to`
    ///   more than 4,096. DAOS asks for a restart of the commit, for example because of a
    ///   change by another client, and libdfs copies the attribute again. Then libdfs
    ///   ends or restarts its transaction before the next commit has prepared the
    ///   attribute, because of an error or of one more restart. DAOS 2.6.5 does not crash
    ///   here.
    /// - Another client changes the attributes of `from` during the call, for example a
    ///   large one to a small one. This can cause the hang as well. So leave the
    ///   attributes of `from` alone during the call.
    ///
    /// Moves into a new directory also need turns when they have different new names.
    /// With DTX they are [transactions that make an
    /// object](crate::tx#transactions-that-make-an-object), and two of them that enter the
    /// first name at the same time can end an engine, by the source of DAOS. In a directory
    /// of a class like `S1` one entry is enough to make it, so let one client at a time
    /// move something until there is one. In a directory of an erasure-code class, or of a
    /// class with several groups of shards like `SX`, any entry can be the first one of
    /// its shard. Let only one client at a time move or remove something there. This is so
    /// for the directories of both paths.
    ///
    /// All this holds while the shards of the directories stay where they are. While the
    /// servers rebuild, or targets are drained, reintegrated or added, the next entry can
    /// be the first one of its shard again, in a directory of any class, and libdaos can
    /// make a transaction of a change without DTX. In one of an erasure-code class it can
    /// do so as long as a shard is missing. Let only one client at a time change a directory
    /// during this time, with or without DTX, also when it creates or removes an entry.
    ///
    /// When this call or the one of the other client runs without DTX, there is
    /// more that can happen, also when the call fails:
    ///
    /// - A file loses its content: the one that has the name `to`, or one that the
    ///   other client moves or removes.
    /// - Something that has just come under one of the names loses this name. No
    ///   path leads to it any more, nor to anything in it when it is a directory.
    /// - A symbolic link that has come under `from` loses its extended attributes,
    ///   or is lost. On DAOS 2.6.0 to 2.6.4 it gets the new name in the directory
    ///   of `from`, and can take the place of an entry there that a replace has
    ///   left.
    /// - A directory that has come under `from` can have two names afterwards, one
    ///   of them perhaps below itself. [`remove_dir_all`](Dfs::remove_dir_all) of
    ///   either can remove the entries of both, also when it fails.
    ///
    /// # Two names for one file
    ///
    /// Without DTX libdfs enters the new name and then removes the old one. In
    /// between, and after a failure there, both names lead to one object. Reads
    /// and writes work through either, and [`remove_file`](Dfs::remove_file) on
    /// one of them empties the object, so the other name then reads as an empty
    /// file. A `rename` that finds both names is refused with
    /// [`Error::Unsupported`] on every mount.
    ///
    /// To recover, first finish all writes to the file, also those through handles
    /// that are open. From before step 1 until the end of step 5, other clients
    /// must leave the file, the three names and the directories of their paths
    /// alone. Use paths without symbolic links.
    ///
    /// 1. Check that these are two names of one object, and stop if not:
    ///    - [`file_type`](Dfs::file_type) is a file for both. `layout` follows a
    ///      symbolic link, so it does not tell a link from a second name.
    ///    - [`layout`](Dfs::layout) has the same `object_id` for both.
    ///    - When the last components are the same, the `object_id`s of the two
    ///      parent directories differ. If those are the same too, both paths lead
    ///      to one name.
    /// 2. Copy the content to a new file under a third name, close it, and
    ///    compare the copy with what you expect.
    /// 3. If you need extended attributes, look at both names, in the way that
    ///    "Publishing a file" describes. Each name has its own, and the new name
    ///    may lack some. dfuse can show the same ones for both. Copy the ones you
    ///    need, and check them on the new file. Stop if you cannot tell which to
    ///    keep.
    /// 4. Remove both old names, and only now: this empties their object.
    /// 5. Move the new file to `to`.
    ///
    /// Do this on a mount with a
    /// [`dir_cache_capacity`](crate::ConnectOptions::dir_cache_capacity) of 0
    /// when other processes have replaced directories of the paths. `layout` and
    /// the removal resolve the path every time, but a read could still use the
    /// old directory.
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
    ///   [`create_dir`](Dfs::create_dir) return `EEXIST`, or `ENOSPC` in a pool
    ///   without free space for metadata.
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
    ///   A name that another client removes and enters again during the call is
    ///   in general not refused: the call goes on with the new entry, up to four
    ///   times, and then fails with `EAGAIN`. It is refused when the same file was
    ///   moved away and back just when the name was checked.
    ///
    /// [`set_dir_defaults`](Dfs::set_dir_defaults), which needs DAOS 2.6.4 or
    /// later and a writable mount, returns the `ENOENT` of libdfs when it has a
    /// value to set for a directory that has replaced another one, also with
    /// DTX, and changes nothing. In a pool without free space for metadata it is
    /// `ENOSPC`, as for every directory. Set the defaults before the move.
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
    /// staging name, close it, and move it over the final name on a mount that
    /// runs with DTX. Lookups of the final name then see the old file or the new
    /// one.
    ///
    /// The staging name is a new one in the directory of the final name, and its
    /// last component differs from the one of the final name. Two paths that
    /// differ only before that can lead to one file, through a link for example.
    /// [`create_new`](crate::OpenOptions::create_new) makes sure that the name is
    /// new: one that a failed move has left can be a second name of the final
    /// file, and writing to it would change that file.
    ///
    /// With the staging name there, a directory of a class like `S1` has an entry
    /// before the move, and clients that publish under different names need no turns. In
    /// one of an erasure-code class, or with several groups of shards, they do, and in
    /// every directory while the servers move its shards: see "Moves and other clients".
    ///
    /// Each call resolves its paths on its own. So other clients must leave both
    /// names and the directories and links of their paths alone from the creation
    /// of the staging file until the move has returned, or until a recovery is
    /// complete, and not only while one of the calls runs. Otherwise the calls can
    /// work in different directories, or the move can go on for ever when the final
    /// name is new. When several clients can publish under one name, let them do it
    /// one after the other.
    ///
    /// Before you replace or remove the old file, copy the extended attributes you
    /// need to the staging file, and check them there. This crate has no calls for
    /// them. Use libdfs, with a new `dfs_lookup` for each file and paths without
    /// symbolic links. dfuse, and `dfs_sys` without `DFS_SYS_NO_CACHE`, can still
    /// use a directory that was replaced.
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
    ///     // The extended attributes of the old file are lost here.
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
    /// from the start. It should be able to tell from the content that a file
    /// is complete, for example by a checksum: a read during the move can return
    /// the full length with zeros in place of some of the data. Readers that must
    /// finish with the old content need an agreement with the writer, or files
    /// under names of their own that stay until those readers are done.
    ///
    /// # Replacing a file without DTX
    ///
    /// Write the new content under a new staging name as above, with the same
    /// rules for other clients and for extended attributes. Note the `object_id` of
    /// its [`layout`](crate::File::layout), close it, remove the old file, and move
    /// the new one to the name. In between readers find no file. From the removal
    /// on, the staging file can be the only one with content: read it back before
    /// you remove the old one if the pool may have lost a target, and keep it
    /// until the move has returned `Ok`.
    ///
    /// - When [`remove_file`](Dfs::remove_file) returns [`Error::Unsupported`],
    ///   a replace had put the old file there, and its name stays. In a full
    ///   pool the file can be empty by then: look at it before you rely on its
    ///   content.
    /// - When the move fails with `ENOSPC` and `op` `"dfs_osetattr"`, nothing has
    ///   moved. It can be repeated when the pool has space again.
    /// - After any other error of the move, look at each name on its own, with
    ///   [`try_file_type`](Dfs::try_file_type) and [`layout`](Dfs::layout), and
    ///   compare its object with the one you noted. For the cache of directories
    ///   see "Two names for one file".
    ///   - Only one name has the object: compare the content with what you have
    ///     written. Another client that removes a second name empties the file.
    ///     Stop when the content differs. When it is right, the move is complete
    ///     under the final name. Under the staging name, repeat the move once the
    ///     final name is free: what is there now, if anything, is from another
    ///     client.
    ///   - Both have it: see "Two names for one file".
    ///   - Neither has it, or a look fails: remove nothing until you know why.
    pub fn rename(&self, from: &str, to: &str) -> Result<()> {
        move_entry(self, from, to, Moved::File)
    }

    /// Move the directory `from` to `to`, inside this mount. `to` is absent
    /// or an empty directory, which is replaced: `to` loses its extended attributes
    /// and defaults and takes those of `from`. For some time afterwards the name of
    /// a replaced directory can be removed only through a mount with DTX, see
    /// "Names that a replace leaves" at [`rename`](Dfs::rename).
    ///
    /// Every move between two different entries needs a mount whose
    /// [`effective_consistency`](Dfs::effective_consistency) is
    /// [`EffectiveConsistency::Dtx`], also when `to` does not exist;
    /// otherwise the call returns [`Error::Unsupported`] before it changes
    /// anything. Without DTX libdfs inserts the new name before it removes
    /// the old one, and a failure in between would leave one directory
    /// under two names, which a later move could put below itself. When both
    /// paths lead to the same name in the same directory, the call returns `Ok` on
    /// any writable mount, also when there are entries below it.
    ///
    /// Other clients must leave both entries and the directories of both paths
    /// alone until the call has returned; DTX does not do this for them. Before
    /// a directory is replaced, calls of other clients that create something in
    /// it must have ended as well: one that has found the old directory goes on
    /// in it, and no path leads to the new entry then. When another client puts an
    /// entry under a free name `to` during the call, it can go on for ever. Moves into a
    /// new directory need turns also when they have different new names. "Moves and other
    /// clients" at [`rename`](Dfs::rename) has both.
    ///
    /// The paths are resolved as in [`rename`](Dfs::rename), and libdfs then
    /// moves by the names. libdfs lets a directory replace a file and lets a
    /// directory be moved below itself; this call refuses both. The second check
    /// compares the object id of `from` with every directory on the resolved
    /// path of `to`, after symbolic links. What another client changes after the
    /// checks is not noticed, and the call can still return `Ok`:
    ///
    /// - A directory of `to` was removed or replaced. No path leads to the moved
    ///   directory any more, nor to anything in it. The same happens when the
    ///   directory of `to` was moved below `from`.
    /// - A file or a symbolic link came under `to`. It is replaced.
    /// - `from` is a file by then: it is moved when nothing has the name `to`. When
    ///   a directory has it, libdfs fails with `EINVAL`. `from` is a symbolic link:
    ///   nothing moves.
    ///
    /// A call that got as far as `dfs_move`, also a failed one, makes every mount
    /// of this process drop its cached directory handles the next time it looks for
    /// one.
    /// Mounts in other processes keep theirs (see
    /// [`ConnectOptions::dir_cache_capacity`](crate::ConnectOptions::dir_cache_capacity)),
    /// and handles a caller holds ([`File`](crate::File),
    /// [`ReadDir`](crate::ReadDir)) follow their object as before.
    ///
    /// Errors, as [`Error::Dfs`] with `op` `"rename"` unless noted: a
    /// read-only mount (`EPERM`); the root as either path (`EBUSY`); `from`
    /// missing (`ENOENT`); `to` not a directory (`ENOTDIR`); `to` inside
    /// `from` (`EINVAL`); more than 40 symbolic links on a path (`ELOOP`).
    /// `to` not empty is `ENOTEMPTY` from libdfs, with `op` `"dfs_move"`.
    /// Without DTX [`Error::Unsupported`] comes before `EINVAL` and `ENOTEMPTY`.
    /// [`Error::InvalidArgument`] when `from` is a regular file (use
    /// [`rename`](Dfs::rename)); [`Error::Unsupported`] when it is a symbolic
    /// link. A missing directory on a path is `ENOENT` with `op`
    /// `"dfs_lookup_rel"`. An error can also follow a move that is complete, as
    /// for `rename`.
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
    for _ in 0..remove::MAX_ATTEMPTS {
        // One pass from the first lookup to the release of the last handle.
        let op = mount.enter()?;
        let Some(mut walks) = resolve_twice(mount, &op, &[&src, &dst], false, "rename")? else {
            continue;
        };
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
    // Each time another client changed where the paths lead, or the file.
    Err(Error::dfs("rename", libc::EAGAIN, src))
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

    /// The normalised path and the value of each link must fit in 4,095 bytes. The
    /// path with its links followed can be longer.
    #[test]
    fn a_path_can_get_long_through_links() {
        let m = mounts();
        let d = &m.dtx;
        let part = |c: &str| vec![c.repeat(200); 14].join("/");
        let (above, below) = (part("x"), part("y"));
        d.create_dir_all(&format!("/{above}")).unwrap();
        m.mem.symlink(d, "/above", &above);
        d.create_dir_all(&format!("/above/{below}")).unwrap();
        m.mem.symlink(d, &format!("/{above}/below"), &below);
        // Both paths have more than 4,095 bytes with the links followed.
        d.create_dir("/above/below/d").unwrap();
        d.write("/above/below/d/f", b"ff").unwrap();
        d.rename("/above/below/d/f", "/above/below/d/g").unwrap();
        assert_eq!(d.read("/above/below/d/g").unwrap(), b"ff");
        let listed = d.read_dir("/above/below/d").unwrap().map(|e| e.unwrap());
        let listed: Vec<_> = listed.map(|e| e.file_name().to_owned()).collect();
        assert_eq!(listed, ["g"]);
        // The same file without the second link.
        assert_eq!(d.read(&format!("/above/{below}/d/g")).unwrap(), b"ff");
        let (dir, file) = (d.layout("/above/below/d"), d.layout("/above/below/d/g"));
        assert_ne!(dir.unwrap().object_id, file.unwrap().object_id);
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

    /// The first step of the recovery: with the same last component only the
    /// parent directories tell two names from two paths to one name.
    #[test]
    fn the_parents_tell_two_names_from_two_paths_to_one() {
        let m = mounts();
        let n = &m.nodtx;
        n.write("/a/f", b"data").unwrap();
        n.create_dir("/b").unwrap();
        m.mem.symlink(n, "/pub", "/b");
        m.mem.fail_move_after("insert");
        assert_eq!(errno(n.rename("/a/f", "/pub/f"), "dfs_move"), libc::EIO);
        let id = |path: &str| n.layout(path).unwrap().object_id;
        for (target, two_names) in [("/b", true), ("/a", false)] {
            n.remove_file("/pub").unwrap();
            m.mem.symlink(n, "/pub", target);
            for path in ["/a/f", "/pub/f"] {
                assert_eq!(n.file_type(path).unwrap(), FileType::File);
                assert_eq!(id(path), id("/b/f"));
            }
            assert_eq!(id("/a") != id("/pub"), two_names, "{target}");
        }
        // What the check prevents: this empties the file of the other name.
        assert_eq!(n.read("/b/f").unwrap(), b"data");
        n.remove_file("/a/f").unwrap();
        assert!(n.remove_file("/pub/f").unwrap_err().is_not_found());
        assert_eq!(n.read("/b/f").unwrap(), b"");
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
