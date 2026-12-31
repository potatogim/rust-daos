// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Resolution of a path one component at a time. Every path with a link goes
//! through here, because `dfs_lookup` refuses some links and can go on in a
//! wrong directory after others. A move also needs the object ids of both
//! parents and of every ancestor of the destination.
//!
//! The walk never uses the directory handle cache. Every handle it opens is
//! released when the [`Walk`] is finished or dropped, under the operation
//! pass of the caller.

use std::collections::hash_map::{Entry, HashMap};
use std::collections::VecDeque;
use std::ffi::{CStr, CString};

use super::{Mount, ObjPtr, Op};
use crate::error::{Error, Result};
use crate::obj::ObjectId;
use crate::sys::api::opt;
use crate::sys::{self, dfs_obj_t};

/// Symbolic links one walk follows before it gives up with `ELOOP`.
const MAX_LINKS: u32 = 40;

/// An open directory on the way, with the id of its object.
pub(crate) struct Dir {
    pub(crate) obj: ObjPtr,
    pub(crate) id: ObjectId,
    /// Bytes this directory adds to the resolved path: its name and one
    /// separator (0 for the root).
    len: usize,
}

/// What the last component of a walked path is.
pub(crate) enum Last {
    /// The parent has no entry of that name.
    Absent,
    /// An entry, open, with the mode libdfs reported for it.
    Entry { obj: ObjPtr, mode: u32 },
    /// The path names the directory on top of the stack itself: the root,
    /// or a directory that a link value reached by ending in `..`.
    Parent,
}

/// A resolved path: the directories from the root to the parent of the last
/// component, and the last component.
pub(crate) struct Walk<'a> {
    op: &'a Op<'a>,
    stack: Vec<Dir>,
    last: Last,
    name: CString,
    seen: Vec<Seen>,
}

/// What a walk has found under a name, links included.
#[derive(PartialEq)]
struct Seen {
    dir: ObjectId,
    name: CString,
    /// The object and the type; `None` when there was no entry.
    found: Option<(ObjectId, u32)>,
    /// The value of a link that was followed. libdfs asks for the object id
    /// and for the value in two requests, and the second can already be
    /// answered from a link that has taken the place of the first.
    value: Option<Vec<u8>>,
}

/// The object id of an open handle (`dfs_obj2id`).
pub(crate) fn object_id(op: &Op<'_>, obj: ObjPtr, path: &str) -> Result<ObjectId> {
    let mut oid = sys::daos_obj_id_t { lo: 0, hi: 0 };
    // SAFETY: a live handle under the gate; out-pointer to a local.
    let rc = unsafe { opt::dfs_obj2id(op.backend(), obj.0, &mut oid) }?;
    if rc != 0 {
        return Err(Error::dfs("dfs_obj2id", rc, path));
    }
    Ok(ObjectId::new(oid.lo, oid.hi))
}

/// The value of an open symbolic link (`dfs_get_symlink_value`), without
/// its terminator.
fn link_value(op: &Op<'_>, link: ObjPtr, path: &str) -> Result<Vec<u8>> {
    let failed = |rc| Error::dfs("dfs_get_symlink_value", rc, path);
    // With a size of 0 the call only reports the length, terminator
    // included.
    let mut size: u64 = 0;
    // SAFETY: a live link handle under the gate; a NULL buffer with size 0
    // asks for the length; out-pointer to a local.
    let rc = unsafe {
        opt::dfs_get_symlink_value(op.backend(), link.0, std::ptr::null_mut(), &mut size)
    }?;
    if rc != 0 {
        return Err(failed(rc));
    }
    let len = usize::try_from(size).map_err(|_| failed(libc::ENAMETOOLONG))?;
    if len == 0 || len > sys::DFS_MAX_PATH {
        return Err(failed(libc::ENAMETOOLONG));
    }
    let mut buf = vec![0u8; len];
    let mut size = len as u64;
    // SAFETY: as above; the buffer has `size` writable bytes.
    let rc = unsafe {
        opt::dfs_get_symlink_value(op.backend(), link.0, buf.as_mut_ptr().cast(), &mut size)
    }?;
    if rc != 0 {
        return Err(failed(rc));
    }
    if let Some(end) = buf.iter().position(|b| *b == 0) {
        buf.truncate(end);
    }
    Ok(buf)
}

/// Whether the walks have found the same thing each time they came to a name.
fn agree(walks: &[Walk<'_>]) -> bool {
    let mut found: HashMap<(ObjectId, &CStr), &Seen> = HashMap::new();
    for seen in walks.iter().flat_map(|walk| &walk.seen) {
        match found.entry((seen.dir, &seen.name)) {
            Entry::Vacant(new) => {
                new.insert(seen);
            }
            Entry::Occupied(mut other) => {
                let before = *other.get();
                // A link at the end of a path may not have been followed.
                let known = before.value.is_some() && seen.value.is_some();
                if before.found != seen.found || known && before.value != seen.value {
                    return false;
                }
                if before.value.is_none() {
                    other.insert(seen);
                }
            }
        }
    }
    true
}

/// Resolve `paths` one after the other as [`Walk::resolve`], and then all of
/// them once more. Returns the second walks when they have found the same
/// as the first ones, and `None` when not: another client has changed what the
/// paths go through.
///
/// What was found twice was there from the end of the first round to the
/// beginning of the second, unless it was changed and changed back. So all
/// paths led there at one time. One round would not tell: a path that is
/// resolved after another one can belong to a later state of the container.
///
/// When something is changed back in time, both rounds can find the same,
/// although no moment had all of it. Where the paths have names in common this
/// can still show: a name led to two things, see [`agree`].
pub(crate) fn resolve_twice<'a>(
    mount: &Mount,
    op: &'a Op<'a>,
    paths: &[&str],
    follow_last: bool,
    what: &'static str,
) -> Result<Option<Vec<Walk<'a>>>> {
    let round = || {
        let walks = paths
            .iter()
            .map(|path| Walk::resolve(mount, op, path, follow_last, what));
        walks.collect::<Result<Vec<_>>>()
    };
    let mut first = Vec::new();
    for mut walk in round()? {
        first.push(std::mem::take(&mut walk.seen));
        walk.finish()?;
    }
    let second = round()?;
    if first.iter().eq(second.iter().map(|walk| &walk.seen)) && agree(&second) {
        return Ok(Some(second));
    }
    for walk in second {
        walk.finish()?;
    }
    Ok(None)
}

impl<'a> Walk<'a> {
    /// Resolve the normalised absolute `path`. A symbolic link in the middle
    /// is always followed; one in the last component only with
    /// `follow_last`. `what` names the calling operation in the errors the
    /// walk decides itself (`ELOOP`, `ENOTDIR`, `ENAMETOOLONG`, `ENOENT`
    /// for `..` above the root).
    pub(crate) fn resolve(
        mount: &Mount,
        op: &'a Op<'a>,
        path: &str,
        follow_last: bool,
        what: &'static str,
    ) -> Result<Walk<'a>> {
        let own = |errno| Error::dfs(what, errno, path);
        let access = mount.lookup_flags();
        let mut walk = Walk {
            op,
            stack: Vec::new(),
            last: Last::Parent,
            name: CString::default(),
            seen: Vec::new(),
        };
        let mut root: *mut dfs_obj_t = std::ptr::null_mut();
        // SAFETY: valid dfs_t under the gate; NUL-terminated path;
        // out-pointer to a local; mode and stbuf may be NULL.
        let rc = unsafe {
            op.backend().dfs_lookup(
                op.dfs(),
                c"/".as_ptr(),
                access,
                &mut root,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
        if rc != 0 {
            return Err(Error::dfs("dfs_lookup", rc, "/"));
        }
        // Owned by the walk from here on, also when the id cannot be read.
        walk.stack.push(Dir {
            obj: ObjPtr(root),
            id: ObjectId::default(),
            len: 0,
        });
        walk.stack[0].id = object_id(op, ObjPtr(root), path)?;

        let mut pending: VecDeque<Vec<u8>> = components(path.as_bytes()).collect();
        let mut links = 0;
        while let Some(name) = pending.pop_front() {
            if name == b"." {
                continue;
            }
            if name == b".." {
                if walk.stack.len() == 1 {
                    return Err(own(libc::ENOENT));
                }
                let dir = walk.stack.pop().expect("more than the root");
                walk.release(dir.obj)?;
                continue;
            }
            if name.len() > sys::DFS_MAX_NAME {
                return Err(own(libc::ENAMETOOLONG));
            }
            let name_len = name.len() + 1;
            let cname = CString::new(name).map_err(|_| own(libc::EINVAL))?;
            let dir = walk.parent().id;
            let parent = walk.parent().obj;
            let mut obj: *mut dfs_obj_t = std::ptr::null_mut();
            let mut mode: sys::mode_t = 0;
            // SAFETY: a live directory handle under the gate; NUL-terminated
            // name; out-pointers to locals; stbuf may be NULL.
            let rc = unsafe {
                opt::dfs_lookup_rel(
                    op.backend(),
                    op.dfs(),
                    parent.0,
                    cname.as_ptr(),
                    access | libc::O_NOFOLLOW,
                    &mut obj,
                    &mut mode,
                    std::ptr::null_mut(),
                )
            }?;
            let is_last = pending.is_empty();
            if rc == libc::ENOENT && is_last {
                walk.seen.push(Seen {
                    dir,
                    name: cname.clone(),
                    found: None,
                    value: None,
                });
                walk.last = Last::Absent;
                walk.name = cname;
                return Ok(walk);
            }
            if rc != 0 {
                return Err(Error::dfs("dfs_lookup_rel", rc, path));
            }
            let obj = ObjPtr(obj);
            let kind = mode & sys::S_IFMT;
            let id = match object_id(op, obj, path) {
                Ok(id) => id,
                Err(e) => {
                    let _ = walk.release(obj);
                    return Err(e);
                }
            };
            walk.seen.push(Seen {
                dir,
                name: cname.clone(),
                found: Some((id, kind)),
                value: None,
            });
            if kind == sys::S_IFLNK && (!is_last || follow_last) {
                links += 1;
                let value = if links > MAX_LINKS {
                    Err(own(libc::ELOOP))
                } else {
                    link_value(op, obj, path)
                };
                let released = walk.release(obj);
                let value = value?;
                released?;
                if value.first() == Some(&b'/') {
                    // An absolute value starts again at the root.
                    while walk.stack.len() > 1 {
                        let dir = walk.stack.pop().expect("more than the root");
                        walk.release(dir.obj)?;
                    }
                }
                for part in components(&value).rev() {
                    pending.push_front(part);
                }
                walk.seen.last_mut().expect("pushed above").value = Some(value);
                // The path as it stands now: the directories walked so far
                // and what is still to resolve.
                let above: usize = walk.stack.iter().map(|d| d.len).sum();
                let left: usize = pending.iter().map(|p| p.len() + 1).sum();
                if above + left >= sys::DFS_MAX_PATH {
                    return Err(own(libc::ENAMETOOLONG));
                }
                continue;
            }
            if is_last {
                walk.last = Last::Entry { obj, mode };
                walk.name = cname;
                return Ok(walk);
            }
            if kind != sys::S_IFDIR {
                let _ = walk.release(obj);
                return Err(own(libc::ENOTDIR));
            }
            walk.stack.push(Dir {
                obj,
                id,
                len: name_len,
            });
        }
        Ok(walk)
    }

    /// The directory that holds the last component.
    pub(crate) fn parent(&self) -> &Dir {
        self.stack.last().expect("the root is never popped")
    }

    /// The object ids of the directories from the root to the parent of the
    /// last component: the real ancestry, after every link was resolved.
    pub(crate) fn ancestors(&self) -> impl Iterator<Item = ObjectId> + '_ {
        self.stack.iter().map(|d| d.id)
    }

    /// The object id of the root directory.
    pub(crate) fn root_id(&self) -> ObjectId {
        self.stack.first().map_or_else(ObjectId::default, |d| d.id)
    }

    /// Take the directory the path names out of the walk: its last
    /// component, or for [`Last::Parent`] the directory on top of the
    /// stack. The caller owns the handle from here on; after this call the
    /// walk is only good for [`Walk::finish`]. A missing entry is `ENOENT`
    /// and any other kind `ENOTDIR`, both with `what` as their operation.
    pub(crate) fn take_dir(&mut self, what: &'static str, path: &str) -> Result<ObjPtr> {
        match std::mem::replace(&mut self.last, Last::Absent) {
            Last::Absent => Err(Error::dfs(what, libc::ENOENT, path)),
            Last::Entry { obj, mode } if mode & sys::S_IFMT == sys::S_IFDIR => Ok(obj),
            entry @ Last::Entry { .. } => {
                // Released with the rest.
                self.last = entry;
                Err(Error::dfs(what, libc::ENOTDIR, path))
            }
            Last::Parent => Ok(self.stack.pop().expect("the root is there").obj),
        }
    }

    /// The name of the last component in its parent (empty for
    /// [`Last::Parent`]).
    pub(crate) fn name(&self) -> &CStr {
        &self.name
    }

    /// The last component.
    pub(crate) fn last(&self) -> &Last {
        &self.last
    }

    fn release(&self, obj: ObjPtr) -> Result<()> {
        // SAFETY: a handle this walk opened and took out of its own state,
        // so it is released once; the pass of `op` is held.
        let rc = unsafe { self.op.backend().dfs_release(obj.0) };
        if rc != 0 {
            return Err(Error::Dfs {
                op: "dfs_release",
                errno: rc,
                path: None,
            });
        }
        Ok(())
    }

    /// Release every handle and return the first error of a release.
    fn release_all(&mut self) -> Result<()> {
        let mut first = Ok(());
        if let Last::Entry { obj, .. } = std::mem::replace(&mut self.last, Last::Absent) {
            first = self.release(obj);
        }
        while let Some(dir) = self.stack.pop() {
            let r = self.release(dir.obj);
            if first.is_ok() {
                first = r;
            }
        }
        first
    }

    /// Release every handle of the walk; the first failed release is
    /// returned.
    pub(crate) fn finish(mut self) -> Result<()> {
        self.release_all()
    }
}

impl Drop for Walk<'_> {
    fn drop(&mut self) {
        // After `finish` nothing is left. On an error path the handles are
        // released here and the error that ended the walk is the one
        // reported.
        let _ = self.release_all();
    }
}

/// The non-empty components of a path, as owned byte strings.
fn components(path: &[u8]) -> impl DoubleEndedIterator<Item = Vec<u8>> + '_ {
    path.split(|b| *b == b'/')
        .filter(|c| !c.is_empty())
        .map(<[u8]>::to_vec)
}
