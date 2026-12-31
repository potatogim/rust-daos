// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Resolution of a path one component at a time, for the calls that must
//! see every directory on the way themselves: a move needs the object ids of
//! both parents and of every ancestor of the destination, and the layout of
//! a path follows links that `dfs_lookup` refuses.
//!
//! The walk never uses the directory handle cache. Every handle it opens is
//! released when the [`Walk`] is finished or dropped, under the operation
//! pass of the caller.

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
    /// The directory reached after 0, 1, ... components of the path as it
    /// was given, up to the parent of the last one.
    reached: Vec<ObjectId>,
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
            reached: Vec::new(),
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
        let given = pending.len();
        while !pending.is_empty() {
            // Nothing is left of a link value in front of the next component
            // of the path.
            if pending.len() + walk.reached.len() == given {
                walk.reached.push(walk.parent().id);
            }
            let name = pending.pop_front().expect("not empty");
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
            let parent = walk.stack.last().expect("the root is never popped").obj;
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
                walk.last = Last::Absent;
                walk.name = cname;
                return Ok(walk);
            }
            if rc != 0 {
                return Err(Error::dfs("dfs_lookup_rel", rc, path));
            }
            let obj = ObjPtr(obj);
            let kind = mode & sys::S_IFMT;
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
                walk.release(obj)?;
                return Err(own(libc::ENOTDIR));
            }
            // Owned by the walk before its id is read.
            walk.stack.push(Dir {
                obj,
                id: ObjectId::default(),
                len: name_len,
            });
            let id = object_id(op, obj, path)?;
            walk.stack.last_mut().expect("just pushed").id = id;
        }
        Ok(walk)
    }

    /// The directory that holds the last component.
    pub(crate) fn parent(&self) -> &Dir {
        self.stack.last().expect("the root is never popped")
    }

    /// Whether the components that the paths of both walks begin with led
    /// both to the same directories. They do not when another client replaced
    /// a link or a directory on the way between the walks.
    pub(crate) fn agrees_with(
        &self,
        other: &Walk<'_>,
        path: &str,
        other_path: &str,
    ) -> Result<bool> {
        let same = components(path.as_bytes())
            .zip(components(other_path.as_bytes()))
            .take_while(|(a, b)| a == b)
            .count();
        // One directory more than components, the root.
        let mut both = self.reached.iter().zip(&other.reached).take(same + 1);
        if both.any(|(a, b)| a != b) {
            return Ok(false);
        }
        // The last component of one path in the middle of the other.
        Ok(
            self.last_is(other.reached.get(self.reached.len()), same, path)?
                && other.last_is(self.reached.get(other.reached.len()), same, other_path)?,
        )
    }

    /// Whether the last component of `path` is the directory `dir`, which
    /// another walk reached by it. `true` when `path` has more than the `same`
    /// components that both have, or `dir` is `None`: the other walk did not
    /// pass there. A link is not followed here, and is `true` as well.
    fn last_is(&self, dir: Option<&ObjectId>, same: usize, path: &str) -> Result<bool> {
        let Some(dir) = dir.filter(|_| self.reached.len() == same) else {
            return Ok(true);
        };
        match &self.last {
            Last::Entry { obj, mode } => match mode & sys::S_IFMT {
                sys::S_IFDIR => Ok(object_id(self.op, *obj, path)? == *dir),
                sys::S_IFLNK => Ok(true),
                _ => Ok(false),
            },
            Last::Absent => Ok(false),
            Last::Parent => Ok(true),
        }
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
