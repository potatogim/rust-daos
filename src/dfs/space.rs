// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! A look at the free space before the content of an existing name is at risk.
//!
//! libdfs creates an entry with a request for which the servers look for free
//! space first, and for the name only then. In a pool without space for
//! metadata this request fails and leaves an existing entry alone. The crate
//! looks for the name itself (see `remove::entry_exists`) and does not send the
//! request when it finds one. Without another check it would then empty the
//! file and fail to write the new content, or answer `EEXIST` to a program that
//! removes the old entry and cannot create the new one.

use std::ffi::CStr;

use super::remove::{release, then_released, Failed};
use super::walk::object_id;
use super::{Mount, ObjPtr, Op};
use crate::conn::require;
use crate::error::{DerCode, Error, Result};
use crate::obj::ObjectId;
use crate::sys::api::Group;
use crate::sys::{self, d_iov_t, d_sg_list_t, daos_handle_t, daos_iod_t, daos_recx_t, dfs_obj_t};

/// An akey that no entry has: libdfs uses `DFS_INODE`, `DFS_SLINK` and names
/// that begin with `x:`.
const NO_AKEY: &[u8] = b"rust-daos:no-such-akey";

/// Not meant to be stored. The servers estimate the space and choose the medium
/// from the request, so this is an array value of the size of the entry that
/// libdfs writes (`END_IDX`).
const VALUE: [u8; 88] = [0; 88];

/// `ENOSPC` with `what` as the failed operation when the servers have no space
/// for a change of the entry `name` of `parent` (NULL: the root directory).
///
/// An update of the entry on the condition that it has [`NO_AKEY`]. The servers
/// look for the space first, and then refuse it with `-DER_NONEXIST`, so it
/// changes nothing in either case. This condition includes the one that the
/// entry exists. It has to be the only flag: servers before DAOS 2.8.1 ignore a
/// condition on an akey beside another flag (DAOS-19258). They set one
/// themselves for a directory of an erasure-code class and store the value
/// there, so it is removed again.
///
/// `Ok` does not promise that the entry can be written. Of several replicas the
/// servers return the error of the leading one first, so the refusal of that
/// one hides that another has no space. When libdaos makes a transaction of the
/// update, it looks for the akey itself and sends no update: with two shards on
/// one target while the placement changes, and for a directory of an
/// erasure-code class without a parity shard to lead the request. And it says
/// nothing about the data of a file.
pub(super) fn for_entry(
    mount: &Mount,
    op: &Op<'_>,
    parent: *mut dfs_obj_t,
    name: &CStr,
    what: &'static str,
    path: &str,
) -> std::result::Result<(), Failed> {
    require(op.backend(), Group::Object)?;
    let dir = if parent.is_null() {
        root_id(mount, op, path)?
    } else {
        object_id(op, ObjPtr(parent), path)?
    };
    let coh = {
        let cont = mount.cont.lock().unwrap_or_else(|e| e.into_inner());
        cont.as_ref().ok_or(Error::Closed)?.coh
    };
    let failed = |rc: i32| Error::dfs(what, DerCode::from_rc(rc).to_errno(), path);
    let mut oh = daos_handle_t::default();
    // SAFETY: a live container handle, which the mount holds while the gate is
    // held; out-pointer to a local; ev NULL.
    let rc = unsafe {
        op.backend().daos_obj_open(
            coh,
            dir.raw(),
            sys::DAOS_OO_RW,
            &mut oh,
            std::ptr::null_mut(),
        )
    };
    if rc != 0 {
        return Err(failed(rc).into());
    }
    let mut dkey = iov(name.to_bytes());
    let mut value = iov(&VALUE);
    let mut recx = daos_recx_t {
        rx_idx: 0,
        rx_nr: VALUE.len() as u64,
    };
    let mut iod = daos_iod_t {
        iod_name: iov(NO_AKEY),
        iod_type: sys::DAOS_IOD_ARRAY,
        iod_size: 1,
        iod_flags: 0,
        iod_nr: 1,
        iod_recxs: &mut recx,
    };
    let mut sgl = d_sg_list_t {
        sg_nr: 1,
        sg_nr_out: 0,
        sg_iovs: &mut value,
    };
    // SAFETY: the handle opened above; the descriptors and what they point to
    // live until the blocking call returns, which only reads them; ev NULL.
    let rc = unsafe {
        op.backend().daos_obj_update(
            oh,
            sys::DAOS_TX_NONE,
            sys::DAOS_COND_AKEY_UPDATE,
            &mut dkey,
            1,
            &mut iod,
            &mut sgl,
            std::ptr::null_mut(),
        )
    };
    if rc == 0 {
        // Stored after all. libdfs does not look at an akey of this name and
        // removes it with the entry, so a failure here does no harm.
        // SAFETY: as above; the keys live until the blocking call returns.
        let _ = unsafe {
            op.backend().daos_obj_punch_akeys(
                oh,
                sys::DAOS_TX_NONE,
                sys::DAOS_COND_PUNCH,
                &mut dkey,
                1,
                &mut iod.iod_name,
                std::ptr::null_mut(),
            )
        };
    }
    // SAFETY: the handle opened above, not used again.
    let closed = match unsafe { op.backend().daos_obj_close(oh, std::ptr::null_mut()) } {
        0 => Ok(()),
        rc => Err(failed(rc)),
    };
    if rc == 0 || DerCode::from_rc(rc) == DerCode::NONEXIST {
        return Ok(closed?);
    }
    Err(Failed::new(failed(rc), closed))
}

/// The object id of the root directory. libdfs answers this from its mount.
fn root_id(mount: &Mount, op: &Op<'_>, path: &str) -> Result<ObjectId> {
    let mut root: *mut dfs_obj_t = std::ptr::null_mut();
    // SAFETY: valid dfs_t under the gate; NUL-terminated path; out-pointer to a
    // local; mode and stbuf may be NULL.
    let rc = unsafe {
        op.backend().dfs_lookup(
            op.dfs(),
            c"/".as_ptr(),
            mount.lookup_flags(),
            &mut root,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    if rc != 0 {
        return Err(Error::dfs("dfs_lookup", rc, "/"));
    }
    let id = object_id(op, ObjPtr(root), path);
    then_released(id, release(op, ObjPtr(root), path))
}

fn iov(b: &[u8]) -> d_iov_t {
    d_iov_t {
        iov_buf: b.as_ptr() as *mut _,
        iov_buf_len: b.len(),
        iov_len: b.len(),
    }
}

#[cfg(all(test, feature = "mock"))]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::dfs::{ConnectOptions, Consistency, CreateLayout, Dfs, OpenOptions};
    use crate::mock::MemDfs;
    use crate::ObjectClass;

    const NOSPACE: i32 = -1007;

    /// Mounts of one container without and with DTX.
    fn mounts() -> (Arc<MemDfs>, [Dfs; 2]) {
        let mem = Arc::new(MemDfs::new());
        let mounts = [Consistency::Relaxed, Consistency::Balanced].map(|c| {
            let options = ConnectOptions::new("mock", "mock").consistency(c);
            Dfs::connect_mock_with(mem.clone(), &options).unwrap()
        });
        (mem, mounts)
    }

    fn errno(r: Result<()>, op: &str) -> i32 {
        match r {
            Err(Error::Dfs { op: got, errno, .. }) if got == op => errno,
            other => panic!("{other:?}"),
        }
    }

    type Call = (&'static str, fn(&Dfs, &str) -> Result<()>);

    /// The calls that empty an existing file or answer `EEXIST`.
    const AT_RISK: [Call; 8] = [
        ("dfs_open", |d, p| d.write(p, b"new")),
        ("dfs_open", |d, p| {
            d.write_with(p, b"new", &CreateLayout::default())
        }),
        ("dfs_open", |d, p| d.create(p).map(drop)),
        ("dfs_open", |d, p| d.writer(p).map(drop)),
        ("dfs_open", |d, p| {
            let mut o = OpenOptions::new();
            d.open_with(p, o.write(true).create(true).truncate(true))
                .map(drop)
        }),
        ("dfs_open", |d, p| {
            let mut o = OpenOptions::new();
            d.open_with(p, o.write(true).create_new(true)).map(drop)
        }),
        ("dfs_mkdir", |d, p| d.create_dir(p)),
        ("dfs_mkdir", |d, p| {
            d.create_dir_with(p, ObjectClass::UNKNOWN)
        }),
    ];

    #[test]
    fn a_full_pool_keeps_the_content_of_an_existing_name() {
        let (mem, mounts) = mounts();
        for dfs in &mounts {
            for path in ["/f", "/sub/f"] {
                dfs.write(path, b"content").unwrap();
                for (op, call) in AT_RISK {
                    mem.fail_next("daos_obj_update", NOSPACE);
                    assert_eq!(errno(call(dfs, path), op), libc::ENOSPC);
                    assert_eq!(dfs.read(path).unwrap(), b"content");
                    // Any other failure of the request ends the call as well.
                    mem.fail_next("daos_obj_update", -1011);
                    assert_eq!(errno(call(dfs, path), op), libc::ETIMEDOUT);
                    assert_eq!(dfs.read(path).unwrap(), b"content");
                    mem.fail_next("daos_obj_open", -1009);
                    assert_eq!(errno(call(dfs, path), op), libc::ENOMEM);
                    assert_eq!(dfs.read(path).unwrap(), b"content");
                }
            }
            dfs.remove_file("/f").unwrap();
        }
        assert_eq!(mem.calls("daos_obj_open"), mem.calls("daos_obj_close") + 32);
    }

    /// The name that a replace left is looked at in the same way.
    #[test]
    fn a_full_pool_keeps_what_a_replace_left() {
        let (mem, mounts) = mounts();
        mounts[1].write("/f", b"old").unwrap();
        mounts[1].write("/staged", b"content").unwrap();
        mounts[1].rename("/staged", "/f").unwrap();
        for dfs in &mounts {
            for (op, call) in AT_RISK {
                mem.fail_next("daos_obj_update", NOSPACE);
                assert_eq!(errno(call(dfs, "/f"), op), libc::ENOSPC);
                assert_eq!(dfs.read("/f").unwrap(), b"content");
            }
        }
    }

    /// A library that cannot be asked: refused before anything is emptied.
    #[test]
    fn a_library_without_the_functions_of_the_look_is_refused() {
        let (mem, mounts) = mounts();
        for dfs in &mounts {
            dfs.write("/f", b"content").unwrap();
            for (_, call) in AT_RISK {
                mem.set_missing(Some(Group::Object));
                let r = call(dfs, "/f");
                assert!(matches!(r, Err(Error::MissingSymbol { .. })), "{r:?}");
                mem.set_missing(None);
                mem.set_absent("dfs_obj2id", true);
                let r = call(dfs, "/f");
                assert!(matches!(r, Err(Error::MissingSymbol { .. })), "{r:?}");
                mem.set_absent("dfs_obj2id", false);
                assert_eq!(dfs.read("/f").unwrap(), b"content");
            }
        }
    }

    /// A file in the place of a directory is `EEXIST` for `create_dir_all`.
    #[test]
    fn a_full_pool_keeps_a_file_in_the_place_of_a_directory() {
        let (mem, mounts) = mounts();
        for dfs in &mounts {
            for path in ["/f", "/sub/f"] {
                dfs.write(path, b"content").unwrap();
                mem.fail_next("daos_obj_update", NOSPACE);
                assert_eq!(errno(dfs.create_dir_all(path), "dfs_mkdir"), libc::ENOSPC);
                assert_eq!(errno(dfs.create_dir_all(path), "dfs_mkdir"), libc::EEXIST);
                assert_eq!(dfs.read(path).unwrap(), b"content");
            }
            dfs.remove_file("/f").unwrap();
        }
    }

    /// Without `create` the content is at risk as well.
    #[test]
    fn an_open_that_only_truncates_looks_for_space() {
        let (mem, mounts) = mounts();
        let mut o = OpenOptions::new();
        o.write(true).truncate(true);
        let open = |dfs: &Dfs, path| dfs.open_with(path, &o).map(drop);
        for dfs in &mounts {
            dfs.write("/f", b"content").unwrap();
            mem.fail_next("daos_obj_update", NOSPACE);
            assert_eq!(errno(open(dfs, "/f"), "dfs_open"), libc::ENOSPC);
            assert_eq!(dfs.read("/f").unwrap(), b"content");
            assert_eq!(errno(open(dfs, "/no"), "dfs_open"), libc::ENOENT);
            // After a failed look nothing is opened, whatever is there now.
            for rc in [NOSPACE, -1011] {
                let opens = mem.calls("dfs_open");
                mem.fail_next("daos_obj_update", rc);
                assert_eq!(errno(open(dfs, "/no"), "dfs_open"), libc::ENOENT);
                assert_eq!(mem.calls("dfs_open"), opens);
            }
            let before = mem.calls("daos_obj_update");
            open(dfs, "/f").unwrap();
            assert_eq!(mem.calls("daos_obj_update"), before + 1);
            assert_eq!(dfs.read("/f").unwrap(), b"");
            dfs.remove_file("/f").unwrap();
        }
    }

    /// The servers estimate the space from these arguments.
    #[test]
    fn the_look_asks_for_the_entry_of_libdfs() {
        let (mem, mounts) = mounts();
        for dfs in &mounts {
            for (dir, path) in [("/", "/f"), ("/sub", "/sub/f")] {
                dfs.write(path, b"content").unwrap();
                dfs.write(path, b"new").unwrap();
                let expected = crate::mock::Update {
                    oid: dfs.layout(dir).unwrap().object_id,
                    // Older servers ignore this condition beside another flag.
                    flags: sys::DAOS_COND_AKEY_UPDATE,
                    dkey: b"f".to_vec(),
                    iod_type: sys::DAOS_IOD_ARRAY,
                    iod_size: 1,
                    recxs: vec![(0, 88)],
                };
                assert_eq!(mem.last_update(), Some(expected));
            }
            dfs.remove_file("/f").unwrap();
        }
    }

    /// A server that ignores the condition stores the value. Only that is
    /// removed.
    #[test]
    fn what_the_look_stored_is_removed() {
        let (mem, mounts) = mounts();
        for dfs in &mounts {
            for (dir, path) in [("/", "/f"), ("/sub", "/sub/f")] {
                dfs.write(path, b"content").unwrap();
                let c = dfs.container_handle().unwrap();
                let id = dfs.layout(dir).unwrap().object_id;
                let o = c.object(id, crate::obj::OpenMode::ReadWrite).unwrap();
                let others: [(&[u8], &[u8]); 3] =
                    [(b"f", b"DFS_INODE"), (b"f", b"x:user"), (b"g", NO_AKEY)];
                for (dkey, akey) in others.into_iter().chain([(&b"f"[..], NO_AKEY)]) {
                    o.write_records(None, dkey, akey, 1, 0, b"v").unwrap();
                }
                let there = |dkey: &[u8], akey: &[u8]| {
                    let mut b = [0u8; 1];
                    o.read_records(None, dkey, akey, 1, 0, &mut b).unwrap();
                    &b == b"v"
                };
                mem.fail_next("daos_obj_update", 0);
                dfs.write(path, b"new").unwrap();
                assert!(!there(b"f", NO_AKEY), "{path}");
                assert!(others.iter().all(|(d, a)| there(d, a)), "{path}");
                o.punch(None).unwrap();
                dfs.remove_file(path).unwrap();
            }
        }
    }

    /// A failure to remove it is no failure of the call.
    #[test]
    fn the_look_tries_once_to_remove_what_it_stored() {
        let (mem, mounts) = mounts();
        for dfs in &mounts {
            dfs.write("/f", b"content").unwrap();
            let punches = mem.calls("daos_obj_punch_akeys");
            dfs.write("/f", b"new").unwrap();
            assert_eq!(mem.calls("daos_obj_punch_akeys"), punches);
            for rc in [0, NOSPACE] {
                let punches = mem.calls("daos_obj_punch_akeys");
                mem.fail_next("daos_obj_update", 0);
                mem.fail_next("daos_obj_punch_akeys", rc);
                dfs.write("/f", b"newer").unwrap();
                assert_eq!(mem.calls("daos_obj_punch_akeys"), punches + 1);
                assert_eq!(dfs.read("/f").unwrap(), b"newer");
            }
            dfs.remove_file("/f").unwrap();
        }
        assert_eq!(mem.calls("daos_obj_open"), mem.calls("daos_obj_close"));
    }

    #[test]
    fn the_look_changes_nothing_and_is_made_once_for_an_existing_name() {
        let (mem, mounts) = mounts();
        for dfs in &mounts {
            for (i, (_, call)) in AT_RISK.into_iter().enumerate() {
                let path = format!("/new{i}");
                let before = mem.calls("daos_obj_update");
                call(dfs, &path).unwrap();
                assert_eq!(mem.calls("daos_obj_update"), before, "{path} is new");
                let _ = call(dfs, &path);
                assert_eq!(mem.calls("daos_obj_update"), before + 1, "{path}");
                dfs.remove_all(&path).unwrap();
            }
            dfs.write("/f", b"content").unwrap();
            let before = dfs.metadata("/f").unwrap();
            let updates = mem.calls("daos_obj_update");
            // Nothing is at risk in these.
            dfs.create_dir_all("/d").unwrap();
            dfs.create_dir_all("/d").unwrap();
            let mut o = OpenOptions::new();
            dfs.open_with("/f", o.write(true).create(true)).unwrap();
            dfs.open_with("/f", OpenOptions::new().write(true)).unwrap();
            assert_eq!(mem.calls("daos_obj_update"), updates);
            assert_eq!(errno(dfs.create_dir("/f"), "dfs_mkdir"), libc::EEXIST);
            assert_eq!(dfs.metadata("/f").unwrap(), before);
            assert_eq!(dfs.read("/f").unwrap(), b"content");
            dfs.remove_all("/f").unwrap();
        }
        assert_eq!(mem.calls("daos_obj_open"), mem.calls("daos_obj_close"));
    }
}
