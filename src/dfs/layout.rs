// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Where DFS puts an entry: object id, object class and chunk size
//! (`dfs_obj_get_info`), and the attributes of the mounted container
//! (`dfs_query`).

use super::walk::{object_id, Last, Walk};
use super::{Consistency, Dfs, File, ObjPtr, Op};
use crate::error::{Error, Result};
use crate::obj::{ObjectClass, ObjectId};
use crate::path;
use crate::sys;
use crate::sys::api::opt;

/// The layout of a DFS file or directory.
///
/// `object_id` names the DAOS object behind the entry;
/// [`ObjectId::geometry`] decodes how many redundancy groups it has and how
/// many shards each group holds. `object_class` is the class of that object
/// as its id records it, with the real group count: a file created with
/// `SX` reports a class with the number of groups it got.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Layout {
    /// The object of the entry.
    pub object_id: ObjectId,
    /// The object class of the entry's own object.
    pub object_class: ObjectClass,
    /// For a file its chunk size in bytes; for a directory the chunk size
    /// new files in it get by default.
    pub chunk_size: u64,
    /// For a directory: the object class libdfs reports as the default of
    /// new directories in it. `None` for a file.
    ///
    /// When neither the directory nor the container records a class,
    /// libdfs asks libdaos for the class it would pick, and asks without
    /// the creation hints of the container. In a container created with
    /// hints (for example `dir:max`) a new entry can therefore get another
    /// class than this field says; the class an entry really got is in its
    /// own [`layout`](crate::Dfs::layout).
    pub dir_default_class: Option<ObjectClass>,
    /// For a directory: the object class libdfs reports as the default of
    /// new files in it, with the same reservation about creation hints
    /// (`file:single`, `file:max`). `None` for a file.
    pub file_default_class: Option<ObjectClass>,
}

/// The attributes of a mounted POSIX container, as the loaded library
/// reports them ([`Dfs::attributes`]).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DfsAttributes {
    /// Default chunk size of files, in bytes.
    pub chunk_size: u64,
    /// Default object class of all objects ([`ObjectClass::UNKNOWN`]: none
    /// was set).
    pub object_class: ObjectClass,
    /// Default object class of directories.
    pub dir_object_class: ObjectClass,
    /// Default object class of files.
    pub file_object_class: ObjectClass,
    /// The mode the container was created with:
    /// [`Consistency::Relaxed`] or [`Consistency::Balanced`].
    pub consistency: Consistency,
    /// The creation hints (for example `"file:single,dir:max"`), empty when
    /// none were given.
    pub hints: String,
}

/// What a new file is created with ([`Dfs::write_with`]). Start from
/// [`CreateLayout::default`] and set the fields that matter; an unset field
/// leaves the choice to DFS (the defaults of the parent directory, then
/// those of the container).
///
/// ```
/// let mut layout = daos::CreateLayout::default();
/// layout.object_class = Some(daos::ObjectClass::RP_2G1);
/// layout.chunk_size = Some(4 << 20);
/// ```
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct CreateLayout {
    /// Object class of the file.
    pub object_class: Option<ObjectClass>,
    /// Chunk size of the file in bytes.
    pub chunk_size: Option<u64>,
    /// Permission bits of the file; default 0o644.
    pub mode: Option<u32>,
}

/// `dfs_obj_get_info` on an open entry. `is_dir` says which fields libdfs
/// writes: it leaves the default classes of a file untouched.
pub(crate) fn obj_layout(op: &Op<'_>, obj: ObjPtr, is_dir: bool, path: &str) -> Result<Layout> {
    let mut info = sys::dfs_obj_info_t::zeroed();
    // SAFETY: live handles under the gate; out-pointer to a zeroed local of
    // the layout libdfs writes (older libraries write a prefix of it).
    let rc = unsafe { opt::dfs_obj_get_info(op.backend(), op.dfs(), obj.0, &mut info) }?;
    if rc != 0 {
        return Err(Error::dfs("dfs_obj_get_info", rc, path));
    }
    let mut id = ObjectId::new(info.doi_oid.lo, info.doi_oid.hi);
    if id.is_nil() {
        // DAOS 2.6.0 to 2.6.3 have no id field in the structure.
        id = object_id(op, obj, path)?;
    }
    let default = |id| is_dir.then(|| ObjectClass::from_id(id));
    Ok(Layout {
        object_id: id,
        object_class: ObjectClass::from_id(info.doi_oclass_id),
        chunk_size: info.doi_chunk_size,
        dir_default_class: default(info.doi_dir_oclass_id),
        file_default_class: default(info.doi_file_oclass_id),
    })
}

impl Dfs {
    /// The layout of the file or directory at `path`: its object id, object
    /// class and chunk size, and for a directory the classes new entries in
    /// it get by default.
    ///
    /// Symbolic links are followed, also in the last component, and with
    /// absolute values in any directory: the crate resolves the path one
    /// component at a time (other calls leave that to `dfs_lookup`, which
    /// refuses an absolute link outside the root directory). A link whose
    /// target is missing is `ENOENT`.
    ///
    /// Errors the crate decides itself are [`Error::Dfs`] with `op`
    /// `"layout"`: a missing entry (`ENOENT`), a file used as a directory
    /// (`ENOTDIR`), more than 40 links (`ELOOP`). [`Error::MissingSymbol`]
    /// when the library lacks `dfs_obj_get_info`, `dfs_lookup_rel`,
    /// `dfs_obj2id` or `dfs_get_symlink_value`.
    pub fn layout(&self, path: &str) -> Result<Layout> {
        self.mount.stamp.check()?;
        let p = path::normalize(path)?;
        let op = self.mount.enter()?;
        let walk = Walk::resolve(&self.mount, &op, &p, true, "layout")?;
        let result = match walk.last() {
            Last::Absent => Err(Error::dfs("layout", libc::ENOENT, p.as_str())),
            // The root, or a directory a link value ended on with `..`.
            Last::Parent => obj_layout(&op, walk.parent().obj, true, &p),
            Last::Entry { obj, mode } => {
                let is_dir = mode & sys::S_IFMT == sys::S_IFDIR;
                obj_layout(&op, *obj, is_dir, &p)
            }
        };
        let released = walk.finish();
        let layout = result?;
        released?;
        Ok(layout)
    }

    /// The attributes of the mounted container (`dfs_query`): default chunk
    /// size and object classes, the consistency mode it was created with,
    /// and its creation hints.
    ///
    /// These are the values the loaded library reports, and the two DAOS
    /// lines differ: 2.6 returns the stored attributes, with
    /// [`ObjectClass::UNKNOWN`] for a class that was not set; 2.8 fills an
    /// unset directory or file class with the class the container would
    /// pick, without taking the hints into account. The class and chunk
    /// size an entry really got are in its [`layout`](Dfs::layout).
    ///
    /// [`Error::MissingSymbol`] when the library has no `dfs_query`; a
    /// failure of the call is [`Error::Dfs`] with `op` `"dfs_query"`.
    pub fn attributes(&self) -> Result<DfsAttributes> {
        self.mount.stamp.check()?;
        let op = self.mount.enter()?;
        let mut attr = sys::dfs_attr_t::zeroed();
        // SAFETY: valid dfs_t under the gate; out-pointer to a local of the
        // layout libdfs writes.
        let rc = unsafe { opt::dfs_query(op.backend(), op.dfs(), &mut attr) }?;
        if rc != 0 {
            return Err(Error::Dfs {
                op: "dfs_query",
                errno: rc,
                path: None,
            });
        }
        // The hints end at the first NUL inside their field.
        let hints: Vec<u8> = attr
            .da_hints
            .iter()
            .take_while(|c| **c != 0)
            .map(|c| *c as u8)
            .collect();
        let consistency = if attr.da_mode & sys::DFS_BALANCED as u32 != 0 {
            Consistency::Balanced
        } else {
            Consistency::Relaxed
        };
        Ok(DfsAttributes {
            chunk_size: attr.da_chunk_size,
            object_class: ObjectClass::from_id(attr.da_oclass_id),
            dir_object_class: ObjectClass::from_id(attr.da_dir_oclass_id),
            file_object_class: ObjectClass::from_id(attr.da_file_oclass_id),
            consistency,
            hints: String::from_utf8_lossy(&hints).into_owned(),
        })
    }
}

impl Dfs {
    /// Create or truncate `path` (parents created) and write `data`, like
    /// [`Dfs::write`], with the object class, chunk size and permission
    /// bits of `layout` for a file this call creates.
    ///
    /// The layout applies only at creation: an existing file keeps its
    /// object class, chunk size and mode, and only its content is replaced.
    /// Read the result back with [`Dfs::layout`].
    ///
    /// libdfs prepares the object id for the requested class before it
    /// looks whether the file exists. A class that cannot be used in the
    /// pool (for example more replicas than fault domains) therefore fails
    /// the call also for an existing file, which then keeps its content.
    pub fn write_with(&self, path: &str, data: &[u8], layout: &CreateLayout) -> Result<()> {
        let mut options = super::OpenOptions::new();
        options
            .write(true)
            .create(true)
            .truncate(true)
            .create_parents(true)
            .mode(layout.mode.unwrap_or(0o644))
            .object_class(layout.object_class.map_or(sys::OC_UNKNOWN, |c| c.id()))
            .chunk_size(layout.chunk_size.unwrap_or(0));
        let f = self.open_with(path, &options)?;
        f.write_all_at(data, 0)?;
        f.close()
    }
}

impl File {
    /// The layout of this file: object id, object class and chunk size
    /// (`dfs_obj_get_info` on the open handle; no request to the servers).
    /// The two default classes are `None`.
    pub fn layout(&self) -> Result<Layout> {
        self.mount.stamp.check()?;
        let op = self.mount.enter()?;
        obj_layout(&op, self.obj, false, &self.path)
    }
}

#[cfg(all(test, feature = "mock"))]
mod tests {
    use super::*;
    use crate::cont::{Container, ContainerOptions};
    use crate::dfs::{ConnectOptions, EffectiveConsistency, FileType, MountOptions};
    use crate::mock::{MemDfs, PosixAttr};
    use std::sync::Arc;

    #[test]
    fn layout_follows_links_from_any_directory() {
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        dfs.write("/data/f", b"payload").unwrap();
        dfs.create_dir("/sub").unwrap();
        mem.symlink(&dfs, "/sub/abs", "/data/f");
        mem.symlink(&dfs, "/sub/rel", "../data/f");
        mem.symlink(&dfs, "/sub/absdir", "/data");
        mem.symlink(&dfs, "/sub/reldir", "../data");
        mem.symlink(&dfs, "/sub/dangling", "nowhere");
        mem.symlink(&dfs, "/sub/up", "..");
        mem.symlink(&dfs, "/sub/root", "/");
        mem.symlink(&dfs, "/sub/chain", "abs");
        mem.symlink(&dfs, "/top", "/data/f");
        let open = mem.open_objects();
        let file = dfs.layout("/data/f").unwrap();
        let dir = dfs.layout("/data").unwrap();
        assert!(file.dir_default_class.is_none() && file.file_default_class.is_none());
        assert!(dir.dir_default_class.is_some() && dir.file_default_class.is_some());
        assert_ne!(file.object_id, dir.object_id);
        // A link in the last component is followed, whatever its value and
        // wherever it is.
        for through in ["/sub/abs", "/sub/rel", "/top", "/sub/chain"] {
            assert_eq!(dfs.layout(through).unwrap(), file, "{through}");
        }
        // A link in the middle as well.
        for through in ["/sub/absdir/f", "/sub/reldir/f", "/sub/up/data/f"] {
            assert_eq!(dfs.layout(through).unwrap(), file, "{through}");
        }
        for through in ["/sub/absdir", "/sub/reldir", "/sub/up/data"] {
            assert_eq!(dfs.layout(through).unwrap(), dir, "{through}");
        }
        // Links that end on a directory of the walk itself.
        let root = dfs.layout("/").unwrap();
        assert_eq!(dfs.layout("/sub/up").unwrap(), root);
        assert_eq!(dfs.layout("/sub/root").unwrap(), root);
        assert!(root.dir_default_class.is_some());
        let errno = |r: Result<Layout>, op: &str| match r {
            Err(Error::Dfs { op: got, errno, .. }) if got == op => errno,
            other => panic!("{other:?}"),
        };
        assert_eq!(errno(dfs.layout("/sub/dangling"), "layout"), libc::ENOENT);
        assert_eq!(errno(dfs.layout("/sub/missing"), "layout"), libc::ENOENT);
        assert_eq!(errno(dfs.layout("/data/f/x"), "layout"), libc::ENOTDIR);
        assert_eq!(
            errno(dfs.layout("/sub/dangling/x"), "dfs_lookup_rel"),
            libc::ENOENT
        );
        // Every handle of the walks was released.
        assert_eq!(mem.open_objects(), open);

        // The calls that leave the path to libdfs see the link itself in
        // the last component, and fail on an absolute link in the middle
        // of a path below the root directory.
        assert_eq!(
            dfs.metadata("/sub/abs").unwrap().file_type(),
            FileType::Symlink
        );
        assert_eq!(
            dfs.metadata("/sub/absdir/f").unwrap_err().raw_os_error(),
            Some(libc::EINVAL)
        );
        assert_eq!(
            dfs.read_dir("/sub/absdir").unwrap_err().raw_os_error(),
            Some(libc::EINVAL)
        );
        assert_eq!(dfs.read("/sub/reldir/f").unwrap(), b"payload");
        // A handle keeps reporting the layout of its object.
        let f = dfs.open("/data/f").unwrap();
        let ids = mem.calls("dfs_obj2id");
        assert_eq!(f.layout().unwrap(), file);
        assert_eq!(mem.calls("dfs_obj2id"), ids, "the id came with the info");
        // Without the function, the calls say so.
        mem.set_absent("dfs_obj_get_info", true);
        for r in [dfs.layout("/data/f"), f.layout()] {
            match r {
                Err(Error::MissingSymbol { name, .. }) => assert_eq!(name, "dfs_obj_get_info"),
                other => panic!("{other:?}"),
            }
        }
    }

    #[test]
    fn a_class_sized_by_the_pool_is_usable() {
        // RP_XSF has no replica count of its own.
        let xsf = ObjectClass::from_id(80);
        let mem = Arc::new(MemDfs::new());
        mem.add_container_with(
            "xsf",
            PosixAttr {
                file_oclass: xsf.id(),
                ..PosixAttr::default()
            },
        );
        // As the file class of the container.
        let dfs = Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("p", "xsf")).unwrap();
        dfs.write("/f", b"x").unwrap();
        dfs.write("/f", b"again").unwrap();
        assert_eq!(dfs.read("/f").unwrap(), b"again");
        // Named in the call, in a container without a class.
        let plain = Dfs::connect_mock(Arc::new(MemDfs::new())).unwrap();
        let class = |c| CreateLayout {
            object_class: Some(c),
            ..CreateLayout::default()
        };
        plain.write_with("/g", b"y", &class(xsf)).unwrap();
        assert_eq!(plain.read("/g").unwrap(), b"y");
        // An id that is no class is still refused.
        let none = class(ObjectClass::from_id(51));
        assert!(plain.write_with("/h", b"z", &none).is_err());
        assert!(!plain.exists("/h").unwrap());
    }

    #[test]
    fn attributes_report_what_the_library_returns() {
        let mem = Arc::new(MemDfs::new());
        // A container created balanced, with a chunk size and hints, and
        // without a directory or file class.
        mem.add_container_with(
            "attrs",
            PosixAttr {
                mode: sys::DFS_BALANCED as u32,
                chunk_size: 4096,
                hints: b"file:single,dir:max".to_vec(),
                ..PosixAttr::default()
            },
        );
        let cont = Container::open_mock(mem.clone(), &ContainerOptions::new("p", "attrs")).unwrap();
        let dfs = cont.mount_dfs().unwrap();
        // The request and the creation mode are different things.
        assert_eq!(dfs.requested_consistency(), Consistency::Auto);
        assert_eq!(dfs.effective_consistency(), EffectiveConsistency::Dtx);
        // As DAOS 2.6 answers: the stored values, unset classes as 0.
        mem.set_query_as_stored(true);
        let a = dfs.attributes().unwrap();
        assert_eq!(a.consistency, Consistency::Balanced);
        assert_eq!(a.chunk_size, 4096);
        assert_eq!(a.hints, "file:single,dir:max");
        assert_eq!(a.object_class, ObjectClass::UNKNOWN);
        assert_eq!(a.dir_object_class, ObjectClass::UNKNOWN);
        assert_eq!(a.file_object_class, ObjectClass::UNKNOWN);
        // As DAOS 2.8 answers: the two classes filled in.
        mem.set_query_as_stored(false);
        let b = dfs.attributes().unwrap();
        assert_eq!(b.object_class, ObjectClass::UNKNOWN);
        assert_eq!(b.dir_object_class, ObjectClass::S1);
        assert_eq!(b.file_object_class, ObjectClass::SX);
        assert_eq!(
            (b.chunk_size, b.hints.as_str()),
            (4096, "file:single,dir:max")
        );
        // Every call asks again.
        let queries = mem.calls("dfs_query");
        dfs.attributes().unwrap();
        assert_eq!(mem.calls("dfs_query"), queries + 1);
        // A new file has the chunk size of the container.
        dfs.write("/f", b"x").unwrap();
        assert_eq!(dfs.layout("/f").unwrap().chunk_size, 4096);

        // A failing query is an error here.
        mem.fail_next("dfs_query", libc::EIO);
        match dfs.attributes() {
            Err(Error::Dfs {
                op: "dfs_query",
                errno: libc::EIO,
                path: None,
            }) => {}
            other => panic!("{other:?}"),
        }
        mem.set_absent("dfs_query", true);
        match dfs.attributes() {
            Err(Error::MissingSymbol { name, .. }) => assert_eq!(name, "dfs_query"),
            other => panic!("{other:?}"),
        }
        // At a mount it only leaves the mode unknown.
        let balanced = MountOptions::new().consistency(Consistency::Balanced);
        let second = cont.mount_dfs_with(&balanced).unwrap();
        assert_eq!(
            second.effective_consistency(),
            EffectiveConsistency::Unknown
        );
        mem.set_absent("dfs_query", false);
        assert_eq!(
            second.attributes().unwrap().consistency,
            Consistency::Balanced
        );

        // A container created relaxed with classes of its own.
        mem.add_container_with(
            "classes",
            PosixAttr {
                oclass: ObjectClass::RP_2G1.id(),
                dir_oclass: ObjectClass::RP_3G1.id(),
                ..PosixAttr::default()
            },
        );
        let other = Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("p", "classes"));
        let other = other.unwrap();
        let c = other.attributes().unwrap();
        assert_eq!(c.consistency, Consistency::Relaxed);
        assert_eq!(c.object_class, ObjectClass::RP_2G1);
        assert_eq!(c.dir_object_class, ObjectClass::RP_3G1);
        assert_eq!(c.file_object_class, ObjectClass::SX);
        assert_eq!(c.hints, "");
        assert_eq!(c.chunk_size, 1 << 20);
        let root = other.layout("/").unwrap();
        assert_eq!(root.dir_default_class, Some(ObjectClass::RP_3G1));
        assert_eq!(root.file_default_class, Some(ObjectClass::RP_2G1));
    }
}
