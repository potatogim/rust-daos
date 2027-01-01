// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Where DFS puts an entry: object id, object class and chunk size
//! (`dfs_obj_get_info`), and the attributes of the mounted container
//! (`dfs_query`).

use super::remove::MAX_ATTEMPTS;
use super::walk::{object_id, resolve_twice, Last, Walk};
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

/// What a new file is created with ([`Dfs::write_with`]).
///
/// Start from [`CreateLayout::default`] and set the fields that matter. An
/// unset class or chunk size leaves the choice to DFS (the defaults of the
/// parent directory, then those of the container); an unset mode is 0o644.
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

/// Defaults for the entries created in a directory from now on
/// ([`Dfs::set_dir_defaults`]). Start from [`DirDefaults::default`] and set
/// what is to change; a field left `None` is not touched.
///
/// A directory records one object class. A create below it uses that class
/// for a new file and for a new sub-directory before it looks at the
/// container, and a new sub-directory starts with the defaults of its
/// parent. For a sub-directory an erasure-code class is not used: DAOS
/// 2.6.5 and 2.8 give it the directory class of the container instead.
///
/// The reset values:
///
/// - `object_class: Some(ObjectClass::UNKNOWN)` records the directory class
///   of the container on the directory. When the container was created
///   with a directory class and a different file class, new files below
///   the directory then get the directory class: the reset does not bring
///   back separate defaults per kind. When the container has no directory
///   class of its own, nothing is recorded and both kinds fall back to the
///   choice of the container.
/// - `chunk_size: Some(0)` records the chunk size of the container, the
///   value a create would have fallen back to.
///
/// ```
/// let mut defaults = daos::DirDefaults::default();
/// defaults.object_class = Some(daos::ObjectClass::RP_2G1);
/// defaults.chunk_size = Some(4 << 20);
/// ```
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct DirDefaults {
    /// Object class of new files and sub-directories.
    pub object_class: Option<ObjectClass>,
    /// Chunk size of new files, in bytes.
    pub chunk_size: Option<u64>,
}

/// The refusal of the calls that set directory options on a library line
/// they were not run on.
fn require_dir_options(op_backend: &dyn crate::sys::api::Raw) -> Result<()> {
    if op_backend.line().offers_dir_options() {
        Ok(())
    } else {
        Err(Error::Unsupported {
            what: "directory classes and defaults with this libdfs (DAOS 2.6.4 or newer is needed)",
        })
    }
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
    /// Symbolic links are followed, also in the last component. A link whose
    /// target is missing is `ENOENT`.
    ///
    /// Errors the crate decides itself are [`Error::Dfs`] with `op`
    /// `"layout"`: a missing entry (`ENOENT`), a file used as a directory
    /// (`ENOTDIR`), more than 40 links (`ELOOP`). [`Error::MissingSymbol`]
    /// when the library lacks `dfs_obj_get_info`, `dfs_lookup_rel`,
    /// `dfs_obj2id` or `dfs_get_symlink_value`.
    ///
    /// ```no_run
    /// # fn f(dfs: &daos::Dfs) -> daos::Result<()> {
    /// let layout = dfs.layout("/data/model.bin")?;
    /// if let Some(g) = layout.object_id.geometry() {
    ///     println!(
    ///         "{:?}: {} groups of {} shards, chunks of {} bytes",
    ///         g.redundancy, g.groups, g.shards_per_group, layout.chunk_size
    ///     );
    /// }
    /// # Ok(()) }
    /// ```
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
    /// The layout applies only at creation: an existing file keeps its object
    /// class, chunk size and mode, and only its content is replaced, as by
    /// [`Dfs::write`] (which also says what an error leaves). Read the result
    /// back with [`Dfs::layout`].
    ///
    /// A class that cannot be used in the pool (for example more replicas
    /// than fault domains) fails the call for a new file, which is then not
    /// created. One with as many groups as fit (`SX`, `*_GX`) can instead end
    /// the process in a pool that has lost targets, see "Known limitations" in
    /// the README. For an existing file the class is not looked at.
    ///
    /// ```no_run
    /// # fn f(dfs: &daos::Dfs, data: &[u8]) -> daos::Result<()> {
    /// dfs.create_dir("/daos-example")?; // fails when the name is taken
    /// let mut layout = daos::CreateLayout::default();
    /// layout.object_class = Some(daos::ObjectClass::RP_2G1);
    /// layout.chunk_size = Some(4 << 20);
    /// dfs.write_with("/daos-example/index.bin", data, &layout)?;
    /// assert_eq!(dfs.layout("/daos-example/index.bin")?.chunk_size, 4 << 20);
    /// # Ok(()) }
    /// ```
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

impl Dfs {
    /// Create a directory whose own object has class `class` (mode 0755).
    /// The parent must exist; an existing entry is an error as in
    /// [`create_dir`](Dfs::create_dir). [`ObjectClass::UNKNOWN`] inherits, as
    /// `create_dir` does.
    ///
    /// The class is that of the directory object, which holds the entries.
    /// It does not set the default for files created in the directory; that
    /// is [`set_dir_defaults`](Dfs::set_dir_defaults).
    ///
    /// [`Error::Unsupported`] for an erasure-code class, and with a libdfs
    /// older than DAOS 2.6.4. A directory of an erasure-code class that
    /// another program made can be used and listed; a listing of it keeps
    /// memory in libdaos until it reaches its end (see
    /// [`ReadDir`](crate::ReadDir)).
    pub fn create_dir_with(&self, path: &str, class: ObjectClass) -> Result<()> {
        self.mount.stamp.check()?;
        let p = path::normalize(path)?;
        if p == "/" {
            return Err(Error::dfs("dfs_mkdir", libc::EEXIST, p));
        }
        require_dir_options(self.mount.backend.as_ref())?;
        if class.is_erasure_coded() {
            return Err(Error::Unsupported {
                what: "a directory whose own object class is an erasure-code class",
            });
        }
        let op = self.mount.enter()?;
        self.mkdir_one(&op, &p, class.id(), true)
    }

    /// Change the defaults that new entries of the directory `path` get:
    /// the object class of new files and sub-directories, and the chunk
    /// size of new files. Entries that exist keep what they have. See
    /// [`DirDefaults`] for the two reset values.
    ///
    /// libdfs changes each of the two with a call of its own
    /// (`dfs_obj_set_oclass`, then `dfs_obj_set_chunk_size`). When the
    /// second fails, the first stays applied; the error names the failing
    /// call in its `op`. With both fields `None` the call only checks that
    /// `path` is a directory.
    ///
    /// Symbolic links in `path` are followed by the crate, also in the last
    /// component and with absolute values in any directory. The path is resolved
    /// twice. When the results do not fit together, another client has changed the
    /// path, and the call begins again. After four such attempts it fails with
    /// `EAGAIN` and has changed nothing. A change that is undone between the
    /// lookups can stay unnoticed.
    ///
    /// Do not let another client replace the directory during the call: libdfs
    /// writes both values by the name, to whatever has it by then. A file gets
    /// the chunk size recorded as its own. When that is not the one it was
    /// written with, its data cannot be read correctly any more.
    ///
    /// The defaults of the container root cannot be changed:
    /// [`Error::Unsupported`], also through a symbolic link that leads to
    /// the root. Every mount keeps its own copy of the root's defaults,
    /// which libdfs updates only for the mount the change was made on and
    /// without a lock, so other mounts of the container would keep creating
    /// root-level entries with the old values. The defaults of the root are
    /// those the container was created with (its classes, chunk size and
    /// hints).
    ///
    /// On DAOS 2.6 an erasure-code class is refused with
    /// [`Error::Unsupported`]: 2.6.4 would use it for new sub-directories
    /// as well. On 2.8 it is accepted; new files get it and new
    /// sub-directories the directory class of the container.
    ///
    /// Calls that create an entry look its directory up every time, so the next
    /// one sees the new defaults, also in another process. Up to version 0.2.2 of
    /// this crate a mount in another process can keep using the old ones, and
    /// other programs can do so as long as they have the directory open.
    ///
    /// Other errors: a read-only mount (`EPERM`); the last component of
    /// `path` missing (`ENOENT`) or `path` not a directory (`ENOTDIR`),
    /// both with `op` `"set_dir_defaults"`; a component before the last
    /// missing (`ENOENT` with `op` `"dfs_lookup_rel"`); a directory that has
    /// just replaced another one (`ENOENT` with `op` `"dfs_obj_set_oclass"` or
    /// `"dfs_obj_set_chunk_size"`, for some time and on every mount, see
    /// "Names that a replace leaves" at [`rename`](Dfs::rename)); a pool without
    /// free space for metadata (`ENOSPC` with the same `op`, also for such a
    /// directory); a libdfs older than DAOS 2.6.4 ([`Error::Unsupported`]);
    /// [`Error::MissingSymbol`] when a function the call needs is absent,
    /// checked before the first change.
    pub fn set_dir_defaults(&self, path: &str, defaults: &DirDefaults) -> Result<()> {
        let mount = &self.mount;
        mount.stamp.check()?;
        if mount.read_only {
            return Err(Error::dfs("dfs_obj_set_oclass", libc::EPERM, path));
        }
        let backend = mount.backend.as_ref();
        require_dir_options(backend)?;
        let class = defaults.object_class;
        if backend.line() == sys::Line::V26 && class.is_some_and(|c| c.is_erasure_coded()) {
            return Err(Error::Unsupported {
                what: "an erasure-code class as the default of a directory on DAOS 2.6",
            });
        }
        let p = path::normalize(path)?;
        let changes = class.is_some() || defaults.chunk_size.is_some();
        let op = mount.enter()?;
        // Every function the call will use, before the first change.
        let needed = [
            (changes, "dfs_obj2id"),
            (class.is_some(), "dfs_obj_set_oclass"),
            (defaults.chunk_size.is_some(), "dfs_obj_set_chunk_size"),
        ];
        for (used, name) in needed {
            if let Some(e) = backend.lacks(name).filter(|_| used) {
                return Err(e);
            }
        }
        // A handle of its own, never the cached one: libdfs addresses the
        // entry by the directory and the name the handle was opened
        // through. The path is resolved here and not by `dfs_lookup`,
        // which fails with `ENOTSUP` for a link that ends in `..` and does
        // not close the directory object it had opened.
        let what = "set_dir_defaults";
        let walks = (0..MAX_ATTEMPTS)
            .find_map(|_| resolve_twice(mount, &op, &[&p], true, what).transpose())
            .unwrap_or_else(|| Err(Error::dfs(what, libc::EAGAIN, p.as_str())))?;
        let mut walk = walks.into_iter().next().expect("a walk for the path");
        let root_id = walk.root_id();
        let dir = mount.adopt_dir(walk.take_dir("set_dir_defaults", &p)?);
        walk.finish()?;
        if !changes {
            return Ok(());
        }
        if object_id(&op, dir.obj, &p)? == root_id {
            return Err(Error::Unsupported {
                what: "changing the defaults of the container root",
            });
        }
        let result = apply_defaults(&op, dir.obj, defaults, &p);
        // Whatever libdfs answered: cached handles of this directory, in
        // any mount of the backend, still carry the old defaults.
        backend
            .registry()
            .dir_epoch
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        result
    }
}

/// The setters of [`Dfs::set_dir_defaults`], class first.
fn apply_defaults(op: &Op<'_>, dir: ObjPtr, defaults: &DirDefaults, path: &str) -> Result<()> {
    if let Some(class) = defaults.object_class {
        // SAFETY: live handles under the gate; flags are not used by libdfs.
        let rc = unsafe { opt::dfs_obj_set_oclass(op.backend(), op.dfs(), dir.0, 0, class.id()) }?;
        if rc != 0 {
            return Err(Error::dfs("dfs_obj_set_oclass", rc, path));
        }
    }
    if let Some(size) = defaults.chunk_size {
        // SAFETY: as above.
        let rc = unsafe { opt::dfs_obj_set_chunk_size(op.backend(), op.dfs(), dir.0, 0, size) }?;
        if rc != 0 {
            return Err(Error::dfs("dfs_obj_set_chunk_size", rc, path));
        }
    }
    Ok(())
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

    /// Both setters are conditional requests, on every mount.
    #[test]
    fn a_directory_that_replaced_another_takes_no_defaults_yet() {
        let mem = Arc::new(MemDfs::new());
        let options = ConnectOptions::new("mock", "mock");
        let plain = Dfs::connect_mock_with(mem.clone(), &options).unwrap();
        let options = options.consistency(crate::Consistency::Balanced);
        let dtx = Dfs::connect_mock_with(mem.clone(), &options).unwrap();
        dtx.create_dir("/new").unwrap();
        dtx.create_dir("/d").unwrap();
        dtx.rename_dir("/new", "/d").unwrap();
        let before = dtx.layout("/d").unwrap();
        for dfs in [&plain, &dtx] {
            for (wanted, setter) in [
                (defaults(Some(ObjectClass::S1), None), "dfs_obj_set_oclass"),
                (defaults(None, Some(1 << 16)), "dfs_obj_set_chunk_size"),
            ] {
                match dfs.set_dir_defaults("/d", &wanted) {
                    Err(Error::Dfs { op, errno, .. }) => {
                        assert_eq!((op, errno), (setter, libc::ENOENT))
                    }
                    other => panic!("{other:?}"),
                }
            }
        }
        let after = dtx.layout("/d").unwrap();
        assert_eq!(after.file_default_class, before.file_default_class);
        assert_eq!(after.chunk_size, before.chunk_size);
    }

    /// The servers forget the container handle before one of the setters. This one fails,
    /// and what the mount and an open file keep can still be read.
    #[test]
    fn defaults_are_not_set_through_a_handle_that_is_gone() {
        for setter in ["dfs_obj_set_oclass", "dfs_obj_set_chunk_size"] {
            let mem = Arc::new(MemDfs::new());
            let dfs = Dfs::connect_mock(mem.clone()).unwrap();
            dfs.create_dir("/d").unwrap();
            dfs.write("/f", b"x").unwrap();
            let file = dfs.open("/f").unwrap();
            let (attributes, layout) = (dfs.attributes().unwrap(), file.layout().unwrap());
            let before = dfs.layout("/d").unwrap();
            let wanted = defaults(Some(ObjectClass::RP_2G1), Some(8192));
            let r = std::thread::scope(|s| {
                let paused = mem.pause_next(setter);
                let set = s.spawn(|| dfs.set_dir_defaults("/d", &wanted));
                assert!(paused.wait_entered(std::time::Duration::from_secs(60)));
                mem.evict_container_handles();
                paused.release();
                set.join().unwrap()
            });
            match r {
                Err(Error::Dfs { op, errno, .. }) => {
                    assert_eq!((op, errno), (setter, libc::EINVAL))
                }
                other => panic!("{other:?}"),
            }
            assert_eq!(dfs.attributes().unwrap(), attributes);
            assert_eq!(file.layout().unwrap(), layout);
            // The containers of the stand-in have the same files.
            let other = ConnectOptions::new("mock", "other");
            let other = Dfs::connect_mock_with(mem.clone(), &other).unwrap();
            let after = other.layout("/d").unwrap();
            assert_eq!(after.chunk_size, before.chunk_size);
            let first = setter == "dfs_obj_set_oclass";
            assert_eq!(after.file_default_class == before.file_default_class, first);
        }
    }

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

        // Other calls see the link itself in the last component, and go
        // through one in the middle in the same way.
        assert_eq!(
            dfs.metadata("/sub/abs").unwrap().file_type(),
            FileType::Symlink
        );
        for through in ["/sub/absdir", "/sub/reldir", "/sub/up/data"] {
            let path = format!("{through}/f");
            assert_eq!(dfs.metadata(&path).unwrap().len(), 7, "{path}");
            assert_eq!(dfs.read(&path).unwrap(), b"payload", "{path}");
            let listed = dfs.read_dir(through).unwrap().map(|e| e.unwrap());
            let listed: Vec<_> = listed.map(|e| e.file_name().to_owned()).collect();
            assert_eq!(listed, ["f"], "{through}");
        }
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

    fn defaults(class: Option<ObjectClass>, chunk_size: Option<u64>) -> DirDefaults {
        DirDefaults {
            object_class: class,
            chunk_size,
        }
    }

    fn is_unsupported<T: std::fmt::Debug>(r: Result<T>) {
        assert!(matches!(r, Err(Error::Unsupported { .. })), "{r:?}");
    }

    #[test]
    fn directory_defaults_apply_to_new_children() {
        let mem = Arc::new(MemDfs::new());
        let a = Dfs::connect_mock(mem.clone()).unwrap();
        let balanced = ConnectOptions::new("mock", "mock").consistency(Consistency::Balanced);
        let b = Dfs::connect_mock_with(mem.clone(), &balanced).unwrap();
        a.write("/d/old", b"old").unwrap();
        // Both mounts cache /d.
        a.metadata("/d/old").unwrap();
        b.metadata("/d/old").unwrap();
        let old = a.layout("/d/old").unwrap();
        let dir_before = a.layout("/d").unwrap();
        assert_eq!(dir_before.file_default_class, Some(ObjectClass::SX));

        a.set_dir_defaults("/d", &defaults(Some(ObjectClass::RP_2G1), Some(8192)))
            .unwrap();
        assert_eq!(mem.calls("dfs_obj_set_oclass"), 1);
        assert_eq!(mem.calls("dfs_obj_set_chunk_size"), 1);
        // The directory reports them for both kinds of new entries.
        let dir = a.layout("/d").unwrap();
        assert_eq!(dir.dir_default_class, Some(ObjectClass::RP_2G1));
        assert_eq!(dir.file_default_class, Some(ObjectClass::RP_2G1));
        assert_eq!(dir.chunk_size, 8192);
        assert_eq!(dir.object_id, dir_before.object_id);
        assert_eq!(dir.object_class, dir_before.object_class);
        // New entries through either mount have them, although both had a
        // handle of the directory in their caches.
        for (dfs, tag) in [(&a, "a"), (&b, "b")] {
            let file = format!("/d/new-{tag}");
            let sub = format!("/d/sub-{tag}");
            dfs.write(&file, b"new").unwrap();
            dfs.create_dir(&sub).unwrap();
            let f = dfs.layout(&file).unwrap();
            assert_eq!(f.object_class, ObjectClass::RP_2G1, "{tag}");
            assert_eq!(f.chunk_size, 8192, "{tag}");
            let s = dfs.layout(&sub).unwrap();
            assert_eq!(s.object_class, ObjectClass::RP_2G1, "{tag}");
            // A sub-directory starts with the defaults of its parent.
            assert_eq!(s.file_default_class, Some(ObjectClass::RP_2G1), "{tag}");
            assert_eq!(s.chunk_size, 8192, "{tag}");
            dfs.write(&format!("{sub}/deep"), b"x").unwrap();
            let deep = dfs.layout(&format!("{sub}/deep")).unwrap();
            assert_eq!(deep.object_class, ObjectClass::RP_2G1, "{tag}");
        }
        // What existed keeps its layout, and the call's own values win.
        assert_eq!(a.layout("/d/old").unwrap(), old);
        let own = CreateLayout {
            object_class: Some(ObjectClass::RP_3G1),
            chunk_size: Some(4096),
            mode: None,
        };
        a.write_with("/d/own", b"x", &own).unwrap();
        let l = a.layout("/d/own").unwrap();
        assert_eq!((l.object_class, l.chunk_size), (ObjectClass::RP_3G1, 4096));
        // One field alone leaves the other.
        b.set_dir_defaults("/d", &defaults(None, Some(1 << 16)))
            .unwrap();
        assert_eq!(mem.calls("dfs_obj_set_oclass"), 1);
        a.write("/d/third", b"x").unwrap();
        let third = a.layout("/d/third").unwrap();
        assert_eq!(
            (third.object_class, third.chunk_size),
            (ObjectClass::RP_2G1, 1 << 16)
        );
        // Nothing to change: only the kind of the path is checked.
        let calls = mem.calls("dfs_obj_set_oclass") + mem.calls("dfs_obj_set_chunk_size");
        a.set_dir_defaults("/d", &DirDefaults::default()).unwrap();
        a.set_dir_defaults("/", &DirDefaults::default()).unwrap();
        assert_eq!(
            a.set_dir_defaults("/d/old", &DirDefaults::default())
                .unwrap_err()
                .raw_os_error(),
            Some(libc::ENOTDIR)
        );
        assert!(a
            .set_dir_defaults("/missing", &defaults(None, Some(1)))
            .unwrap_err()
            .is_not_found());
        assert_eq!(
            mem.calls("dfs_obj_set_oclass") + mem.calls("dfs_obj_set_chunk_size"),
            calls
        );
        // A read-only mount changes nothing.
        let ro = ConnectOptions::new("mock", "mock").read_only(true);
        let ro = Dfs::connect_mock_with(mem.clone(), &ro).unwrap();
        let e = ro
            .set_dir_defaults("/d", &defaults(None, Some(4096)))
            .unwrap_err();
        assert_eq!(e.raw_os_error(), Some(libc::EPERM));
        assert_eq!(
            mem.calls("dfs_obj_set_oclass") + mem.calls("dfs_obj_set_chunk_size"),
            calls
        );
    }

    #[test]
    fn root_defaults_are_not_changed() {
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        dfs.create_dir("/d").unwrap();
        mem.symlink(&dfs, "/d/to_root", "/");
        mem.symlink(&dfs, "/d/up", "..");
        mem.symlink(&dfs, "/top", "/");
        let before = dfs.layout("/").unwrap();
        // By its own path, and through links that lead to the root: with
        // an absolute value in the root directory and below it, and with
        // a relative one.
        for target in ["/", "//", "/d/..", "/top", "/d/to_root", "/d/up"] {
            for change in [
                defaults(Some(ObjectClass::RP_2G1), None),
                defaults(None, Some(4096)),
                defaults(Some(ObjectClass::UNKNOWN), Some(0)),
            ] {
                is_unsupported(dfs.set_dir_defaults(target, &change));
            }
            // Nothing to change is not a change of the root.
            dfs.set_dir_defaults(target, &DirDefaults::default())
                .unwrap();
        }
        assert_eq!(mem.calls("dfs_obj_set_oclass"), 0);
        assert_eq!(mem.calls("dfs_obj_set_chunk_size"), 0);
        assert_eq!(dfs.layout("/").unwrap(), before);
        dfs.write("/f", b"x").unwrap();
        assert_eq!(dfs.layout("/f").unwrap().object_class.redundancy(), {
            ObjectClass::SX.redundancy()
        });
        // A directory next to the root is not the root.
        dfs.set_dir_defaults("/d", &defaults(None, Some(4096)))
            .unwrap();
        assert_eq!(dfs.layout("/d").unwrap().chunk_size, 4096);
    }

    #[test]
    fn directory_defaults_resolve_links_and_leave_nothing_open() {
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        dfs.create_dir_all("/a/b").unwrap();
        // A link to the directory above: the native lookup cannot end on
        // it.
        mem.symlink(&dfs, "/a/b/up", "..");
        mem.symlink(&dfs, "/a/b/abs", "/a/b");
        dfs.set_dir_defaults("/a/b/up", &defaults(None, Some(8192)))
            .unwrap();
        assert_eq!(dfs.layout("/a").unwrap().chunk_size, 8192);
        dfs.set_dir_defaults("/a/b/abs", &defaults(Some(ObjectClass::RP_2G1), None))
            .unwrap();
        assert_eq!(
            dfs.layout("/a/b").unwrap().file_default_class,
            Some(ObjectClass::RP_2G1)
        );
        dfs.set_dir_defaults("/a/b/up", &DirDefaults::default())
            .unwrap();
        let errno = |path: &str| match dfs.set_dir_defaults(path, &defaults(None, Some(4096))) {
            Err(Error::Dfs {
                op: "set_dir_defaults",
                errno,
                ..
            }) => errno,
            other => panic!("{other:?}"),
        };
        assert_eq!(errno("/a/missing"), libc::ENOENT);
        dfs.write("/a/file", b"x").unwrap();
        assert_eq!(errno("/a/file"), libc::ENOTDIR);
        // The mount and its container close.
        dfs.close(std::time::Duration::from_secs(1)).unwrap();
        assert_eq!(mem.open_objects(), 0);
        assert_eq!(mem.open_container_handles(), 0);
    }

    #[test]
    fn directory_defaults_follow_the_path_not_a_cached_handle() {
        use crate::sys::api::Raw;
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        dfs.write("/a/sub/f", b"x").unwrap();
        // The mount holds a handle of /a/sub in its cache.
        dfs.metadata("/a/sub/f").unwrap();
        let before = dfs.layout("/a/sub").unwrap();
        // Another client moves /a to /b: a call of the backend that the
        // crate does not see.
        let raw = dfs.mount.cookie() as *mut sys::dfs_t;
        // SAFETY: a live mount of this backend; NULL names the root
        // directory; NUL-terminated names; no object id wanted.
        let rc = unsafe {
            mem.dfs_move(
                raw,
                std::ptr::null_mut(),
                c"a".as_ptr(),
                std::ptr::null_mut(),
                c"b".as_ptr(),
                std::ptr::null_mut(),
            )
        };
        assert_eq!(rc, Some(0));
        // The path no longer names a directory: nothing is set, although
        // the cached handle still reaches the moved one.
        let e = dfs
            .set_dir_defaults("/a/sub", &defaults(Some(ObjectClass::RP_2G1), Some(4096)))
            .unwrap_err();
        assert_eq!(e.raw_os_error(), Some(libc::ENOENT), "{e}");
        assert_eq!(mem.calls("dfs_obj_set_oclass"), 0);
        assert_eq!(mem.calls("dfs_obj_set_chunk_size"), 0);
        let after = dfs.layout("/b/sub").unwrap();
        assert_eq!(after, before);
    }

    #[test]
    fn class_reset_records_the_directory_class() {
        let mem = Arc::new(MemDfs::new());
        // A directory class and a different file class.
        mem.add_container_with(
            "two",
            PosixAttr {
                dir_oclass: ObjectClass::RP_3G1.id(),
                file_oclass: ObjectClass::RP_2G1.id(),
                chunk_size: 16384,
                ..PosixAttr::default()
            },
        );
        let dfs = Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("p", "two")).unwrap();
        dfs.create_dir("/d").unwrap();
        dfs.write("/d/first", b"x").unwrap();
        assert_eq!(
            dfs.layout("/d/first").unwrap().object_class,
            ObjectClass::RP_2G1
        );
        dfs.set_dir_defaults("/d", &defaults(Some(ObjectClass::S1), Some(4096)))
            .unwrap();
        dfs.write("/d/second", b"x").unwrap();
        let second = dfs.layout("/d/second").unwrap();
        assert_eq!(
            (second.object_class, second.chunk_size),
            (ObjectClass::S1, 4096)
        );
        // The reset records the directory class of the container.
        dfs.set_dir_defaults("/d", &defaults(Some(ObjectClass::UNKNOWN), Some(0)))
            .unwrap();
        let dir = dfs.layout("/d").unwrap();
        assert_eq!(dir.dir_default_class, Some(ObjectClass::RP_3G1));
        assert_eq!(dir.file_default_class, Some(ObjectClass::RP_3G1));
        assert_eq!(dir.chunk_size, 16384);
        // A new file below it gets that class, not the file class of the
        // container.
        dfs.write("/d/third", b"x").unwrap();
        let third = dfs.layout("/d/third").unwrap();
        assert_eq!(
            (third.object_class, third.chunk_size),
            (ObjectClass::RP_3G1, 16384)
        );
        // A directory that never had a class of its own still separates
        // the two kinds.
        dfs.create_dir("/plain").unwrap();
        dfs.write("/plain/f", b"x").unwrap();
        dfs.create_dir("/plain/sub").unwrap();
        assert_eq!(
            dfs.layout("/plain/f").unwrap().object_class,
            ObjectClass::RP_2G1
        );
        assert_eq!(
            dfs.layout("/plain/sub").unwrap().object_class,
            ObjectClass::RP_3G1
        );

        // A container without a directory class: the reset records none.
        let other = Dfs::connect_mock(mem.clone()).unwrap();
        other.create_dir("/e").unwrap();
        other
            .set_dir_defaults("/e", &defaults(Some(ObjectClass::RP_2G1), None))
            .unwrap();
        other
            .set_dir_defaults("/e", &defaults(Some(ObjectClass::UNKNOWN), None))
            .unwrap();
        let e = other.layout("/e").unwrap();
        assert_eq!(e.dir_default_class, Some(ObjectClass::S1));
        assert_eq!(e.file_default_class, Some(ObjectClass::SX));
    }

    #[test]
    fn directory_default_failure_names_the_call() {
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        dfs.create_dir("/d").unwrap();
        dfs.metadata("/d/x").unwrap_err();
        let both = defaults(Some(ObjectClass::RP_2G1), Some(8192));
        // The second setter fails: the class stays applied.
        mem.fail_next("dfs_obj_set_chunk_size", libc::EIO);
        match dfs.set_dir_defaults("/d", &both) {
            Err(Error::Dfs {
                op: "dfs_obj_set_chunk_size",
                errno: libc::EIO,
                ..
            }) => {}
            other => panic!("{other:?}"),
        }
        let dir = dfs.layout("/d").unwrap();
        assert_eq!(dir.file_default_class, Some(ObjectClass::RP_2G1));
        assert_eq!(dir.chunk_size, 1 << 20);
        // A create after the failure works and sees what was applied.
        dfs.write("/d/f", b"x").unwrap();
        let f = dfs.layout("/d/f").unwrap();
        assert_eq!(
            (f.object_class, f.chunk_size),
            (ObjectClass::RP_2G1, 1 << 20)
        );
        // The first setter fails: the second is not called.
        let chunks = mem.calls("dfs_obj_set_chunk_size");
        mem.fail_next("dfs_obj_set_oclass", libc::EIO);
        match dfs.set_dir_defaults("/d", &both) {
            Err(Error::Dfs {
                op: "dfs_obj_set_oclass",
                errno: libc::EIO,
                ..
            }) => {}
            other => panic!("{other:?}"),
        }
        assert_eq!(mem.calls("dfs_obj_set_chunk_size"), chunks);
        // An id that is no class is refused by the library.
        let e = dfs
            .set_dir_defaults(
                "/d",
                &defaults(Some(ObjectClass::from_id(0x3100_0001)), None),
            )
            .unwrap_err();
        assert_eq!(e.raw_os_error(), Some(libc::EINVAL));
        // A function that is absent is found before any change.
        mem.set_absent("dfs_obj_set_chunk_size", true);
        let classes = mem.calls("dfs_obj_set_oclass");
        match dfs.set_dir_defaults("/d", &both) {
            Err(Error::MissingSymbol { name, .. }) => assert_eq!(name, "dfs_obj_set_chunk_size"),
            other => panic!("{other:?}"),
        }
        assert_eq!(mem.calls("dfs_obj_set_oclass"), classes);
        // The class alone does not need it.
        dfs.set_dir_defaults("/d", &defaults(Some(ObjectClass::S1), None))
            .unwrap();
        mem.set_absent("dfs_obj_set_chunk_size", false);
        mem.set_absent("dfs_obj2id", true);
        assert!(matches!(
            dfs.set_dir_defaults("/d", &both),
            Err(Error::MissingSymbol {
                name: "dfs_obj2id",
                ..
            })
        ));
        assert_eq!(mem.calls("dfs_obj_set_oclass"), classes + 1);
    }

    #[test]
    fn ec_classes_and_directories() {
        let ec = ObjectClass::EC_2P1G1;
        for line in [sys::Line::V26, sys::Line::V28] {
            let mem = Arc::new(MemDfs::new());
            mem.set_line(line);
            let dfs = Dfs::connect_mock(mem.clone()).unwrap();
            dfs.create_dir("/d").unwrap();
            // A directory object of an erasure-code class is never made.
            is_unsupported(dfs.create_dir_with("/ecdir", ec));
            is_unsupported(dfs.create_dir_with("/d/ecdir", ObjectClass::EC_16P2GX));
            assert_eq!(mem.calls("dfs_mkdir"), 1, "{line:?}");
            // Other classes are, and UNKNOWN inherits.
            dfs.create_dir_with("/rp", ObjectClass::RP_2G1).unwrap();
            dfs.create_dir_with("/inherit", ObjectClass::UNKNOWN)
                .unwrap();
            assert_eq!(dfs.layout("/rp").unwrap().object_class, ObjectClass::RP_2G1);
            assert_eq!(
                dfs.layout("/inherit").unwrap().object_class,
                ObjectClass::S1
            );
            // The class of the directory object is not a default for its
            // entries.
            dfs.write("/rp/f", b"x").unwrap();
            assert_eq!(
                dfs.layout("/rp/f").unwrap().object_class.redundancy(),
                ObjectClass::SX.redundancy()
            );
            let e = dfs.create_dir_with("/rp", ObjectClass::RP_2G1).unwrap_err();
            assert_eq!(e.raw_os_error(), Some(libc::EEXIST), "{line:?}");
            let e = dfs.create_dir_with("/", ObjectClass::S1).unwrap_err();
            assert_eq!(e.raw_os_error(), Some(libc::EEXIST), "{line:?}");
            let e = dfs
                .create_dir_with("/no/parent", ObjectClass::S1)
                .unwrap_err();
            assert_eq!(e.raw_os_error(), Some(libc::ENOENT), "{line:?}");

            // An erasure-code class as the default of a directory.
            let r = dfs.set_dir_defaults("/d", &defaults(Some(ec), Some(4096)));
            if line == sys::Line::V26 {
                is_unsupported(r);
                assert_eq!(mem.calls("dfs_obj_set_oclass"), 0);
                assert_eq!(mem.calls("dfs_obj_set_chunk_size"), 0);
                assert_eq!(
                    dfs.layout("/d").unwrap().file_default_class,
                    Some(ObjectClass::SX)
                );
                // A class that is not erasure coded is set there too.
                dfs.set_dir_defaults("/d", &defaults(Some(ObjectClass::RP_2G1), None))
                    .unwrap();
            } else {
                r.unwrap();
                dfs.write("/d/f", b"x").unwrap();
                dfs.create_dir("/d/sub").unwrap();
                let f = dfs.layout("/d/f").unwrap();
                assert_eq!(f.object_class, ec);
                assert!(f.object_id.is_erasure_coded());
                assert_eq!(f.object_id.shards_per_group(), Some(3));
                // A sub-directory gets the directory class of the
                // container, and passes the default on to its files.
                let sub = dfs.layout("/d/sub").unwrap();
                assert_eq!(sub.object_class, ObjectClass::S1);
                assert!(!sub.object_id.is_erasure_coded());
                assert_eq!(sub.file_default_class, Some(ec));
                assert_eq!(sub.dir_default_class, Some(ObjectClass::S1));
                dfs.read_dir_plus("/d/sub").unwrap();
            }
        }

        // A library of neither line: the three entry points are refused
        // before any call.
        let mem = Arc::new(MemDfs::new());
        mem.set_line(sys::Line::Other);
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        dfs.create_dir("/d").unwrap();
        is_unsupported(dfs.create_dir_with("/x", ObjectClass::S1));
        is_unsupported(dfs.create_dir_with("/x", ObjectClass::UNKNOWN));
        is_unsupported(dfs.set_dir_defaults("/d", &defaults(None, Some(4096))));
        is_unsupported(dfs.set_dir_defaults("/d", &DirDefaults::default()));
        assert_eq!(mem.calls("dfs_mkdir"), 1);
        assert_eq!(mem.calls("dfs_obj_set_chunk_size"), 0);
        let pool = dfs.pool_handle().unwrap();
        let spec = crate::cont::ContainerCreate::new()
            .label("hinted")
            .layout(crate::cont::Layout::Posix)
            .hints("file:single");
        is_unsupported(pool.create_container(&spec));
        assert_eq!(mem.calls("dfs_cont_create_with_label"), 0);
        // Without hints the same creation works there, and so does the
        // rest of the DFS calls.
        pool.create_container(&spec.clone().hints("")).unwrap();
        assert_eq!(mem.calls("dfs_cont_create_with_label"), 1);
        dfs.create_dir("/plain").unwrap();
        dfs.write("/plain/f", b"x").unwrap();
        dfs.rename("/plain/f", "/plain/g").unwrap();
        dfs.layout("/plain/g").unwrap();
        dfs.attributes().unwrap();
        dfs.read_dir_plus("/plain").unwrap();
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
        mem.set_line(sys::Line::V26);
        let a = dfs.attributes().unwrap();
        assert_eq!(a.consistency, Consistency::Balanced);
        assert_eq!(a.chunk_size, 4096);
        assert_eq!(a.hints, "file:single,dir:max");
        assert_eq!(a.object_class, ObjectClass::UNKNOWN);
        assert_eq!(a.dir_object_class, ObjectClass::UNKNOWN);
        assert_eq!(a.file_object_class, ObjectClass::UNKNOWN);
        // As DAOS 2.8 answers: the two classes filled in.
        mem.set_line(sys::Line::V28);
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
        // At a mount that needs it, it only leaves the mode unknown.
        mem.set_variable("DFS_USE_DTX", Some(b"0"));
        let balanced = MountOptions::new().consistency(Consistency::Balanced);
        let second = cont.mount_dfs_with(&balanced).unwrap();
        mem.set_variable("DFS_USE_DTX", None);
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
        // A class for all objects is the file class unless one was given.
        assert_eq!(c.file_object_class, ObjectClass::RP_2G1);
        assert_eq!(c.hints, "");
        assert_eq!(c.chunk_size, 1 << 20);
        let root = other.layout("/").unwrap();
        assert_eq!(root.dir_default_class, Some(ObjectClass::RP_3G1));
        assert_eq!(root.file_default_class, Some(ObjectClass::RP_2G1));
    }
}
