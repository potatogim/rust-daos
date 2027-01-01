// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! In-memory stand-in for libdaos and libdfs (feature `mock`).
//!
//! [`MemDfs`] implements the pool and container connect calls of libdaos and
//! the calls of libdfs over an in-memory tree and
//! follows the DFS rules this crate relies on: errno values, `ENOTEMPTY`
//! without force, `EPERM` for writes on a read-only mount or handle, `EINVAL`
//! for reading through a handle opened without `S_IFREG`, batch-limited
//! `dfs_iterate` with an anchor, and handles of a removed directory that, like in libdfs, still accept
//! creates (the new entries are unreachable by path). The tree is a set of
//! objects with directory entries that name them: a handle follows its
//! object, and a removed name leaves an emptied object behind, as a punched
//! object stays in DAOS. Symbolic links are followed as `dfs_lookup` does,
//! which refuses a link with an absolute value outside the root directory
//! (`EINVAL`). It also
//! offers call counters, fault injection and pause points for tests.
//!
//! A move that replaces an entry on a mount with DTX leaves the name as the
//! servers of DAOS 2.6 and 2.8 do, see "Names that a replace leaves" at
//! [`Dfs::rename`](crate::Dfs::rename): on a mount without DTX its removal and
//! its move return [`Error::Unsupported`]. There it ends after some time; here
//! it lasts until the entry is removed or moved through a mount with DTX.
//!
//! The extent a key query returns (`daos_obj_query_key` with
//! `DAOS_GET_RECX`) is the whole run of consecutive record indices around
//! the extreme one, also when its records were written by separate calls.
//! DAOS returns the extent of one stored write, so a start and a length
//! seen here are not what a real system returns for extents written next to
//! each other one by one.
//!
//! As in DAOS, a read in a transaction sees committed data (or the snapshot of
//! a snapshot transaction): a fetch, a listing, a KV get, an array read or size
//! and a key query miss the changes staged in the same transaction, and the
//! size of an array changes at the commit. Here it is always the newest data. In DAOS
//! the reads of one transaction agree with each other, or one of them asks for a
//! restart. The size of an array ends with the last cell of
//! the array, as libdaos reads it, and `set_size` shrinks only the chunks a read
//! lists. A chunk is listed from its first write until a smaller size punches it
//! as a whole; the first chunk and the chunk of the new end stay listed also when
//! they lose cells. When the zero cell of the new end cannot be allocated,
//! `set_size` fails with `DER_NOMEM` and changes nothing.
//!
//! A commit makes the changes of the transaction over what other threads and
//! event queues stored meanwhile, or none of them when one is refused. Of the
//! conflicts that make DAOS ask for a restart it finds one: the transaction
//! wrote something, and a key that a conditional fetch of it looked for is there
//! at the commit and was not before, or the reverse. The conditions that are
//! looked at in a transaction rely on that.
//!
//! The sizes and the cells of an array are not among the keys of its object. Calls of
//! an [`Object`](crate::Object) with the same id do not find them, and can store other
//! values under the same keys. In DAOS they are values of the object like any other, and
//! such a write changes the array, or the servers refuse it.
//!
//! A punched key is gone at once. The servers keep its history for some time,
//! and can refuse the other kind of value or records of another size under the
//! key until then; here such an update is stored.
//!
//! Pool `"missing"` and containers whose name starts with `"missing"` do not
//! exist (`-DER_NONEXIST`); containers whose name starts with `"plain"` exist
//! but are not POSIX containers (`dfs_mount` fails with `EINVAL`). Any other
//! name opens: it names a container created with
//! [`Pool::create_container`](crate::Pool::create_container), or one that
//! exists implicitly from its first open until it is destroyed. All POSIX
//! containers share one file tree. A pool has 8 targets in 8 fault domains, and
//! an object class that needs more is refused.
//!
//! [`MemDaos`] is the same type under the name used for the object API.
//!
//! Put a backend into an `Arc` and give clones of it to
//! [`Dfs::connect_mock`](crate::Dfs::connect_mock),
//! [`Dfs::connect_mock_with`](crate::Dfs::connect_mock_with),
//! [`Pool::connect_mock`](crate::Pool::connect_mock),
//! [`Container::open_mock`](crate::Container::open_mock) and, with feature
//! `eq`, `Eq::new_mock`. None of them needs [`init`](crate::init). No setting
//! selects the backend for the ordinary constructors, so production code cannot
//! pick it by accident.
//!
//! ```
//! use std::sync::Arc;
//! let mem = Arc::new(daos::mock::MemDfs::new());
//! let dfs = daos::Dfs::connect_mock(mem.clone()).unwrap();
//! dfs.write("/a/b.txt", b"hi").unwrap();
//! assert_eq!(dfs.read("/a/b.txt").unwrap(), b"hi");
//! mem.fail_next("dfs_open", 5); // EIO
//! assert_eq!(dfs.open("/a/b.txt").unwrap_err().raw_os_error(), Some(5));
//! ```

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::{c_char, c_int, c_void, CStr};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::conn::Registry;
use crate::error::{Error, Result};
use crate::fork::Stamp;
use crate::sys::api::Raw;
use crate::sys::{
    self, d_iov_t, d_sg_list_t, daos_anchor_t, daos_array_iod_t, daos_array_stbuf_t, daos_handle_t,
    daos_iod_t, daos_key_desc_t, daos_obj_id_t, daos_prop_t, daos_recx_t, dfs_attr_t,
    dfs_filler_cb_t, dfs_obj_t, dfs_t, mode_t, stat_t,
};

mod daos;
#[cfg(feature = "eq")]
mod events;
#[cfg(feature = "eq")]
pub use events::{CompletionHold, CompletionOrder};
mod listing;
mod objects;
#[cfg(all(test, feature = "mock"))]
mod tests;

#[cfg(all(test, feature = "mock"))]
pub(crate) use daos::PosixAttr;

#[cfg(all(test, feature = "mock"))]
pub(crate) use objects::Update;
use objects::{ObjKind, Partial};

/// The completing thread of [`MemDfs::complete_outside`]; dropping it
/// stops the thread and gives the launches back to the queues.
#[cfg(all(test, feature = "mock", feature = "eq"))]
pub(crate) struct OutsideCompleter {
    m: Arc<MemDfs>,
    outside: Arc<events::Outside>,
    thread: Option<std::thread::JoinHandle<()>>,
}

#[cfg(all(test, feature = "mock", feature = "eq"))]
impl Drop for OutsideCompleter {
    fn drop(&mut self) {
        self.m.events.set_outside(None);
        self.outside.stop();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// The in-memory backend under the name used for the object API.
pub type MemDaos = MemDfs;

/// Largest file the in-memory backend holds (bounded to keep tests from
/// allocating absurd amounts by accident).
const MAX_FILE_SIZE: usize = 1 << 34;

/// One object of the tree: a file, a directory or a symbolic link.
#[derive(Clone)]
struct Node {
    mode: u32,
    gid: libc::gid_t,
    data: Vec<u8>,
    /// The two times in the entry: of its creation or of its last move, and
    /// for `ctime` of the last `dfs_osetattr`.
    mtime: i64,
    ctime: i64,
    /// When the data was last changed. As in DAOS, the file then reports this
    /// time as the one of its last modification, also after a move.
    written: Option<i64>,
    /// A part of the data is lost: `dfs_stat` fails with `EINVAL`, and so does
    /// `dfs_ostat` through a handle that was opened for reading only.
    lost: bool,
    /// Value of a symbolic link.
    link: Vec<u8>,
    /// Object class id the object was made with (0 for a link, which has
    /// no object).
    class: u32,
    /// Chunk size of a file.
    chunk: u64,
    /// Recorded on the entry of a directory: the class and the chunk size
    /// new entries in it get (0: none recorded).
    def_class: u32,
    def_chunk: u64,
    /// The directory this object was entered in last (for `..`).
    parent: u64,
    /// Directory entries that name this object.
    names: u32,
    /// Entries of a directory: name and object.
    children: BTreeMap<Vec<u8>, u64>,
}

impl Node {
    fn is_erasure_coded(&self) -> bool {
        crate::obj::ObjectClass::from_id(self.class).is_erasure_coded()
    }
}

struct MemMount {
    read_only: bool,
    coh: u64,
    /// A move runs in a distributed transaction: every step or none.
    use_dtx: bool,
    /// This mount's copy of the defaults of the root directory (class and
    /// chunk size for new entries), filled at the mount. A create in the
    /// root reads it; a setter on the root updates it for this mount only.
    root: Mutex<(u32, u64)>,
}

struct MemObj {
    oid: u64,
    /// The directory and the name this handle was opened through; libdfs
    /// keeps both and uses them for `dfs_ostat`.
    parent: u64,
    name: Vec<u8>,
    mode: u32,
    flags: c_int,
    /// For a directory: the defaults recorded on its entry when the handle
    /// was opened. Like libdfs, a create through the handle uses this copy,
    /// which a later change of the entry does not reach.
    defaults: (u32, u64),
}

/// Object id of the root directory.
const ROOT: u64 = 1;

/// Class of a directory made without one (`OC_S1`).
const DIR_CLASS: u32 = (1 << 24) | 1;
/// Class of a file made without one (`OC_SX`).
const FILE_CLASS: u32 = (1 << 24) | 0xFFFF;
/// Targets of the pool of this backend: the shards an object can have.
const MAX_GROUPS: u64 = 8;

/// Chunk size of a file made without one, in a container without one
/// (`DFS_DEFAULT_CHUNK_SIZE`).
const DEFAULT_CHUNK: u64 = 1 << 20;

/// The class an object of class `class` reports: the group count is the
/// one the object got when the class leaves it open.
fn placed_class(class: u32) -> u32 {
    match class & 0xFFFF {
        // As many groups as the targets of the pool hold, at least one.
        0xFFFF => {
            let groups = (MAX_GROUPS / group_shards(class).unwrap_or(1)).max(1);
            (class & !0xFFFF) | groups as u32
        }
        _ => class,
    }
}

/// The replicated class without a fixed number of replicas (`OC_RP_XSF`).
const RP_XSF: u32 = 80;

/// Shards of one group of class `class`; `None` for an id that is no
/// class.
fn group_shards(class: u32) -> Option<u64> {
    use crate::obj::ClassRedundancy;
    Some(match crate::ObjectClass::from_id(class).redundancy()? {
        ClassRedundancy::None => 1,
        ClassRedundancy::Replicated { copies } => u64::from(copies),
        ClassRedundancy::ErasureCode { data, parity } => u64::from(data) + u64::from(parity),
    })
}

/// True for an erasure-code class id.
fn is_ec(class: u32) -> bool {
    matches!(
        crate::ObjectClass::from_id(class).redundancy(),
        Some(crate::obj::ClassRedundancy::ErasureCode { .. })
    )
}

impl daos::PosixAttr {
    /// The class of a directory made without one.
    fn dir_class(&self) -> u32 {
        match (self.dir_oclass, self.oclass) {
            (0, 0) => DIR_CLASS,
            (0, c) | (c, _) => c,
        }
    }

    /// The class of a file made without one.
    fn file_class(&self) -> u32 {
        match (self.file_oclass, self.oclass) {
            (0, 0) => FILE_CLASS,
            (0, c) | (c, _) => c,
        }
    }

    /// The chunk size of a file made without one.
    fn chunk(&self) -> u64 {
        match self.chunk_size {
            0 => DEFAULT_CHUNK,
            c => c,
        }
    }
}

/// True when the pool of this backend (8 targets) can place an object of
/// class `class`, by the rule of `daos_oclass_fit_max`: one group must fit,
/// and a class with a fixed number of groups needs targets for all of
/// them. An id that is no class cannot be placed. `RP_XSF` always fits:
/// its replicas are counted from the fault domains of the pool when the
/// object is made.
fn class_fits(class: u32) -> bool {
    if class == RP_XSF {
        return true;
    }
    let Some(shards) = group_shards(class) else {
        return false;
    };
    let groups = match class & 0xFFFF {
        // Chosen to fit (see `placed_class`).
        0xFFFF => 1,
        // A class without a redundancy value has one group.
        _ if class >> 24 == 0 => 1,
        n => u64::from(n),
    };
    shards <= MAX_GROUPS && groups * shards <= MAX_GROUPS
}

/// The upper half of a DAOS object id as `daos_obj_generate_oid` writes it:
/// object type, and redundancy and group count of the class.
fn oid_hi(class: u32, otype: u64) -> u64 {
    let placed = placed_class(class);
    (otype << 56) | (u64::from(placed >> 24) << 48) | (u64::from(placed & 0xFFFF) << 32)
}

/// The object type libdfs uses: directories are multi-level KV objects,
/// files byte arrays.
fn otype_of(mode: u32) -> u64 {
    if mode & sys::S_IFMT == sys::S_IFDIR {
        0
    } else {
        13
    }
}

/// Links followed by one lookup before it gives up (`DFS_MAX_RECURSION`).
const MAX_LINK_DEPTH: u32 = 40;

struct State {
    nodes: HashMap<u64, Node>,
    next_oid: u64,
    /// Bytes of file data in the tree: the sum of the lengths of the data
    /// of all objects, kept up where a length changes.
    used: u64,
    /// The most bytes of file data the tree may hold ([`MemDfs::capacity`]).
    limit: Option<u64>,
    /// Names, each with its directory, that a move with DTX removed and
    /// entered again in one transaction. The conditional requests of libdfs
    /// do not see them, as on the servers of DAOS 2.6 and 2.8.
    unseen: HashSet<(u64, Vec<u8>)>,
}

/// What a lookup ends on: the object, and the directory and name it was
/// found under.
struct Found {
    oid: u64,
    parent: u64,
    name: Vec<u8>,
}

impl State {
    /// A new object of class `class` (a file with chunk size `chunk`)
    /// entered as `name` in directory `dir`.
    fn add(
        &mut self,
        dir: u64,
        name: &[u8],
        mode: u32,
        link: &[u8],
        class: u32,
        chunk: u64,
    ) -> u64 {
        let oid = self.next_oid;
        self.next_oid += 1;
        self.nodes.insert(
            oid,
            Node {
                mode,
                gid: group_id(),
                data: Vec::new(),
                mtime: now_secs(),
                ctime: now_secs(),
                written: None,
                lost: false,
                link: link.to_vec(),
                class,
                chunk,
                def_class: 0,
                def_chunk: 0,
                parent: dir,
                names: 0,
                children: BTreeMap::new(),
            },
        );
        self.enter_name(dir, name, oid);
        oid
    }

    /// Enter object `oid` as `name` in directory `dir`.
    fn enter_name(&mut self, dir: u64, name: &[u8], oid: u64) {
        let Some(d) = self.nodes.get_mut(&dir) else {
            return;
        };
        let before = d.children.insert(name.to_vec(), oid);
        self.unseen.remove(&(dir, name.to_vec()));
        self.count_name(before, -1);
        self.count_name(Some(oid), 1);
    }

    /// Take `name` out of directory `dir`.
    fn drop_name(&mut self, dir: u64, name: &[u8]) {
        let gone = self
            .nodes
            .get_mut(&dir)
            .and_then(|d| d.children.remove(name));
        self.unseen.remove(&(dir, name.to_vec()));
        self.count_name(gone, -1);
    }

    /// One directory entry more or less names object `oid`.
    fn count_name(&mut self, oid: Option<u64>, by: i32) {
        if let Some(n) = oid.and_then(|oid| self.nodes.get_mut(&oid)) {
            n.names = n.names.saturating_add_signed(by);
        }
    }

    /// The object entered as `name` in directory `dir`.
    fn child(&self, dir: u64, name: &[u8]) -> Option<u64> {
        self.nodes.get(&dir)?.children.get(name).copied()
    }

    /// As [`child`](State::child), as a conditional request sees it.
    fn child_seen(&self, dir: u64, name: &[u8]) -> Option<u64> {
        self.child(dir, name)
            .filter(|_| !self.unseen.contains(&(dir, name.to_vec())))
    }

    /// Take every second entry out of directory `oid` without touching the
    /// object it names.
    fn forget_every_second(&mut self, oid: u64) {
        let names: Vec<Vec<u8>> = match self.nodes.get(&oid) {
            Some(n) => n.children.keys().step_by(2).cloned().collect(),
            None => return,
        };
        for name in names {
            self.drop_name(oid, &name);
        }
    }

    /// `dfs_remove` without a transaction: the entries below a directory
    /// first, then the object, then the name with a conditional request. For
    /// a name that such a request does not see it fails with `ENOENT` and
    /// leaves the name, with the object already emptied.
    fn remove_conditional(
        &mut self,
        dir: u64,
        name: &[u8],
        emptied: &mut Vec<u64>,
    ) -> std::result::Result<(), c_int> {
        let oid = self.child(dir, name).ok_or(libc::ENOENT)?;
        let below: Vec<Vec<u8>> = self
            .nodes
            .get(&oid)
            .map(|n| n.children.keys().cloned().collect())
            .unwrap_or_default();
        for c in below {
            self.remove_conditional(oid, &c, emptied)?;
        }
        self.punch(oid, emptied);
        if self.child_seen(dir, name).is_none() {
            return Err(libc::ENOENT);
        }
        self.drop_name(dir, name);
        Ok(())
    }

    /// Empty an object whose name was removed, with everything below a
    /// directory, and give back the memory of its content. The object
    /// itself stays for the handles opened on it before: a file reads
    /// nothing, a directory lists only what is created through such a
    /// handle afterwards. Every object touched is added to `emptied`, for
    /// the caller to drop those that nothing refers to any more.
    fn punch(&mut self, oid: u64, emptied: &mut Vec<u64>) {
        let Some(n) = self.nodes.get_mut(&oid) else {
            return;
        };
        // The bytes come back now, also while handles are open on it.
        self.used -= n.data.len() as u64;
        n.data = Vec::new();
        emptied.push(oid);
        let below = std::mem::take(&mut n.children);
        for (name, c) in below {
            self.unseen.remove(&(oid, name));
            self.count_name(Some(c), -1);
            self.punch(c, emptied);
        }
    }

    /// Whether the data of an object may go from `old` to `new` bytes:
    /// growth must fit under the limit. A change that does not grow always
    /// may.
    fn fits(&self, old: usize, new: usize) -> bool {
        let grow = new.saturating_sub(old) as u64;
        grow == 0 || self.limit.map_or(true, |l| self.used + grow <= l)
    }

    /// The data of an object went from `old` to `new` bytes.
    fn resized(&mut self, old: usize, new: usize) {
        self.used = self.used - old as u64 + new as u64;
    }

    /// True when a directory entry names object `oid`.
    fn is_named(&self, oid: u64) -> bool {
        self.nodes.get(&oid).is_some_and(|n| n.names > 0)
    }

    /// Resolve `path` from the directory `start`, as `lookup_rel_path` of
    /// libdfs does: a link in the middle is followed, the last component only
    /// with `follow_last`; an absolute path is accepted from the root directory
    /// only, which also makes an absolute link value outside the root
    /// directory `EINVAL`; `..` climbs one level and must be followed by a
    /// name. After it the directory counts as its own parent. A link that comes
    /// next is refused when its value begins with `..`, but one that leads to
    /// another such link is not, and the second `..` stays in the directory.
    fn walk(
        &self,
        start: Found,
        path: &[u8],
        follow_last: bool,
        depth: u32,
    ) -> std::result::Result<Found, c_int> {
        if depth >= MAX_LINK_DEPTH {
            return Err(libc::ELOOP);
        }
        if path.first() == Some(&b'/') && start.oid != ROOT {
            return Err(libc::EINVAL);
        }
        let mut cur = start;
        let mut climbed = false;
        let mut tokens = path
            .split(|b| *b == b'/')
            .filter(|c| !c.is_empty())
            .peekable();
        while let Some(token) = tokens.next() {
            let after_climb = std::mem::take(&mut climbed);
            // libdfs refuses the name before it looks into the directory.
            if token == b"." {
                return Err(libc::ENOTSUP);
            }
            let node = self.nodes.get(&cur.oid).ok_or(libc::ENOENT)?;
            let kind = node.mode & sys::S_IFMT;
            // Another link led to this one, which was not followed further.
            if kind == sys::S_IFLNK {
                return Err(libc::EINVAL);
            }
            if token == b".." {
                if cur.oid == ROOT {
                    return Err(libc::ENOENT);
                }
                if tokens.peek().map_or(true, |t| *t == b"..") {
                    return Err(libc::ENOTSUP);
                }
                cur = Found {
                    oid: cur.parent,
                    parent: cur.parent,
                    name: Vec::new(),
                };
                climbed = true;
                continue;
            }
            // libdfs uses the handle of a file as one of a directory here, which
            // can corrupt the memory.
            assert_eq!(kind, sys::S_IFDIR, "a lookup below a link to a file");
            let child = *node.children.get(token).ok_or(libc::ENOENT)?;
            let entry = self.nodes.get(&child).ok_or(libc::ENOENT)?;
            let last = tokens.peek().is_none();
            let is_link = entry.mode & sys::S_IFMT == sys::S_IFLNK;
            if is_link && entry.link.is_empty() {
                return Err(libc::EIO);
            }
            if entry.mode & sys::S_IFMT == sys::S_IFREG && !last {
                // As libdfs, which does not answer `ENOTDIR` here.
                return Err(libc::ENOENT);
            }
            if is_link && (!last || follow_last) {
                if after_climb && entry.link.starts_with(b"..") {
                    return Err(libc::ENOTSUP);
                }
                cur = self.walk(cur, &entry.link, follow_last, depth + 1)?;
            } else {
                cur = Found {
                    oid: child,
                    parent: cur.oid,
                    name: token.to_vec(),
                };
            }
        }
        Ok(cur)
    }
}

struct Fault {
    op: String,
    skip: u32,
    times: u32,
    rc: c_int,
}

#[derive(Default)]
struct PauseState {
    entered: bool,
    released: bool,
    /// The result of the paused call once released (`None`: as usual).
    #[cfg(all(test, feature = "mock"))]
    fail: Option<c_int>,
    /// The thread that entered the paused call.
    #[cfg(all(test, feature = "mock"))]
    thread: Option<std::thread::ThreadId>,
    /// The name of that thread.
    #[cfg(all(test, feature = "mock"))]
    thread_name: Option<String>,
}

type PauseCell = Arc<(Mutex<PauseState>, Condvar)>;

/// A pause point created by [`MemDfs::pause_next`]. Dropping it releases the
/// paused call.
pub struct PauseHandle {
    state: PauseCell,
}

impl PauseHandle {
    /// Wait until the paused call has started, up to `timeout`.
    pub fn wait_entered(&self, timeout: Duration) -> bool {
        let (m, cv) = &*self.state;
        let deadline = Instant::now() + timeout;
        let mut g = m.lock().unwrap();
        while !g.entered {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            g = cv.wait_timeout(g, deadline - now).unwrap().0;
        }
        true
    }

    /// The thread that entered the paused call.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn thread(&self) -> Option<std::thread::ThreadId> {
        self.state.0.lock().unwrap().thread
    }

    /// The name of the thread that entered the paused call.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn thread_name(&self) -> Option<String> {
        self.state.0.lock().unwrap().thread_name.clone()
    }

    /// Let the paused call continue.
    pub fn release(&self) {
        let (m, cv) = &*self.state;
        m.lock().unwrap().released = true;
        cv.notify_all();
    }
}

impl Drop for PauseHandle {
    fn drop(&mut self) {
        self.release();
    }
}

/// The connection registry lock of a [`MemDfs`], held until dropped (see
/// [`MemDfs::hold_registry_lock`]).
#[doc(hidden)]
pub struct RegistryHold<'a> {
    _guard: std::sync::MutexGuard<'a, crate::conn::RegistryInner>,
}

/// What one `daos_obj_fetch` was given: whether the list of buffers was
/// NULL, the address of the event (0 for none) and the address of the dkey
/// bytes.
#[cfg(all(test, feature = "mock", feature = "eq"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FetchSeen {
    pub(crate) sgls_null: bool,
    pub(crate) ev: usize,
    pub(crate) dkey: usize,
}

/// In-memory DFS backend. Wrap it in an `Arc` and pass it to
/// [`Dfs::connect_mock`](crate::Dfs::connect_mock).
pub struct MemDfs {
    stamp: Stamp,
    registry: Registry,
    state: Mutex<State>,
    daos_ready: AtomicBool,
    dfs_ready: AtomicBool,
    init_lock: Mutex<()>,
    calls: Mutex<HashMap<String, u64>>,
    /// Delay of every call of a function ([`MemDfs::latency`]).
    latency: Mutex<HashMap<String, Duration>>,
    /// The sleeps made for `latency`: function and duration.
    #[cfg(all(test, feature = "mock"))]
    sleeps: Mutex<Vec<(String, Duration)>>,
    /// Pending partial failures of `dfs_read` and `dfs_write`: the bytes to
    /// handle and the result ([`MemDfs::fail_after_partial`]).
    partial: Mutex<HashMap<String, (u64, c_int)>>,
    /// Bytes of file data copied to and taken from callers' buffers.
    bytes_read: AtomicU64,
    bytes_written: AtomicU64,
    faults: Mutex<Vec<Fault>>,
    pauses: Mutex<HashMap<String, PauseCell>>,
    objects: AtomicUsize,
    created: AtomicUsize,
    mounts: AtomicUsize,
    /// Open handles per object. An object without a name is kept as long
    /// as one of them is open.
    handles: Mutex<HashMap<u64, usize>>,
    daos: daos::Daos,
    /// The listings of objects and directories.
    listings: listing::Listings,
    /// Event queues.
    #[cfg(feature = "eq")]
    events: Arc<events::Events>,
    iterate_stall: AtomicBool,
    iterate_null_name: AtomicBool,
    iterate_twice: AtomicBool,
    /// Every call, counted before any lock of the backend is taken.
    #[cfg(all(test, feature = "mock"))]
    total: std::sync::atomic::AtomicU64,
    /// Pauses queued per call after the one of `pause_next`.
    #[cfg(all(test, feature = "mock"))]
    queued: Mutex<HashMap<String, std::collections::VecDeque<PauseCell>>>,
    /// Entries and returns of the calls that `logged` wraps.
    #[cfg(all(test, feature = "mock"))]
    log: Mutex<Vec<Logged>>,
    /// Calls whose next entry panics.
    #[cfg(all(test, feature = "mock"))]
    panics: Mutex<Vec<String>>,
    /// A symbol group reported missing.
    #[cfg(all(test, feature = "mock"))]
    missing: Mutex<Option<crate::sys::api::Group>>,
    /// Optional functions reported absent.
    #[cfg(all(test, feature = "mock"))]
    absent: Mutex<Vec<&'static str>>,
    /// Environment variables as this backend sees them.
    #[cfg(all(test, feature = "mock"))]
    variables: Mutex<HashMap<String, Vec<u8>>>,
    /// The flags of every `dfs_mount` call, in order.
    #[cfg(all(test, feature = "mock"))]
    mount_flags: Mutex<Vec<c_int>>,
    /// The address and the count of the range list of the last array call.
    #[cfg(all(test, feature = "mock"))]
    last_ranges: Mutex<(usize, u64)>,
    /// What the last `daos_obj_fetch` was given ([`MemDfs::last_fetch`]).
    #[cfg(all(test, feature = "mock", feature = "eq"))]
    last_fetch: Mutex<Option<FetchSeen>>,
    /// Every `dfs_lookup_rel` call that reached the tree: the name, the
    /// flags, and whether the stat pointer was NULL.
    #[cfg(all(test, feature = "mock"))]
    rel_lookups: Mutex<Vec<(Vec<u8>, c_int, bool)>>,
    /// The step after which the next `dfs_move` fails.
    #[cfg(all(test, feature = "mock"))]
    move_fault: Mutex<Option<&'static str>>,
    /// The library line this backend stands for.
    #[cfg(all(test, feature = "mock"))]
    line: Mutex<sys::Line>,
}

/// One line of the call log of the in-memory backend.
#[cfg(all(test, feature = "mock"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Logged {
    /// The C name of the call.
    pub(crate) op: &'static str,
    /// The handle the call was made with (for `dfs_umount` the `dfs_t`
    /// pointer, for `dfs_release` the object pointer).
    pub(crate) cookie: u64,
    pub(crate) thread: std::thread::ThreadId,
    /// The name of that thread, if it has one.
    pub(crate) thread_name: Option<String>,
    /// `None` when the call was entered, its result when it returned.
    pub(crate) returned: Option<c_int>,
}

impl fmt::Debug for MemDfs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemDfs")
            .field("open_objects", &self.open_objects())
            .field("open_mounts", &self.open_mounts())
            .finish()
    }
}

impl Default for MemDfs {
    fn default() -> Self {
        Self::new()
    }
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}

/// The group of a new entry: the one of the process.
fn group_id() -> libc::gid_t {
    // Miri has no getegid.
    #[cfg(miri)]
    {
        0
    }
    #[cfg(not(miri))]
    // SAFETY: getegid has no preconditions.
    unsafe {
        libc::getegid()
    }
}

impl MemDfs {
    /// An empty file system with only the root directory.
    pub fn new() -> MemDfs {
        let mut nodes = HashMap::new();
        nodes.insert(
            ROOT,
            Node {
                mode: sys::S_IFDIR | 0o755,
                gid: group_id(),
                data: Vec::new(),
                mtime: now_secs(),
                ctime: now_secs(),
                written: None,
                lost: false,
                link: Vec::new(),
                class: DIR_CLASS,
                chunk: 0,
                def_class: 0,
                def_chunk: 0,
                parent: ROOT,
                names: 0,
                children: BTreeMap::new(),
            },
        );
        MemDfs {
            stamp: Stamp::now(),
            registry: Registry::default(),
            state: Mutex::new(State {
                nodes,
                next_oid: ROOT + 1,
                used: 0,
                limit: None,
                unseen: HashSet::new(),
            }),
            daos_ready: AtomicBool::new(false),
            dfs_ready: AtomicBool::new(false),
            init_lock: Mutex::new(()),
            calls: Mutex::new(HashMap::new()),
            latency: Mutex::new(HashMap::new()),
            partial: Mutex::new(HashMap::new()),
            #[cfg(all(test, feature = "mock"))]
            sleeps: Mutex::new(Vec::new()),
            bytes_read: AtomicU64::new(0),
            bytes_written: AtomicU64::new(0),
            faults: Mutex::new(Vec::new()),
            pauses: Mutex::new(HashMap::new()),
            objects: AtomicUsize::new(0),
            created: AtomicUsize::new(0),
            mounts: AtomicUsize::new(0),
            handles: Mutex::new(HashMap::new()),
            daos: daos::Daos::default(),
            listings: listing::Listings::default(),
            #[cfg(feature = "eq")]
            events: Arc::default(),
            iterate_stall: AtomicBool::new(false),
            iterate_null_name: AtomicBool::new(false),
            iterate_twice: AtomicBool::new(false),
            #[cfg(all(test, feature = "mock"))]
            total: std::sync::atomic::AtomicU64::new(0),
            #[cfg(all(test, feature = "mock"))]
            queued: Mutex::new(HashMap::new()),
            #[cfg(all(test, feature = "mock"))]
            log: Mutex::new(Vec::new()),
            #[cfg(all(test, feature = "mock"))]
            panics: Mutex::new(Vec::new()),
            #[cfg(all(test, feature = "mock"))]
            missing: Mutex::new(None),
            #[cfg(all(test, feature = "mock"))]
            absent: Mutex::new(Vec::new()),
            #[cfg(all(test, feature = "mock"))]
            variables: Mutex::new(HashMap::new()),
            #[cfg(all(test, feature = "mock"))]
            mount_flags: Mutex::new(Vec::new()),
            #[cfg(all(test, feature = "mock"))]
            last_ranges: Mutex::new((0, 0)),
            #[cfg(all(test, feature = "mock", feature = "eq"))]
            last_fetch: Mutex::new(None),
            #[cfg(all(test, feature = "mock"))]
            rel_lookups: Mutex::new(Vec::new()),
            #[cfg(all(test, feature = "mock"))]
            move_fault: Mutex::new(None),
            #[cfg(all(test, feature = "mock"))]
            line: Mutex::new(sys::Line::V28),
        }
    }

    /// Every `dfs_lookup_rel` call that reached the tree so far: the name,
    /// the flags, and whether the stat pointer was NULL.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn rel_lookups(&self) -> Vec<(Vec<u8>, c_int, bool)> {
        self.rel_lookups.lock().unwrap().clone()
    }

    /// Report the optional function `name` as absent (or present again).
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn set_absent(&self, name: &'static str, absent: bool) {
        let mut list = self.absent.lock().unwrap();
        list.retain(|n| *n != name);
        if absent {
            list.push(name);
        }
    }

    /// Set (or with `None` unset) an environment variable as this backend
    /// and the crate's calls on it see it. The process environment is never
    /// read for a backend of the unit tests.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn set_variable(&self, name: &str, value: Option<&[u8]>) {
        let mut vars = self.variables.lock().unwrap();
        match value {
            Some(v) => vars.insert(name.to_string(), v.to_vec()),
            None => vars.remove(name),
        };
    }

    /// The address and the count of the range list of the last array call.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn last_ranges(&self) -> (usize, u64) {
        *self.last_ranges.lock().unwrap()
    }

    /// What the last `daos_obj_fetch` was given, also when an injected
    /// failure ([`MemDfs::fail_next`]) refused it.
    #[cfg(all(test, feature = "mock", feature = "eq"))]
    pub(crate) fn last_fetch(&self) -> Option<FetchSeen> {
        *self.last_fetch.lock().unwrap()
    }

    /// Note the range list of an array call.
    #[cfg(all(test, feature = "mock"))]
    fn note_ranges(&self, iod: *mut daos_array_iod_t) {
        if !iod.is_null() {
            // SAFETY: the descriptor of the call.
            let (at, nr) = unsafe { ((*iod).arr_rgs as usize, (*iod).arr_nr) };
            *self.last_ranges.lock().unwrap() = (at, nr);
        }
    }

    /// The flags of every `dfs_mount` call so far, in order.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn mount_flags(&self) -> Vec<c_int> {
        self.mount_flags.lock().unwrap().clone()
    }

    /// Add a POSIX container labelled `label` that was created in the
    /// balanced mode.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn add_balanced_container(&self, label: &str) {
        let attr = daos::PosixAttr {
            mode: sys::DFS_BALANCED as u32,
            ..daos::PosixAttr::default()
        };
        self.daos.add_posix(label, attr);
    }

    /// Add a POSIX container labelled `label` that was created with `attr`.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn add_container_with(&self, label: &str, attr: daos::PosixAttr) {
        self.daos.add_posix(label, attr);
    }

    /// Unfinished listings for which this backend keeps memory attached to
    /// the anchor.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn attached_listings(&self) -> usize {
        self.listings.watched.lock().unwrap().attached.len()
    }

    /// Whether akey listings of erasure-code objects attach memory, as they
    /// do when a group has lost its parity shard. Without this they do not.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn set_ec_akey_listing_attaches(&self, yes: bool) {
        self.listings.watched.lock().unwrap().ec_akeys = yes;
    }

    /// Put `keys` keys into each group of an erasure-code object: the
    /// attached memory is freed at the end of each group, and the next call
    /// attaches again. `None`: one group.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn set_ec_group_keys(&self, keys: Option<usize>) {
        self.listings.watched.lock().unwrap().group_keys = keys.filter(|n| *n > 0);
    }

    /// Put `groups` groups without a key before the first key of every
    /// listing: each takes one call, which returns no key and moves on.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn set_empty_groups(&self, groups: u16) {
        self.listings.watched.lock().unwrap().empty_groups = groups;
    }

    /// Make list calls return no key and leave the anchor where it is.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn stall_listings(&self, on: bool) {
        self.listings.watched.lock().unwrap().stalled = on;
    }

    /// List calls of objects and key-value objects made with a transaction
    /// handle so far, without those refused by [`MemDfs::fail_next`].
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn list_calls_in_transaction(&self) -> u64 {
        self.listings.watched.lock().unwrap().in_transaction
    }

    /// Make the next call that starts a listing with attached memory return
    /// `rc` with that memory attached, as a request does that fails on one
    /// of the shards. `rc` is what the function returns: an errno for
    /// `dfs_*`, a negative DER code for `daos_*`. `dfs_readdirplus` fails
    /// after its list call, with the anchor past the names it listed.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn fail_first_list_attached(&self, rc: c_int) {
        self.listings.watched.lock().unwrap().fail_first = Some(rc);
    }

    /// Enter an empty file for each of `names` in the directory `dir` of
    /// the root directory, without a call for each.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn add_files(&self, dir: &str, names: impl Iterator<Item = String>) {
        let mut st = self.state.lock().unwrap();
        let oid = st.nodes[&ROOT].children[dir.as_bytes()];
        for name in names {
            st.add(
                oid,
                name.as_bytes(),
                sys::S_IFREG | 0o644,
                b"",
                FILE_CLASS,
                0,
            );
        }
    }

    /// The library line this backend stands for from now on. Without this
    /// it is that of DAOS 2.8.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn set_line(&self, line: sys::Line) {
        *self.line.lock().unwrap() = line;
    }

    /// The library line this backend stands for.
    fn model_line(&self) -> sys::Line {
        #[cfg(all(test, feature = "mock"))]
        {
            *self.line.lock().unwrap()
        }
        #[cfg(not(all(test, feature = "mock")))]
        {
            sys::Line::V28
        }
    }

    /// The creation attributes of the container under mount `dfs`.
    ///
    /// # Safety
    ///
    /// `dfs` is a mount of this backend.
    unsafe fn container_attr(
        &self,
        dfs: *mut dfs_t,
    ) -> std::result::Result<daos::PosixAttr, c_int> {
        // SAFETY: a pointer this backend created.
        let coh = unsafe { &*(dfs as *const MemMount) }.coh;
        let mut d = self.daos.lock();
        match d.container_of(daos_handle_t { cookie: coh }) {
            Ok(c) => Ok(c.attr.clone()),
            Err(_) => Err(libc::EINVAL),
        }
    }

    /// An environment variable as this backend sees it. Outside the unit
    /// tests no variable is set.
    fn variable(&self, name: &str) -> Option<Vec<u8>> {
        #[cfg(all(test, feature = "mock"))]
        {
            self.variables.lock().unwrap().get(name).cloned()
        }
        #[cfg(not(all(test, feature = "mock")))]
        {
            let _ = name;
            None
        }
    }

    /// Make the next `dfs_move` fail with `EIO` after its step `step`:
    /// `"remove"` (the destination was removed) or `"insert"` (the new name
    /// was entered and the old one is still there).
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn fail_move_after(&self, step: &'static str) {
        *self.move_fault.lock().unwrap() = Some(step);
    }

    /// True when the next `dfs_move` is to fail after `step`; the request is
    /// used up.
    fn move_fails_after(&self, step: &str) -> bool {
        #[cfg(all(test, feature = "mock"))]
        {
            let mut fault = self.move_fault.lock().unwrap();
            if *fault == Some(step) {
                *fault = None;
                return true;
            }
            false
        }
        #[cfg(not(all(test, feature = "mock")))]
        {
            let _ = step;
            false
        }
    }

    /// True when the optional function `name` is reported absent.
    fn gone(&self, name: &str) -> bool {
        #[cfg(all(test, feature = "mock"))]
        {
            self.absent.lock().unwrap().contains(&name)
        }
        #[cfg(not(all(test, feature = "mock")))]
        {
            let _ = name;
            false
        }
    }

    /// Make the next call of `op` panic when it is entered, before it takes
    /// a lock of the backend.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn panic_next(&self, op: &str) {
        self.panics.lock().unwrap().push(op.to_string());
    }

    /// Report symbol group `group` as missing from now on (`None`: none).
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn set_missing(&self, group: Option<crate::sys::api::Group>) {
        *self.missing.lock().unwrap() = group;
    }

    /// The servers forget the open handles of the container labelled
    /// `label`.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn evict_container(&self, label: &str) {
        self.daos.evict_cont(label);
    }

    /// The body of `dfs_release`.
    ///
    /// # Safety
    ///
    /// `obj` is null or an object of this backend that was not released.
    unsafe fn release_obj(&self, obj: *mut dfs_obj_t) -> c_int {
        if let Some(rc) = self.enter("dfs_release") {
            return rc;
        }
        if obj.is_null() {
            return libc::EINVAL;
        }
        self.objects.fetch_sub(1, Ordering::SeqCst);
        // SAFETY: created by new_obj, released once by the crate.
        let released = unsafe { Box::from_raw(obj as *mut MemObj) };
        {
            let mut handles = self.handles.lock().unwrap();
            if let Some(n) = handles.get_mut(&released.oid) {
                *n -= 1;
                if *n == 0 {
                    handles.remove(&released.oid);
                }
            }
        }
        // The last handle of an object without a name: the object goes.
        let mut st = self.state.lock().unwrap();
        self.reclaim(&mut st, vec![released.oid]);
        0
    }

    /// Run the body of a call, noting its entry and its result in the log
    /// of test builds.
    fn logged(&self, op: &'static str, cookie: u64, f: impl FnOnce() -> c_int) -> c_int {
        #[cfg(all(test, feature = "mock"))]
        self.note(op, cookie, None);
        let rc = f();
        #[cfg(all(test, feature = "mock"))]
        self.note(op, cookie, Some(rc));
        #[cfg(not(all(test, feature = "mock")))]
        let _ = (op, cookie);
        rc
    }

    #[cfg(all(test, feature = "mock"))]
    fn note(&self, op: &'static str, cookie: u64, returned: Option<c_int>) {
        self.log.lock().unwrap().push(Logged {
            op,
            cookie,
            thread: std::thread::current().id(),
            thread_name: std::thread::current().name().map(str::to_string),
            returned,
        });
    }

    /// The whole call log so far.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn log(&self) -> Vec<Logged> {
        self.log.lock().unwrap().clone()
    }

    /// The call log so far, for calls named `op`.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn log_of(&self, op: &str) -> Vec<Logged> {
        self.log
            .lock()
            .unwrap()
            .iter()
            .filter(|l| l.op == op)
            .cloned()
            .collect()
    }

    #[cfg_attr(
        not(any(feature = "eq", all(test, feature = "mock"))),
        allow(dead_code)
    )]
    pub(crate) fn stamp(&self) -> Stamp {
        self.stamp
    }

    /// The backend, in the process that made it. In another one the
    /// reference is leaked with the refusal: the last one would free the
    /// backend, and a lock of the allocator may be held for ever there.
    pub(crate) fn of_this_process(self: Arc<Self>) -> Result<Arc<Self>> {
        match self.stamp.check_cold() {
            Ok(()) => Ok(self),
            Err(e) => {
                std::mem::forget(self);
                Err(e)
            }
        }
    }

    pub(crate) fn ensure_init(&self) -> Result<()> {
        let _g = self.init_lock.lock().unwrap_or_else(|e| e.into_inner());
        if !self.daos_ready.load(Ordering::SeqCst) {
            // SAFETY: no pointers involved.
            let rc = unsafe { self.daos_init() };
            if rc != 0 {
                return Err(Error::daos("daos_init", rc));
            }
        }
        if !self.dfs_ready.load(Ordering::SeqCst) {
            // SAFETY: no pointers involved.
            let rc = unsafe { self.dfs_init() };
            if rc != 0 {
                return Err(Error::Dfs {
                    op: "dfs_init",
                    errno: rc,
                    path: None,
                });
            }
        }
        Ok(())
    }

    /// Number of calls of `op` (a C function name such as `"dfs_open"`).
    pub fn calls(&self, op: &str) -> u64 {
        self.calls.lock().unwrap().get(op).copied().unwrap_or(0)
    }

    /// Make every later call of `op` sleep for `delay` (real time), after
    /// the call was counted and before a pause or an injected result is
    /// looked at. `Duration::ZERO` removes the delay. `op` is the exported
    /// C name, as for [`MemDfs::fail_next`].
    pub fn latency(&self, op: &str, delay: Duration) {
        let mut latency = self.latency.lock().unwrap();
        if delay.is_zero() {
            latency.remove(op);
        } else {
            latency.insert(op.to_string(), delay);
        }
    }

    /// Limit the bytes of file data this backend holds; `None` removes the
    /// limit.
    ///
    /// The limit is one figure for the backend: every mount of it shows
    /// the same tree, whatever container it names. A `dfs_write` or a
    /// `dfs_punch` that would grow the data beyond the limit stores
    /// nothing and returns `ENOSPC`. Overwrites inside the current size
    /// cost nothing, and a limit below what is stored refuses every growth
    /// and nothing else. The bytes of a file come back when its name is
    /// removed or replaced, also while handles are open on it; destroying
    /// a container gives nothing back.
    ///
    /// Object, key-value and array data are not counted. For `DER_NOSPACE`
    /// from those calls use [`MemDfs::fail_next`] with `-1007`.
    pub fn capacity(&self, bytes: Option<u64>) {
        self.state.lock().unwrap().limit = bytes;
    }

    /// Bytes this backend copied into callers' buffers so far: by
    /// `dfs_read`, `daos_array_read`, `daos_obj_fetch` and `daos_kv_get`.
    /// Counted when copied, also for a call that fails afterwards.
    pub fn bytes_read(&self) -> u64 {
        self.bytes_read.load(Ordering::Relaxed)
            + self.daos.lock().objs.bytes_read.load(Ordering::Relaxed)
    }

    /// Bytes this backend stored from callers' buffers so far: by
    /// `dfs_write`, `daos_array_write`, `daos_obj_update` and
    /// `daos_kv_put`. Counted when stored, also for a call that fails
    /// afterwards.
    pub fn bytes_written(&self) -> u64 {
        self.bytes_written.load(Ordering::Relaxed)
            + self.daos.lock().objs.bytes_written.load(Ordering::Relaxed)
    }

    /// The running count of file data bytes, and the same figure counted
    /// again from the tree.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn usage(&self) -> (u64, u64) {
        let st = self.state.lock().unwrap();
        (
            st.used,
            st.nodes.values().map(|n| n.data.len() as u64).sum(),
        )
    }

    /// The arguments of the last `daos_obj_update`.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn last_update(&self) -> Option<objects::Update> {
        self.daos.lock().objs.last_update.clone()
    }

    /// The sleeps made for [`MemDfs::latency`] so far.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn sleeps(&self) -> Vec<(String, Duration)> {
        self.sleeps.lock().unwrap().clone()
    }

    /// Make the next call of `op` return `rc` (an errno for `dfs_*`, a
    /// negative DER code for `daos_*`). `op` is the exported C name, for
    /// example `"daos_pool_connect2"` or `"dfs_mount"`. A call with an
    /// event returns `rc` before the event is touched, as a call the
    /// library never launched does.
    pub fn fail_next(&self, op: &str, rc: i32) {
        self.fail_nth(op, 0, rc, 1);
    }

    /// Let `skip` calls of `op` pass, then make `times` calls return `rc`.
    pub fn fail_nth(&self, op: &str, skip: u32, rc: i32, times: u32) {
        self.faults.lock().unwrap().push(Fault {
            op: op.to_string(),
            skip,
            times,
            rc,
        });
    }

    /// Remove the pending faults of [`MemDfs::fail_next`],
    /// [`MemDfs::fail_nth`] and [`MemDfs::fail_after_partial`]. Those of
    /// [`MemDfs::inject_key2big`], `MemDfs::fail_completion` and
    /// `MemDfs::leave_unlaunched` stay.
    pub fn clear_faults(&self) {
        self.faults.lock().unwrap().clear();
        self.partial.lock().unwrap().clear();
        self.daos.lock().objs.partial.clear();
    }

    /// Make the next call of `op` fail with `rc` after it handled only the
    /// leading part of its data. `op` is one of `"dfs_read"`,
    /// `"dfs_write"`, `"daos_array_read"` and `"daos_array_write"`; any
    /// other name panics. One shot; [`MemDfs::clear_faults`] removes it.
    ///
    /// The next blocking call of `op` that passes its argument checks, or
    /// the next file call with an event that does, handles the leading
    /// `min(bytes, buffer length)` bytes of its request and returns `rc`.
    /// An array call with an event takes the failure when it is submitted,
    /// before its checks, which run when it completes: an operation
    /// submitted earlier is not affected, and when the taken call then
    /// fails a check (a handle opened with another cell size gets
    /// `-DER_INVAL`), nothing is transferred and the failure is used up, so
    /// the next call does not get it. `bytes` is an upper limit on that
    /// part, not a promise of bytes moved:
    ///
    /// - A read puts into the leading part of the destination exactly what
    ///   a read of the same request would have put there, and touches
    ///   nothing else: a file read near the end of the file copies only
    ///   the bytes that exist, an array read leaves the bytes of holes as
    ///   a read of that array type does. The counts a read reports are not
    ///   written.
    /// - A file write stores the leading bytes at the offset, and the file
    ///   grows as a write of those bytes would grow it. When that growth
    ///   does not fit under [`MemDfs::capacity`], nothing is stored and
    ///   the call returns `ENOSPC` instead of `rc`.
    /// - An array write stores the leading bytes in the order of the
    ///   buffer. A cell that receives only some of its bytes keeps the
    ///   others (zero for a cell that did not exist), and the array grows
    ///   to the last cell that received a byte.
    pub fn fail_after_partial(&self, op: &str, bytes: u64, rc: i32) {
        match op {
            "dfs_read" | "dfs_write" => {
                self.partial
                    .lock()
                    .unwrap()
                    .insert(op.to_string(), (bytes, rc));
            }
            "daos_array_read" | "daos_array_write" => {
                self.daos
                    .lock()
                    .objs
                    .partial
                    .insert(op == "daos_array_write", (bytes, rc));
            }
            other => panic!(
                "fail_after_partial takes dfs_read, dfs_write, daos_array_read or \
                 daos_array_write, not {other}"
            ),
        }
    }

    /// Block the next call of `op` until the returned handle is released or
    /// dropped.
    pub fn pause_next(&self, op: &str) -> PauseHandle {
        let state: PauseCell = Arc::new((Mutex::new(PauseState::default()), Condvar::new()));
        self.pauses
            .lock()
            .unwrap()
            .insert(op.to_string(), state.clone());
        PauseHandle { state }
    }

    /// Block a later call of `op`: pauses queue up, one per call, after
    /// the one of [`MemDfs::pause_next`].
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn pause_also(&self, op: &str) -> PauseHandle {
        self.queue_pause(op, None)
    }

    /// Block the next call of `op` and make that same call return `rc`
    /// once released.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn pause_failing(&self, op: &str, rc: i32) -> PauseHandle {
        self.queue_pause(op, Some(rc))
    }

    #[cfg(all(test, feature = "mock"))]
    fn queue_pause(&self, op: &str, fail: Option<c_int>) -> PauseHandle {
        let st = PauseState {
            fail,
            ..PauseState::default()
        };
        let state: PauseCell = Arc::new((Mutex::new(st), Condvar::new()));
        self.queued
            .lock()
            .unwrap()
            .entry(op.to_string())
            .or_default()
            .push_back(state.clone());
        PauseHandle { state }
    }

    /// Every call so far, counted before the backend takes a lock.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn calls_total(&self) -> u64 {
        self.total.load(Ordering::SeqCst)
    }

    /// Hold the lock of this backend's connection registry until the
    /// returned value drops; for fork tests (a lock held by a parent thread
    /// at the fork).
    #[doc(hidden)]
    pub fn hold_registry_lock(&self) -> RegistryHold<'_> {
        RegistryHold {
            _guard: self.registry.lock(),
        }
    }

    /// [`close_all`](crate::close_all) for this backend: close admission,
    /// close every pool and container handle of it that can be closed
    /// within `timeout` on its own helper thread, and accept new connects
    /// again. In a fork child it returns an empty report and does nothing.
    pub fn close_all(&self, timeout: Duration) -> crate::CloseReport {
        if self.stamp.check_cold().is_err() {
            return crate::CloseReport::default();
        }
        crate::shutdown::close_all_on(&self.registry, self.stamp, timeout, false)
    }

    /// [`shutdown`](crate::shutdown) for this backend: [`MemDfs::close_all`],
    /// and admission stays closed for good. In a fork child it returns an
    /// empty report and does nothing.
    pub fn shutdown(&self, timeout: Duration) -> crate::CloseReport {
        if self.stamp.check_cold().is_err() {
            return crate::CloseReport::default();
        }
        crate::shutdown::close_all_on(&self.registry, self.stamp, timeout, true)
    }

    /// [`stats`](crate::stats) for this backend. Takes no lock.
    pub fn stats(&self) -> crate::Stats {
        crate::stats::stats_of(&self.registry, self.stamp)
    }

    /// The servers forget every open pool handle and the container handles
    /// opened on them, as after a pool eviction. The local records stay:
    /// afterwards data and query calls with such a handle return
    /// `-DER_NO_HDL` and DFS calls on a mount over it `EINVAL`, while
    /// `dfs_umount` returns 0, `daos_cont_close` returns `-DER_BUSY` as long
    /// as objects of the container are open (else 0), and
    /// `daos_pool_disconnect` returns `-DER_BUSY` as long as containers of
    /// the pool are open (else 0). Handles opened afterwards are not
    /// affected. Does nothing in a fork child.
    pub fn evict_pool_handles(&self) {
        if self.stamp.check_cold().is_err() {
            return;
        }
        self.daos.evict_pools();
    }

    /// The servers forget every open container handle, with the same
    /// effect as [`MemDfs::evict_pool_handles`] on the containers.
    /// Does nothing in a fork child.
    pub fn evict_container_handles(&self) {
        if self.stamp.check_cold().is_err() {
            return;
        }
        self.daos.evict_conts();
    }

    /// The local record of every open object, KV and array handle goes, as
    /// if each was closed behind the crate. Calls with these handles return
    /// `-DER_NO_HDL`, their close included, and they no longer keep their
    /// container handle busy. Does nothing in a fork child.
    pub fn evict_object_handles(&self) {
        if self.stamp.check_cold().is_err() {
            return;
        }
        self.daos.evict_objects();
    }

    /// The client gets a newer pool map, as after the loss of a target.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn change_pool_map(&self) {
        self.daos.lock().map_changes += 1;
    }

    /// Everything that is stored now happened `secs` seconds earlier.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn age(&self, secs: i64) {
        for n in self.state.lock().unwrap().nodes.values_mut() {
            n.mtime -= secs;
            n.ctime -= secs;
            n.written = n.written.map(|t| t - secs);
        }
    }

    /// Every entry that is stored now belongs to the group `gid`.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn set_group(&self, gid: u32) {
        for n in self.state.lock().unwrap().nodes.values_mut() {
            n.gid = gid;
        }
    }

    /// Every file that is stored now has lost a part of its data, as one
    /// without redundancy does with a target of the pool.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn lose_data(&self) {
        for n in self.state.lock().unwrap().nodes.values_mut() {
            n.lost = n.mode & sys::S_IFMT == sys::S_IFREG;
        }
    }

    /// Give the symbolic link `path` another value and leave its object id.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn retarget(&self, path: &str, value: &str) {
        let mut st = self.state.lock().unwrap();
        let names = path.split('/').filter(|n| !n.is_empty());
        let oid = names.fold(ROOT, |dir, name| st.child(dir, name.as_bytes()).unwrap());
        let node = st.nodes.get_mut(&oid).unwrap();
        assert_eq!(node.mode & sys::S_IFMT, sys::S_IFLNK, "{path}");
        node.link = value.into();
    }

    /// Objects opened (`dfs_open`, `dfs_lookup`) and not yet released.
    pub fn open_objects(&self) -> usize {
        self.objects.load(Ordering::SeqCst)
    }

    /// Objects handed out by `dfs_open` and `dfs_lookup` so far.
    pub fn objects_created(&self) -> usize {
        self.created.load(Ordering::SeqCst)
    }

    /// Mounts (`dfs_mount`) not yet unmounted.
    pub fn open_mounts(&self) -> usize {
        self.mounts.load(Ordering::SeqCst)
    }

    /// Event queues (`daos_eq_create`) not yet destroyed (feature `eq`).
    #[cfg(feature = "eq")]
    pub fn open_queues(&self) -> usize {
        self.events.open()
    }

    /// The flags of every `daos_eq_destroy`, in order.
    #[cfg(all(test, feature = "eq"))]
    pub(crate) fn destroy_flags(&self) -> Vec<u64> {
        self.events.destroy_flags()
    }

    /// The `wait_running`, timeout and `n_events` arguments of every
    /// `daos_eq_poll`, in order.
    #[cfg(all(test, feature = "eq"))]
    pub(crate) fn eq_polls(&self) -> Vec<(c_int, i64, std::os::raw::c_uint)> {
        self.events.polls()
    }

    /// The greatest number of threads seen inside one `daos_eq_poll`.
    #[cfg(all(test, feature = "eq"))]
    pub(crate) fn eq_max_inside(&self) -> usize {
        self.events.max_inside()
    }

    /// Hold the lock of the in-memory events until `go` is dropped or
    /// sends; `held` is told once it is held.
    #[cfg(all(test, feature = "eq"))]
    pub(crate) fn hold_events_lock(
        &self,
        held: std::sync::mpsc::SyncSender<()>,
        go: std::sync::mpsc::Receiver<()>,
    ) {
        self.events.hold_lock(held, go);
    }

    /// Complete every operation launched from now on on a thread of its
    /// own, until the returned value is dropped. One operation at a time.
    ///
    /// The thread is started here, before any submit, and waits on one
    /// slot. A launch fills that slot as its last step and touches nothing
    /// of the backend afterwards. The thread takes the work, runs the body
    /// of the call, which writes the size and the value bytes through the
    /// addresses the call was given, and only then takes the lock of the
    /// events and marks the event complete. So the lock of the events is
    /// the one edge from this thread to the submitting thread, and a test
    /// that reads the kind of an operation between its native call and the
    /// first time the submitting thread takes that lock races with the
    /// write. `kv_submit_and_completion_without_a_common_lock` depends on
    /// these two properties.
    #[cfg(all(test, feature = "eq"))]
    pub(crate) fn complete_outside(self: &Arc<Self>) -> OutsideCompleter {
        let outside = Arc::new(events::Outside::default());
        let m = Arc::clone(self);
        let o = Arc::clone(&outside);
        let thread = std::thread::Builder::new()
            .name("mock-completer".into())
            .spawn(move || {
                while let Some((cookie, addr, p)) = o.take() {
                    let rc = match p.fixed() {
                        Some(rc) => rc,
                        // SAFETY: the pointers of a checked call whose
                        // operation the library still owns.
                        None => unsafe { m.run_io(&p) },
                    };
                    m.events.complete_outside(cookie, addr, rc);
                }
            })
            .expect("the completing thread starts");
        self.events.set_outside(Some(Arc::clone(&outside)));
        OutsideCompleter {
            m: Arc::clone(self),
            outside,
            thread: Some(thread),
        }
    }

    /// Hold the completions of the operations launched from now on until
    /// the returned value lets them go or is dropped (feature `eq`).
    #[cfg(feature = "eq")]
    pub fn hold_completions(&self) -> CompletionHold {
        CompletionHold::new(Arc::clone(&self.events), self.stamp())
    }

    /// The order in which operations complete at a poll (feature `eq`;
    /// `Fifo` by default).
    #[cfg(feature = "eq")]
    pub fn complete_order(&self, order: CompletionOrder) {
        self.events.set_order(order);
    }

    /// Complete an operation inside the call that launches it, unless it is
    /// held (feature `eq`).
    #[cfg(feature = "eq")]
    pub fn complete_inline(&self, yes: bool) {
        self.events.set_inline(yes);
    }

    /// The next call of `op` with an event is accepted and completes with
    /// `rc` without running its body (feature `eq`). The call takes the
    /// failure when it is launched, so an operation of `op` launched
    /// earlier and still running is not affected. A blocking call does not
    /// take it.
    #[cfg(feature = "eq")]
    pub fn fail_completion(&self, op: &str, rc: i32) {
        self.events.fail_completion(op, rc);
    }

    /// The next call of `op` with an event returns 0, stores `rc` in the
    /// event and launches nothing (feature `eq`). A blocking call does not
    /// take it.
    #[cfg(feature = "eq")]
    pub fn leave_unlaunched(&self, op: &str, rc: i32) {
        self.events.leave_unlaunched(op, rc);
    }

    /// Operations with an event that are running, and that completed and
    /// were not reaped, over every queue (feature `eq`).
    #[cfg(feature = "eq")]
    pub fn queued_events(&self) -> (usize, usize) {
        self.events.queued()
    }

    /// Pool handles (`daos_pool_connect`) not yet disconnected.
    pub fn open_pool_handles(&self) -> usize {
        self.daos.pool_handles()
    }

    /// Container handles (`daos_cont_open`) not yet closed.
    pub fn open_container_handles(&self) -> usize {
        self.daos.container_handles()
    }

    /// Property lists from `daos_prop_alloc` not yet freed.
    pub fn open_property_lists(&self) -> usize {
        self.daos.prop_lists()
    }

    /// Object, key-value and array handles open (`daos_obj_open`,
    /// `daos_kv_open`, `daos_array_create`/`open`) and not yet closed.
    pub fn open_object_handles(&self) -> usize {
        self.daos.lock().objs.handles.len()
    }

    /// Transactions open and not yet closed.
    pub fn open_transactions(&self) -> usize {
        self.daos.lock().objs.txs.len()
    }

    /// Those that cannot write: opened with `DAOS_TF_RDONLY`, or for a snapshot.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn read_only_transactions(&self) -> usize {
        let inner = self.daos.lock();
        inner.objs.txs.values().filter(|t| t.read_only).count()
    }

    /// Make the next `times` key list calls return `DER_KEY2BIG`, reporting
    /// `needed` as the key length (`None`: the buffer's own capacity, an
    /// exact fit).
    pub fn inject_key2big(&self, times: u32, needed: Option<u64>) {
        self.daos.lock().objs.key2big = (times, needed);
    }

    /// Existing containers: UUID, label, POSIX layout.
    pub fn containers(&self) -> Vec<(crate::Uuid, Option<String>, bool)> {
        self.daos.containers()
    }

    /// When set, `dfs_iterate` returns no names and never reaches the end.
    pub fn set_iterate_stall(&self, yes: bool) {
        self.iterate_stall.store(yes, Ordering::SeqCst);
    }

    /// When set, `dfs_iterate` passes a null name to the callback (a broken
    /// library), which makes the crate's callback panic internally.
    pub fn set_iterate_null_name(&self, yes: bool) {
        self.iterate_null_name.store(yes, Ordering::SeqCst);
    }

    /// When set, `dfs_iterate` brings every name twice in one call, as it can
    /// do for a directory of an erasure-code class. With `size > 0`, a call for
    /// one name returns `EINVAL` in this mode.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn list_names_twice(&self, yes: bool) {
        self.iterate_twice.store(yes, Ordering::SeqCst);
    }

    /// As `enter`, for a call in transaction `th`: an injected
    /// `DER_TX_RESTART` moves the transaction to the state libdaos gives it
    /// (only restart or close).
    fn enter_tx(&self, op: &str, th: daos_handle_t) -> Option<c_int> {
        let rc = self.enter(op)?;
        if th.cookie != 0 && rc == -2025 {
            self.daos.lock().tx_restart_needed(th);
        }
        Some(rc)
    }

    /// Count the call, honour a pause, and return an injected result.
    fn enter(&self, op: &str) -> Option<c_int> {
        #[cfg(all(test, feature = "mock"))]
        self.total.fetch_add(1, Ordering::SeqCst);
        *self
            .calls
            .lock()
            .unwrap()
            .entry(op.to_string())
            .or_insert(0) += 1;
        let delay = self.latency.lock().unwrap().get(op).copied();
        if let Some(delay) = delay {
            #[cfg(all(test, feature = "mock"))]
            self.sleeps.lock().unwrap().push((op.to_string(), delay));
            std::thread::sleep(delay);
        }
        let pause = self.pauses.lock().unwrap().remove(op);
        #[cfg(all(test, feature = "mock"))]
        let pause = pause.or_else(|| {
            self.queued
                .lock()
                .unwrap()
                .get_mut(op)
                .and_then(|q| q.pop_front())
        });
        if let Some(p) = pause {
            let (m, cv) = &*p;
            let mut g = m.lock().unwrap();
            g.entered = true;
            #[cfg(all(test, feature = "mock"))]
            {
                g.thread = Some(std::thread::current().id());
                g.thread_name = std::thread::current().name().map(str::to_string);
            }
            cv.notify_all();
            while !g.released {
                g = cv.wait(g).unwrap();
            }
            #[cfg(all(test, feature = "mock"))]
            if let Some(rc) = g.fail {
                return Some(rc);
            }
        }
        // After a pause: a parked call can be made to panic once released.
        #[cfg(all(test, feature = "mock"))]
        {
            let mut p = self.panics.lock().unwrap();
            if let Some(i) = p.iter().position(|x| x == op) {
                p.remove(i);
                drop(p);
                panic!("test action: {op} panics");
            }
        }
        let mut faults = self.faults.lock().unwrap();
        let i = faults.iter().position(|f| f.op == op)?;
        let f = &mut faults[i];
        if f.skip > 0 {
            f.skip -= 1;
            return None;
        }
        let rc = f.rc;
        f.times -= 1;
        if f.times == 0 {
            faults.remove(i);
        }
        Some(rc)
    }

    fn new_obj(
        &self,
        found: Found,
        mode: u32,
        flags: c_int,
        defaults: (u32, u64),
    ) -> *mut dfs_obj_t {
        self.objects.fetch_add(1, Ordering::SeqCst);
        self.created.fetch_add(1, Ordering::SeqCst);
        *self.handles.lock().unwrap().entry(found.oid).or_insert(0) += 1;
        Box::into_raw(Box::new(MemObj {
            oid: found.oid,
            parent: found.parent,
            name: found.name,
            mode,
            flags,
            defaults,
        })) as *mut dfs_obj_t
    }

    /// Change what the entry of directory handle `obj` records. Like DAOS
    /// 2.6.4, no open handle learns of it, also not `obj`; for the root
    /// directory the copy of mount `dfs` is updated, and of no other
    /// mount.
    ///
    /// # Safety
    ///
    /// `dfs` is a mount and `obj` a handle of this backend.
    unsafe fn record_default(
        &self,
        dfs: *mut dfs_t,
        obj: *mut dfs_obj_t,
        set: impl FnOnce(&mut Node),
    ) -> std::result::Result<(), c_int> {
        // SAFETY: pointers this backend created.
        let (m, o) = unsafe { (&*(dfs as *const MemMount), &*(obj as *const MemObj)) };
        if m.read_only {
            return Err(libc::EPERM);
        }
        if o.mode & sys::S_IFMT != sys::S_IFDIR {
            return Err(libc::ENOTSUP);
        }
        let mut st = self.state.lock().unwrap();
        // The entry is updated by the directory and the name of the handle
        // and must still be there.
        let named = if o.oid == ROOT {
            Some(ROOT)
        } else {
            st.child(o.parent, &o.name)
        };
        if named != Some(o.oid) || st.unseen.contains(&(o.parent, o.name.clone())) {
            return Err(libc::ENOENT);
        }
        let node = st.nodes.get_mut(&o.oid).ok_or(libc::ENOENT)?;
        set(node);
        if o.oid == ROOT {
            *m.root.lock().unwrap() = (node.def_class, node.def_chunk);
        }
        Ok(())
    }

    /// The defaults a handle of object `oid` starts with: for the root the
    /// copy of mount `dfs`, else what the entry records.
    ///
    /// # Safety
    ///
    /// `dfs` is a mount of this backend.
    unsafe fn defaults_of(st: &State, dfs: *mut dfs_t, oid: u64) -> (u32, u64) {
        if oid == ROOT {
            // SAFETY: a pointer this backend created.
            return *unsafe { &*(dfs as *const MemMount) }.root.lock().unwrap();
        }
        st.nodes
            .get(&oid)
            .map_or((0, 0), |n| (n.def_class, n.def_chunk))
    }

    /// The defaults a create through `parent` uses (NULL: the root copy of
    /// mount `dfs`).
    ///
    /// # Safety
    ///
    /// `dfs` is a mount and `parent` NULL or a handle of this backend.
    unsafe fn parent_defaults(dfs: *mut dfs_t, parent: *mut dfs_obj_t) -> (u32, u64) {
        if parent.is_null() {
            // SAFETY: a pointer this backend created.
            return *unsafe { &*(dfs as *const MemMount) }.root.lock().unwrap();
        }
        // SAFETY: a pointer this backend created.
        unsafe { &*(parent as *const MemObj) }.defaults
    }

    /// Drop every object of `candidates` that has neither a name nor an
    /// open handle, with what such a directory still held.
    fn reclaim(&self, st: &mut State, mut candidates: Vec<u64>) {
        while let Some(oid) = candidates.pop() {
            if oid == ROOT || self.handles.lock().unwrap().contains_key(&oid) || st.is_named(oid) {
                continue;
            }
            if let Some(node) = st.nodes.remove(&oid) {
                // What was written through a handle after the name went.
                st.used -= node.data.len() as u64;
                for (name, c) in node.children {
                    st.unseen.remove(&(oid, name));
                    st.count_name(Some(c), -1);
                    candidates.push(c);
                }
            }
        }
    }

    /// Objects this backend holds, and the bytes their content keeps
    /// allocated.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn stored(&self) -> (usize, usize) {
        let st = self.state.lock().unwrap();
        (
            st.nodes.len(),
            st.nodes.values().map(|n| n.data.capacity()).sum(),
        )
    }

    /// The directory object of a parent handle (NULL = root). Like libdfs,
    /// a handle of a removed directory still names the removed object:
    /// entries created through it land there, out of reach of any path.
    unsafe fn dir_of(parent: *mut dfs_obj_t) -> std::result::Result<u64, c_int> {
        if parent.is_null() {
            return Ok(ROOT);
        }
        // SAFETY: the caller passes a pointer this backend created.
        let p = unsafe { &*(parent as *const MemObj) };
        if p.mode & sys::S_IFMT != sys::S_IFDIR {
            return Err(libc::ENOTDIR);
        }
        Ok(p.oid)
    }

    /// Where the walk of a link in the directory `parent` begins: with what
    /// its handle was opened through, or at the root for NULL.
    unsafe fn found_of(parent: *mut dfs_obj_t) -> Found {
        if parent.is_null() {
            return Found {
                oid: ROOT,
                parent: ROOT,
                name: b"/".to_vec(),
            };
        }
        // SAFETY: the caller passes a pointer this backend created.
        let p = unsafe { &*(parent as *const MemObj) };
        Found {
            oid: p.oid,
            parent: p.parent,
            name: p.name.clone(),
        }
    }

    /// The handle and the object behind it.
    unsafe fn obj_node(
        st: &mut State,
        obj: *mut dfs_obj_t,
    ) -> std::result::Result<(&MemObj, &mut Node), c_int> {
        if obj.is_null() {
            return Err(libc::EINVAL);
        }
        // SAFETY: the caller passes a pointer this backend created.
        let o = unsafe { &*(obj as *const MemObj) };
        match st.nodes.get_mut(&o.oid) {
            Some(n) => Ok((o, n)),
            None => Err(libc::ENOENT),
        }
    }

    /// Create the symbolic link `path` with `value` on the mount of `dfs`,
    /// through `dfs_open` of this backend.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn symlink(&self, dfs: &crate::Dfs, path: &str, value: &str) {
        let raw = dfs.mount.cookie() as *mut dfs_t;
        let (dir, name) = crate::path::split_parent(path).expect("not the root");
        let dir = std::ffi::CString::new(dir).unwrap();
        let name = std::ffi::CString::new(name).unwrap();
        let value = std::ffi::CString::new(value).unwrap();
        let mut parent: *mut dfs_obj_t = std::ptr::null_mut();
        let mut link: *mut dfs_obj_t = std::ptr::null_mut();
        // SAFETY: a live mount of this backend; NUL-terminated strings and
        // out-pointers to locals; every handle is released once.
        unsafe {
            let rc = self.dfs_lookup(
                raw,
                dir.as_ptr(),
                libc::O_RDWR,
                &mut parent,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            );
            assert_eq!(rc, 0, "lookup of the directory of {path}");
            let rc = self.dfs_open(
                raw,
                parent,
                name.as_ptr(),
                sys::S_IFLNK | 0o777,
                libc::O_RDWR | libc::O_CREAT | libc::O_EXCL,
                0,
                0,
                value.as_ptr(),
                &mut link,
            );
            assert_eq!(rc, 0, "creating the link {path}");
            assert_eq!(self.dfs_release(link), 0);
            assert_eq!(self.dfs_release(parent), 0);
        }
    }

    /// Whether the mount is read-only. `EINVAL`, as libdfs gives it, when
    /// the servers forgot the container or pool handle under the mount.
    unsafe fn mount_ro(&self, dfs: *mut dfs_t) -> std::result::Result<bool, c_int> {
        if dfs.is_null() {
            return Err(libc::EINVAL);
        }
        // SAFETY: the caller passes a pointer this backend created.
        let m = unsafe { &*(dfs as *const MemMount) };
        if !self.daos.lock().cont_live(m.coh) {
            return Err(libc::EINVAL);
        }
        Ok(m.read_only)
    }

    unsafe fn name_of<'a>(name: *const c_char) -> std::result::Result<&'a [u8], c_int> {
        if name.is_null() {
            return Err(libc::EINVAL);
        }
        // SAFETY: NUL-terminated string from the caller.
        let b = unsafe { CStr::from_ptr(name) }.to_bytes();
        if b.is_empty() || b.len() > sys::DFS_MAX_NAME || b.contains(&b'/') {
            return Err(libc::EINVAL);
        }
        Ok(b)
    }

    fn fill_stat(e: &Node, out: &mut stat_t) {
        *out = sys::zeroed_stat();
        out.st_mode = e.mode as _;
        out.st_size = e.data.len().max(e.link.len()) as _;
        // SAFETY: no preconditions.
        out.st_uid = unsafe { libc::geteuid() } as _;
        out.st_gid = e.gid as _;
        let modified = e.written.unwrap_or(e.mtime);
        let changed = e.written.map_or(e.ctime, |t| t.max(e.ctime));
        out.st_mtime = modified as _;
        out.st_ctime = changed as _;
        out.st_atime = modified.max(changed) as _;
    }
}

/// errno of a DER code, for the DFS calls of the stand-in.
fn der_to_errno(rc: c_int) -> c_int {
    if rc == 0 {
        0
    } else {
        crate::DerCode::from_rc(rc).to_errno()
    }
}

/// The property list and the creation attributes of a `dfs_attr_t` (NULL:
/// none, and the defaults).
///
/// # Safety
///
/// `attr` is NULL or points to a `dfs_attr_t`.
unsafe fn posix_attr(attr: *mut dfs_attr_t) -> (*mut daos_prop_t, daos::PosixAttr) {
    if attr.is_null() {
        return (std::ptr::null_mut(), daos::PosixAttr::default());
    }
    // SAFETY: a `dfs_attr_t` from the caller.
    let a = unsafe { &*attr };
    let hints = a
        .da_hints
        .iter()
        .take_while(|c| **c != 0)
        .map(|c| *c as u8)
        .collect();
    // As libdfs (DAOS 2.6.5 and 2.8): an erasure-code class given for
    // directories is dropped for the default, not for the class of all.
    let dir_oclass = match (a.da_dir_oclass_id, a.da_oclass_id) {
        (c, 0) if is_ec(c) => 0,
        (c, _) if is_ec(c) => DIR_CLASS,
        (c, _) => c,
    };
    let posix = daos::PosixAttr {
        mode: a.da_mode,
        chunk_size: a.da_chunk_size,
        oclass: a.da_oclass_id,
        dir_oclass,
        file_oclass: a.da_file_oclass_id,
        hints,
    };
    (a.da_props, posix)
}

macro_rules! tri {
    ($e:expr) => {
        match $e {
            Ok(v) => v,
            Err(rc) => return rc,
        }
    };
}

impl MemDfs {
    /// The I/O of a `dfs_read` whose checks passed: copy the file data at
    /// `off` into the buffers of `sgl`. Byte counters and a taken partial
    /// failure act here.
    ///
    /// # Safety
    ///
    /// `sgl` and `read_size` are those of a checked call and still valid.
    unsafe fn read_io(
        &self,
        st: &mut State,
        obj: *mut dfs_obj_t,
        sgl: *mut d_sg_list_t,
        off: u64,
        read_size: *mut u64,
        partial: Option<(u64, c_int)>,
    ) -> c_int {
        let (_, e) = tri!(unsafe { Self::obj_node(st, obj) });
        // SAFETY: as the caller promises.
        let sgl = unsafe { &*sgl };
        // A partial failure: only the leading bytes of the request are
        // handled.
        let mut budget = partial.map_or(usize::MAX, |(bytes, _)| {
            usize::try_from(bytes).unwrap_or(usize::MAX)
        });
        let mut pos = usize::try_from(off).unwrap_or(usize::MAX);
        let mut total = 0u64;
        for i in 0..sgl.sg_nr as usize {
            // SAFETY: i < sg_nr.
            let iov = unsafe { &*sgl.sg_iovs.add(i) };
            let want = iov.iov_len.min(budget);
            budget -= want;
            let avail = e.data.len().saturating_sub(pos);
            let n = avail.min(want);
            if n > 0 {
                // SAFETY: iov_buf has iov_len >= n writable bytes.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        e.data.as_ptr().add(pos),
                        iov.iov_buf as *mut u8,
                        n,
                    )
                };
            }
            pos = pos.saturating_add(n);
            total += n as u64;
        }
        self.bytes_read.fetch_add(total, Ordering::Relaxed);
        if let Some((_, rc)) = partial {
            // The count of a failed read is not reported.
            return rc;
        }
        // SAFETY: as the caller promises.
        unsafe { *read_size = total };
        0
    }

    /// The I/O of a `dfs_write` whose checks passed: store the buffers of
    /// `sgl` at `start`, the request ending at `end`. Capacity, byte
    /// counters and a taken partial failure act here.
    ///
    /// # Safety
    ///
    /// `sgl` is that of a checked call and still valid.
    unsafe fn write_io(
        &self,
        st: &mut State,
        obj: *mut dfs_obj_t,
        sgl: *mut d_sg_list_t,
        start: usize,
        mut end: usize,
        partial: Option<(u64, c_int)>,
    ) -> c_int {
        let (o, e) = tri!(unsafe { Self::obj_node(st, obj) });
        let oid = o.oid;
        // SAFETY: as the caller promises.
        let sgl = unsafe { &*sgl };
        // A partial failure: only the leading bytes of the request are
        // stored, and the file grows as a write of those bytes would.
        let mut budget = usize::MAX;
        if let Some((bytes, _)) = partial {
            budget = usize::try_from(bytes).unwrap_or(usize::MAX);
            end = end.min(start.saturating_add(budget));
        }
        // Nothing to store: as in libdfs the file is not changed, and the
        // capacity is not looked at.
        if end == start {
            return partial.map_or(0, |(_, rc)| rc);
        }
        let old = e.data.len();
        let new = old.max(end);
        let mut pos = start;
        if !st.fits(old, new) {
            return libc::ENOSPC;
        }
        let e = st.nodes.get_mut(&oid).expect("looked up above");
        e.data.resize(new, 0);
        for i in 0..sgl.sg_nr as usize {
            // SAFETY: i < sg_nr; iov_buf has iov_len readable bytes.
            let src = unsafe {
                let iov = &*sgl.sg_iovs.add(i);
                std::slice::from_raw_parts(iov.iov_buf as *const u8, iov.iov_len)
            };
            let src = &src[..src.len().min(budget)];
            budget -= src.len();
            e.data[pos..pos + src.len()].copy_from_slice(src);
            pos += src.len();
        }
        e.written = Some(now_secs());
        st.resized(old, new);
        self.bytes_written
            .fetch_add((pos - start) as u64, Ordering::Relaxed);
        partial.map_or(0, |(_, rc)| rc)
    }

    /// The I/O of an operation with an event, run when it completes.
    ///
    /// # Safety
    ///
    /// The pointers of `p` are those of the checked call and still valid.
    #[cfg(feature = "eq")]
    unsafe fn run_io(&self, p: &events::Pending) -> c_int {
        let none = crate::sys::DAOS_TX_NONE;
        let oh = daos_handle_t { cookie: p.args[0] };
        let key = p.args[1] as *const c_char;
        match p.op {
            // SAFETY (the three KV calls): as the caller promises; the key,
            // the size and the buffer are read and written now, at
            // completion, as the library uses them while it runs.
            "daos_kv_get" => {
                let (size, buf) = (p.args[2] as *mut u64, p.args[3] as *mut u8);
                return unsafe { self.daos.lock().kv_get(oh, none, 0, key, size, buf) };
            }
            "daos_kv_put" => {
                let (len, value) = (p.args[2], p.args[3] as *const u8);
                return unsafe { self.daos.lock().kv_put(oh, none, 0, key, len, value) };
            }
            "daos_kv_remove" => return unsafe { self.daos.lock().kv_remove(oh, none, key) },
            "daos_obj_fetch" | "daos_obj_update" => {
                let dkey = p.args[1] as *mut d_iov_t;
                let iods = p.args[2] as *mut daos_iod_t;
                let sgls = p.args[3] as *mut d_sg_list_t;
                let mut d = self.daos.lock();
                // SAFETY: as the caller promises; the keys, the iod and the
                // buffers are read, and the size of a fetch is written, now,
                // at completion, as the library uses them while it runs.
                return unsafe {
                    if p.op == "daos_obj_fetch" {
                        d.obj_fetch(oh, none, 0, dkey, 1, iods, sgls)
                    } else {
                        d.obj_update(oh, none, 0, dkey, 1, iods, sgls)
                    }
                };
            }
            _ => {}
        }
        if let "daos_array_read" | "daos_array_write" = p.op {
            let oh = daos_handle_t { cookie: p.args[0] };
            let iod = p.args[1] as *mut daos_array_iod_t;
            let sgl = p.args[2] as *mut d_sg_list_t;
            let write = p.op == "daos_array_write";
            // SAFETY: as the caller promises; the descriptors are read now,
            // at completion, as the library reads them while it runs.
            return unsafe {
                self.daos.lock().array_io(
                    oh,
                    crate::sys::DAOS_TX_NONE,
                    iod,
                    sgl,
                    write,
                    Partial::Taken(p.partial),
                )
            };
        }
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let obj = p.args[0] as *mut dfs_obj_t;
        let sgl = p.args[1] as *mut d_sg_list_t;
        let off = p.args[2];
        if p.op == "dfs_read" {
            // SAFETY: as the caller promises.
            return unsafe {
                self.read_io(&mut st, obj, sgl, off, p.args[3] as *mut u64, p.partial)
            };
        }
        // SAFETY: as the caller promises.
        let list = unsafe { &*sgl };
        let start = off as usize;
        let mut end = start;
        for i in 0..list.sg_nr as usize {
            // SAFETY: i < sg_nr.
            end += unsafe { (*list.sg_iovs.add(i)).iov_len };
        }
        // SAFETY: as the caller promises.
        unsafe { self.write_io(&mut st, obj, sgl, start, end, p.partial) }
    }

    /// A KV call with an event: launched, with the body run at completion.
    /// `args` are the handle, the key and two values of the call. The crate
    /// submits without a transaction and without flags; a call with either
    /// is refused as the library refuses an event it cannot take.
    #[cfg(feature = "eq")]
    fn launch_kv(
        &self,
        ev: *mut c_void,
        op: &'static str,
        th: daos_handle_t,
        flags: u64,
        args: [u64; 4],
    ) -> c_int {
        if th.cookie != 0 || flags != 0 || args[1] == 0 {
            return -daos::DER_INVAL;
        }
        let p = events::Pending::new(op, args, None);
        // SAFETY: the body runs while the library keeps the key, the size
        // and the buffer of the operation.
        self.events
            .launch(ev.cast(), op, p, &|p| unsafe { self.run_io(p) })
    }

    /// A fetch or an update of one akey with an event: launched, with the
    /// body run at completion. `args` are the handle, the dkey, the iod and
    /// the list of buffers. The crate submits one akey without a
    /// transaction and without flags; a call that differs is refused as the
    /// library refuses an event it cannot take.
    #[cfg(feature = "eq")]
    fn launch_obj(
        &self,
        ev: *mut c_void,
        op: &'static str,
        th: daos_handle_t,
        flags: u64,
        nr: u32,
        args: [u64; 4],
    ) -> c_int {
        if th.cookie != 0 || flags != 0 || nr != 1 || args[1] == 0 || args[2] == 0 {
            return -daos::DER_INVAL;
        }
        let p = events::Pending::new(op, args, None);
        // SAFETY: the body runs while the library keeps the keys, the
        // descriptors and the buffer of the operation.
        self.events
            .launch(ev.cast(), op, p, &|p| unsafe { self.run_io(p) })
    }

    /// An array call with an event: launched, with the body run at
    /// completion. The crate submits without a transaction; a call with
    /// one is refused as the library refuses an event it cannot take.
    #[cfg(feature = "eq")]
    fn launch_array(
        &self,
        ev: *mut c_void,
        op: &'static str,
        oh: daos_handle_t,
        th: daos_handle_t,
        iod: *mut daos_array_iod_t,
        sgl: *mut d_sg_list_t,
    ) -> c_int {
        if th.cookie != 0 || iod.is_null() || sgl.is_null() {
            return -daos::DER_INVAL;
        }
        // A pending partial failure belongs to the call submitted next: it
        // is taken here and applied by the body at completion, or used up
        // when a check of the body fails there.
        let partial = self
            .daos
            .lock()
            .objs
            .partial
            .remove(&(op == "daos_array_write"));
        let p = events::Pending::new(op, [oh.cookie, iod as u64, sgl as u64, 0], partial);
        // SAFETY: the body runs while the library keeps the descriptors
        // and the buffer of the operation.
        let rc = self
            .events
            .launch(ev.cast(), op, p, &|p| unsafe { self.run_io(p) });
        #[cfg(all(test, feature = "mock"))]
        if op == "daos_array_write" {
            self.pause_at("daos_array_write after launch");
        }
        rc
    }

    /// Every launch of an operation with an event so far: the function, the
    /// address of the event and the handle cookie of its queue.
    #[cfg(all(test, feature = "mock", feature = "eq"))]
    pub(crate) fn launches(&self) -> Vec<(String, usize, u64)> {
        self.events.launches()
    }

    /// A test pause point that is not a call: waits while a pause set with
    /// `pause_next(key)` holds it.
    #[cfg(all(test, feature = "mock", feature = "eq"))]
    fn pause_at(&self, key: &str) {
        let pause = self.pauses.lock().unwrap().remove(key);
        if let Some(p) = pause {
            let (m, cv) = &*p;
            let mut g = m.lock().unwrap();
            g.entered = true;
            g.thread = Some(std::thread::current().id());
            g.thread_name = std::thread::current().name().map(str::to_string);
            cv.notify_all();
            while !g.released {
                g = cv.wait(g).unwrap();
            }
        }
    }
}

// SAFETY: every method only dereferences pointers created by this backend
// (mounts, objects) or passed in by the crate with the libdfs meaning, and
// all shared state is behind mutexes or atomics.
unsafe impl Raw for MemDfs {
    fn registry(&self) -> &Registry {
        &self.registry
    }

    #[cfg(all(test, feature = "mock"))]
    fn test_point(&self, name: &str) {
        let mut p = self.panics.lock().unwrap();
        if let Some(i) = p.iter().position(|x| x == name) {
            p.remove(i);
            drop(p);
            panic!("test action: panic {name}");
        }
    }

    fn line(&self) -> sys::Line {
        self.model_line()
    }

    #[cfg(all(test, feature = "mock"))]
    fn lacks(&self, name: &'static str) -> Option<Error> {
        self.gone(name).then(|| Error::MissingSymbol {
            name,
            library: "the in-memory backend".into(),
        })
    }

    #[cfg(all(test, feature = "mock"))]
    fn test_variable(&self, name: &str) -> Option<Option<Vec<u8>>> {
        Some(self.variable(name))
    }

    #[cfg(all(test, feature = "mock"))]
    fn missing(&self, group: crate::sys::api::Group) -> Option<Error> {
        let missing = *self.missing.lock().unwrap();
        (missing == Some(group)).then(|| Error::MissingSymbol {
            name: "daos_cont_query",
            library: "the in-memory backend".into(),
        })
    }

    unsafe fn daos_init(&self) -> c_int {
        if let Some(rc) = self.enter("daos_init") {
            return rc;
        }
        self.daos_ready.store(true, Ordering::SeqCst);
        0
    }

    unsafe fn dfs_init(&self) -> c_int {
        if let Some(rc) = self.enter("dfs_init") {
            return rc;
        }
        if !self.daos_ready.load(Ordering::SeqCst) {
            return libc::EIO;
        }
        self.dfs_ready.store(true, Ordering::SeqCst);
        0
    }

    unsafe fn daos_pool_connect2(
        &self,
        pool: *const c_char,
        _sys: *const c_char,
        flags: u32,
        poh: *mut daos_handle_t,
        info: *mut c_void,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter("daos_pool_connect2") {
            return rc;
        }
        if !self.daos_ready.load(Ordering::SeqCst) {
            return -daos::DER_INVAL;
        }
        // SAFETY: pointers from the caller with the libdaos meaning.
        unsafe { self.daos.pool_connect(pool, flags, poh, info.cast()) }
    }

    unsafe fn daos_pool_disconnect(&self, poh: daos_handle_t, _ev: *mut c_void) -> c_int {
        self.logged("daos_pool_disconnect", poh.cookie, || {
            if let Some(rc) = self.enter("daos_pool_disconnect") {
                return rc;
            }
            self.daos.pool_disconnect(poh)
        })
    }

    unsafe fn daos_cont_open2(
        &self,
        poh: daos_handle_t,
        cont: *const c_char,
        flags: u32,
        coh: *mut daos_handle_t,
        info: *mut c_void,
        _ev: *mut c_void,
    ) -> c_int {
        self.logged("daos_cont_open2", poh.cookie, || {
            if let Some(rc) = self.enter("daos_cont_open2") {
                return rc;
            }
            // SAFETY: pointers from the caller with the libdaos meaning.
            unsafe { self.daos.cont_open(poh, cont, flags, coh, info.cast()) }
        })
    }

    unsafe fn daos_cont_close(&self, coh: daos_handle_t, _ev: *mut c_void) -> c_int {
        self.logged("daos_cont_close", coh.cookie, || {
            if let Some(rc) = self.enter("daos_cont_close") {
                return rc;
            }
            self.daos.cont_close(coh)
        })
    }

    unsafe fn daos_pool_query(
        &self,
        poh: daos_handle_t,
        ranks: *mut c_void,
        info: *mut sys::daos_pool_info_t,
        pool_prop: *mut daos_prop_t,
        _ev: *mut c_void,
    ) -> c_int {
        self.logged("daos_pool_query", poh.cookie, || {
            if let Some(rc) = self.enter("daos_pool_query") {
                return rc;
            }
            if !ranks.is_null() || !pool_prop.is_null() || info.is_null() {
                return -daos::DER_INVAL;
            }
            if !self.daos.lock().pool_live(poh.cookie) {
                return -daos::DER_NO_HDL;
            }
            // SAFETY: out-pointer from the caller.
            let info = unsafe { &mut *info };
            info.pi_uuid = daos::POOL_UUID;
            info.pi_ntargets = 8;
            info.pi_nnodes = 1;
            info.pi_map_ver = 1 + self.daos.lock().map_changes;
            info.pi_space.ps_ntargets = 8;
            info.pi_space.ps_space.s_total = [1 << 30, 1 << 34];
            info.pi_space.ps_space.s_free = [1 << 29, 1 << 33];
            info.pi_space.ps_free_min = [1 << 26, 1 << 30];
            info.pi_space.ps_free_max = [1 << 26, 1 << 30];
            info.pi_space.ps_free_mean = [1 << 26, 1 << 30];
            info.pi_rebuild_st.rs_state = 2;
            0
        })
    }

    unsafe fn daos_pool_local2global(&self, poh: daos_handle_t, glob: *mut d_iov_t) -> c_int {
        if let Some(rc) = self.enter("daos_pool_local2global") {
            return rc;
        }
        // SAFETY: a description of a buffer, or NULL.
        let Some(glob) = (unsafe { glob.as_mut() }) else {
            return -daos::DER_INVAL;
        };
        let d = self.daos.lock();
        // A local call: a handle that the servers have forgotten is still there.
        if !d.pools.contains_key(&poh.cookie) {
            return -daos::DER_NO_HDL;
        }
        let bytes = [poh.cookie, u64::from(1 + d.map_changes)];
        let len = std::mem::size_of_val(&bytes);
        let room = std::mem::replace(&mut glob.iov_buf_len, len);
        if glob.iov_buf.is_null() {
            return 0;
        }
        if room < len {
            return -daos::DER_TRUNC;
        }
        glob.iov_buf_len = room;
        glob.iov_len = len;
        // SAFETY: `room` writable bytes from the caller, and `len` of them are enough.
        unsafe { std::ptr::copy_nonoverlapping(bytes.as_ptr().cast(), glob.iov_buf, len) };
        0
    }

    unsafe fn daos_pool_query_target(
        &self,
        poh: daos_handle_t,
        tgt: u32,
        rank: u32,
        info: *mut sys::daos_target_info_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter("daos_pool_query_target") {
            return rc;
        }
        if !self.daos.lock().pool_live(poh.cookie) {
            return -daos::DER_NO_HDL;
        }
        if tgt >= 8 || rank != 0 || info.is_null() {
            return -daos::DER_NONEXIST;
        }
        // SAFETY: out-pointer from the caller.
        let info = unsafe { &mut *info };
        info.ta_state = 4; // DAOS_TS_UP_IN
        info.ta_space.s_total = [1 << 27, 1 << 31];
        info.ta_space.s_free = [1 << 26, 1 << 30];
        0
    }

    unsafe fn daos_pool_list_cont(
        &self,
        poh: daos_handle_t,
        ncont: *mut u64,
        cbuf: *mut sys::daos_pool_cont_info,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter("daos_pool_list_cont") {
            return rc;
        }
        // SAFETY: pointers from the caller with the libdaos meaning.
        unsafe { self.daos.list_cont(poh, ncont, cbuf) }
    }

    unsafe fn daos_cont_create2(
        &self,
        poh: daos_handle_t,
        uuid: *mut sys::uuid_t,
        cont_prop: *mut daos_prop_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter("daos_cont_create2") {
            return rc;
        }
        // SAFETY: pointers from the caller with the libdaos meaning.
        unsafe {
            self.daos
                .cont_create(poh, std::ptr::null(), cont_prop, uuid, None)
        }
    }

    unsafe fn daos_cont_create_with_label(
        &self,
        poh: daos_handle_t,
        label: *const c_char,
        cont_prop: *mut daos_prop_t,
        uuid: *mut sys::uuid_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter("daos_cont_create_with_label") {
            return rc;
        }
        if label.is_null() {
            return -daos::DER_INVAL;
        }
        // SAFETY: pointers from the caller with the libdaos meaning.
        unsafe { self.daos.cont_create(poh, label, cont_prop, uuid, None) }
    }

    unsafe fn daos_cont_destroy2(
        &self,
        poh: daos_handle_t,
        cont: *const c_char,
        force: c_int,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter("daos_cont_destroy2") {
            return rc;
        }
        // SAFETY: pointers from the caller with the libdaos meaning.
        unsafe { self.daos.cont_destroy(poh, cont, force) }
    }

    unsafe fn daos_cont_query(
        &self,
        coh: daos_handle_t,
        info: *mut sys::daos_cont_info_t,
        cont_prop: *mut daos_prop_t,
        _ev: *mut c_void,
    ) -> c_int {
        self.logged("daos_cont_query", coh.cookie, || {
            if let Some(rc) = self.enter("daos_cont_query") {
                return rc;
            }
            // SAFETY: pointers from the caller with the libdaos meaning.
            unsafe { self.daos.cont_query(coh, info, cont_prop) }
        })
    }

    unsafe fn daos_cont_create_snap(
        &self,
        coh: daos_handle_t,
        epoch: *mut u64,
        name: *mut c_char,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter("daos_cont_create_snap") {
            return rc;
        }
        if !name.is_null() {
            return -1010; // DER_NOSYS, like the DAOS client
        }
        self.daos.create_snap(coh, epoch)
    }

    unsafe fn daos_cont_list_snap(
        &self,
        coh: daos_handle_t,
        nr: *mut c_int,
        epochs: *mut u64,
        names: *mut *mut c_char,
        _anchor: *mut daos_anchor_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter("daos_cont_list_snap") {
            return rc;
        }
        if !names.is_null() {
            return -daos::DER_INVAL;
        }
        // SAFETY: pointers from the caller with the libdaos meaning.
        unsafe { self.daos.list_snap(coh, nr, epochs) }
    }

    unsafe fn daos_cont_destroy_snap(
        &self,
        coh: daos_handle_t,
        epr: sys::daos_epoch_range_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter("daos_cont_destroy_snap") {
            return rc;
        }
        self.daos.destroy_snap(coh, epr)
    }

    unsafe fn daos_prop_alloc(&self, entries_nr: u32) -> *mut daos_prop_t {
        let _ = self.enter("daos_prop_alloc");
        self.daos.prop_alloc(entries_nr)
    }

    unsafe fn daos_prop_free(&self, prop: *mut daos_prop_t) {
        let _ = self.enter("daos_prop_free");
        // SAFETY: from the caller.
        unsafe { self.daos.prop_free(prop) }
    }

    unsafe fn dfs_cont_create(
        &self,
        poh: daos_handle_t,
        uuid: *mut sys::uuid_t,
        attr: *mut dfs_attr_t,
        coh: *mut daos_handle_t,
        dfs: *mut *mut dfs_t,
    ) -> c_int {
        if let Some(rc) = self.enter("dfs_cont_create") {
            return rc;
        }
        if uuid.is_null() || !coh.is_null() || !dfs.is_null() {
            return libc::EINVAL;
        }
        // SAFETY: attr from the caller (may be NULL).
        let (props, posix) = unsafe { posix_attr(attr) };
        // SAFETY: pointers from the caller with the libdfs meaning.
        let rc = unsafe {
            self.daos
                .cont_create(poh, std::ptr::null(), props, uuid, Some(posix))
        };
        der_to_errno(rc)
    }

    unsafe fn dfs_cont_create_with_label(
        &self,
        poh: daos_handle_t,
        label: *const c_char,
        attr: *mut dfs_attr_t,
        uuid: *mut sys::uuid_t,
        coh: *mut daos_handle_t,
        dfs: *mut *mut dfs_t,
    ) -> c_int {
        if let Some(rc) = self.enter("dfs_cont_create_with_label") {
            return rc;
        }
        if label.is_null() || !coh.is_null() || !dfs.is_null() {
            return libc::EINVAL;
        }
        // SAFETY: attr from the caller (may be NULL).
        let (props, posix) = unsafe { posix_attr(attr) };
        // SAFETY: pointers from the caller with the libdfs meaning.
        let rc = unsafe { self.daos.cont_create(poh, label, props, uuid, Some(posix)) };
        der_to_errno(rc)
    }

    unsafe fn daos_cont_alloc_oids(
        &self,
        coh: daos_handle_t,
        num_oids: u64,
        oid: *mut u64,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter("daos_cont_alloc_oids") {
            return rc;
        }
        if oid.is_null() || num_oids == 0 {
            return -daos::DER_INVAL;
        }
        self.daos.lock().alloc_oids(coh, num_oids, oid)
    }

    unsafe fn daos_obj_generate_oid2(
        &self,
        coh: daos_handle_t,
        oid: *mut daos_obj_id_t,
        otype: u32,
        cid: u32,
        hints: u16,
        _args: u32,
    ) -> c_int {
        if let Some(rc) = self.enter("daos_obj_generate_oid2") {
            return rc;
        }
        if oid.is_null() || otype > 14 || otype == 1 {
            return -daos::DER_INVAL;
        }
        // A local call: it needs the local record only.
        if !self.daos.lock().cont_known(coh) {
            return -daos::DER_NO_HDL;
        }
        // OC_UNKNOWN: S1 by default, RP_2G1 with the replication hint.
        let cid = match cid {
            0 if hints & (1 << 2) != 0 => (8 << 24) | 1,
            0 => (1 << 24) | 1,
            c => c,
        };
        if !class_fits(cid) {
            return -daos::DER_INVAL;
        }
        let (ord, grp) = (u64::from(cid >> 24), u64::from(cid & 0xFFFF));
        // SAFETY: in/out pointer from the caller.
        unsafe {
            let o = &mut *oid;
            o.hi = (o.hi & 0xFFFF_FFFF) | (u64::from(otype) << 56) | (ord << 48) | (grp << 32);
        }
        0
    }

    unsafe fn daos_oclass_name2id(&self, name: *const c_char) -> c_int {
        let _ = self.enter("daos_oclass_name2id");
        // SAFETY: NUL-terminated name from the caller.
        let n = unsafe { CStr::from_ptr(name) }.to_bytes();
        let n = n.strip_prefix(b"OC_").unwrap_or(n);
        crate::ObjectClass::NAMED
            .iter()
            .find(|e| e.0.as_bytes().strip_prefix(b"OC_") == Some(n))
            .map_or(0, |e| e.1.id() as c_int)
    }

    unsafe fn daos_oclass_id2name(&self, oc_id: u32, name: *mut c_char) -> c_int {
        let _ = self.enter("daos_oclass_id2name");
        match crate::ObjectClass::NAMED.iter().find(|e| e.1.id() == oc_id) {
            None => -daos::DER_NONEXIST,
            Some((n, _)) => {
                let n = &n.as_bytes()[3..];
                // SAFETY: the caller's buffer holds MAX_OBJ_CLASS_NAME_LEN + 1.
                unsafe {
                    std::ptr::copy_nonoverlapping(n.as_ptr() as *const c_char, name, n.len());
                    *name.add(n.len()) = 0;
                }
                0
            }
        }
    }

    unsafe fn daos_obj_open(
        &self,
        coh: daos_handle_t,
        oid: daos_obj_id_t,
        mode: u32,
        oh: *mut daos_handle_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter("daos_obj_open") {
            return rc;
        }
        self.daos
            .lock()
            .obj_open(coh, oid, mode, oh, ObjKind::Obj, None)
    }

    unsafe fn daos_obj_close(&self, oh: daos_handle_t, _ev: *mut c_void) -> c_int {
        self.logged("daos_obj_close", oh.cookie, || {
            if let Some(rc) = self.enter("daos_obj_close") {
                return rc;
            }
            self.daos.lock().obj_close(oh, ObjKind::Obj)
        })
    }

    unsafe fn daos_obj_punch(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        _flags: u64,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_obj_punch", th) {
            return rc;
        }
        // SAFETY: no pointers.
        unsafe { self.daos.lock().obj_punch(oh, th, None, None, None, 0) }
    }

    unsafe fn daos_obj_punch_dkeys(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        flags: u64,
        nr: u32,
        dkeys: *mut d_iov_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_obj_punch_dkeys", th) {
            return rc;
        }
        // libdaos punches exactly one dkey per call.
        if dkeys.is_null() || nr != 1 {
            return -daos::DER_INVAL;
        }
        // SAFETY: nr keys from the caller.
        unsafe {
            let k = std::slice::from_raw_parts(dkeys, nr as usize);
            self.daos
                .lock()
                .obj_punch(oh, th, Some(k), None, None, flags)
        }
    }

    unsafe fn daos_obj_punch_akeys(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        flags: u64,
        dkey: *mut d_iov_t,
        nr: u32,
        akeys: *mut d_iov_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_obj_punch_akeys", th) {
            return rc;
        }
        if akeys.is_null() || nr == 0 || dkey.is_null() {
            return -daos::DER_INVAL;
        }
        // SAFETY: nr keys from the caller.
        unsafe {
            let k = std::slice::from_raw_parts(akeys, nr as usize);
            self.daos
                .lock()
                .obj_punch(oh, th, None, Some(dkey), Some(k), flags)
        }
    }

    unsafe fn daos_obj_fetch(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        flags: u64,
        dkey: *mut d_iov_t,
        nr: u32,
        iods: *mut daos_iod_t,
        sgls: *mut d_sg_list_t,
        ioms: *mut c_void,
        ev: *mut c_void,
    ) -> c_int {
        // Noted first, also for a call an injected failure refuses.
        #[cfg(all(test, feature = "mock", feature = "eq"))]
        {
            // SAFETY: the dkey of the call, when not NULL.
            let dkey = (!dkey.is_null()).then(|| unsafe { (*dkey).iov_buf as usize });
            *self.last_fetch.lock().unwrap() = Some(FetchSeen {
                sgls_null: sgls.is_null(),
                ev: ev as usize,
                dkey: dkey.unwrap_or(0),
            });
        }
        if let Some(rc) = self.enter_tx("daos_obj_fetch", th) {
            return rc;
        }
        if !ioms.is_null() {
            return -daos::DER_INVAL;
        }
        #[cfg(feature = "eq")]
        if !ev.is_null() {
            let args = [oh.cookie, dkey as u64, iods as u64, sgls as u64];
            return self.launch_obj(ev, "daos_obj_fetch", th, flags, nr, args);
        }
        #[cfg(not(feature = "eq"))]
        let _ = ev;
        // SAFETY: descriptors from the caller.
        unsafe {
            self.daos
                .lock()
                .obj_fetch(oh, th, flags, dkey, nr, iods, sgls)
        }
    }

    unsafe fn daos_obj_update(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        flags: u64,
        dkey: *mut d_iov_t,
        nr: u32,
        iods: *mut daos_iod_t,
        sgls: *mut d_sg_list_t,
        ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_obj_update", th) {
            return rc;
        }
        #[cfg(feature = "eq")]
        if !ev.is_null() {
            if sgls.is_null() {
                return -daos::DER_INVAL;
            }
            let args = [oh.cookie, dkey as u64, iods as u64, sgls as u64];
            return self.launch_obj(ev, "daos_obj_update", th, flags, nr, args);
        }
        #[cfg(not(feature = "eq"))]
        let _ = ev;
        // SAFETY: descriptors from the caller.
        unsafe {
            self.daos
                .lock()
                .obj_update(oh, th, flags, dkey, nr, iods, sgls)
        }
    }

    unsafe fn daos_obj_list_dkey(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        nr: *mut u32,
        kds: *mut daos_key_desc_t,
        sgl: *mut d_sg_list_t,
        anchor: *mut daos_anchor_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_obj_list_dkey", th) {
            return rc;
        }
        // SAFETY: descriptors from the caller.
        unsafe {
            self.daos
                .lock()
                .obj_list(&self.listings, oh, th, None, nr, kds, sgl, anchor)
        }
    }

    unsafe fn daos_obj_list_akey(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        dkey: *mut d_iov_t,
        nr: *mut u32,
        kds: *mut daos_key_desc_t,
        sgl: *mut d_sg_list_t,
        anchor: *mut daos_anchor_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_obj_list_akey", th) {
            return rc;
        }
        // SAFETY: descriptors from the caller.
        unsafe {
            self.daos
                .lock()
                .obj_list(&self.listings, oh, th, Some(dkey), nr, kds, sgl, anchor)
        }
    }

    unsafe fn daos_obj_query_key(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        flags: u64,
        dkey: *mut d_iov_t,
        akey: *mut d_iov_t,
        recx: *mut daos_recx_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_obj_query_key", th) {
            return rc;
        }
        // SAFETY: descriptors from the caller.
        unsafe {
            self.daos
                .lock()
                .obj_query_key(oh, th, flags, dkey, akey, recx)
        }
    }

    unsafe fn daos_kv_open(
        &self,
        coh: daos_handle_t,
        oid: daos_obj_id_t,
        mode: u32,
        oh: *mut daos_handle_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter("daos_kv_open") {
            return rc;
        }
        if !matches!(oid.hi >> 56, 8..=10) {
            return -daos::DER_INVAL;
        }
        self.daos
            .lock()
            .obj_open(coh, oid, mode, oh, ObjKind::Kv, None)
    }

    unsafe fn daos_kv_close(&self, oh: daos_handle_t, _ev: *mut c_void) -> c_int {
        self.logged("daos_kv_close", oh.cookie, || {
            if let Some(rc) = self.enter("daos_kv_close") {
                return rc;
            }
            self.daos.lock().obj_close(oh, ObjKind::Kv)
        })
    }

    unsafe fn daos_kv_destroy(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_kv_destroy", th) {
            return rc;
        }
        self.daos.lock().obj_destroy(oh, th)
    }

    unsafe fn daos_kv_put(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        flags: u64,
        key: *const c_char,
        size: u64,
        buf: *const c_void,
        ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_kv_put", th) {
            return rc;
        }
        #[cfg(feature = "eq")]
        if !ev.is_null() {
            let args = [oh.cookie, key as u64, size, buf as u64];
            return self.launch_kv(ev, "daos_kv_put", th, flags, args);
        }
        #[cfg(not(feature = "eq"))]
        let _ = ev;
        // SAFETY: pointers from the caller.
        unsafe {
            self.daos
                .lock()
                .kv_put(oh, th, flags, key, size, buf.cast())
        }
    }

    unsafe fn daos_kv_get(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        flags: u64,
        key: *const c_char,
        size: *mut u64,
        buf: *mut c_void,
        ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_kv_get", th) {
            return rc;
        }
        #[cfg(feature = "eq")]
        if !ev.is_null() {
            if size.is_null() {
                return -daos::DER_INVAL;
            }
            let args = [oh.cookie, key as u64, size as u64, buf as u64];
            return self.launch_kv(ev, "daos_kv_get", th, flags, args);
        }
        #[cfg(not(feature = "eq"))]
        let _ = ev;
        // SAFETY: pointers from the caller.
        unsafe {
            self.daos
                .lock()
                .kv_get(oh, th, flags, key, size, buf.cast())
        }
    }

    unsafe fn daos_kv_remove(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        flags: u64,
        key: *const c_char,
        ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_kv_remove", th) {
            return rc;
        }
        #[cfg(feature = "eq")]
        if !ev.is_null() {
            let args = [oh.cookie, key as u64, 0, 0];
            return self.launch_kv(ev, "daos_kv_remove", th, flags, args);
        }
        #[cfg(not(feature = "eq"))]
        let _ = (ev, flags);
        // SAFETY: pointers from the caller.
        unsafe { self.daos.lock().kv_remove(oh, th, key) }
    }

    unsafe fn daos_kv_list(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        nr: *mut u32,
        kds: *mut daos_key_desc_t,
        sgl: *mut d_sg_list_t,
        anchor: *mut daos_anchor_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_kv_list", th) {
            return rc;
        }
        // SAFETY: descriptors from the caller.
        unsafe {
            self.daos
                .lock()
                .obj_list(&self.listings, oh, th, None, nr, kds, sgl, anchor)
        }
    }

    unsafe fn daos_array_create(
        &self,
        coh: daos_handle_t,
        oid: daos_obj_id_t,
        th: daos_handle_t,
        cell_size: u64,
        chunk_size: u64,
        oh: *mut daos_handle_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_array_create", th) {
            return rc;
        }
        self.daos
            .lock()
            .array_create(coh, oid, th, cell_size, chunk_size, oh)
    }

    unsafe fn daos_array_open(
        &self,
        coh: daos_handle_t,
        oid: daos_obj_id_t,
        _th: daos_handle_t,
        mode: u32,
        cell_size: *mut u64,
        chunk_size: *mut u64,
        oh: *mut daos_handle_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter("daos_array_open") {
            return rc;
        }
        if oid.hi >> 56 != 11 {
            return -daos::DER_INVAL;
        }
        let mut d = self.daos.lock();
        let rc = d.obj_open(coh, oid, mode, oh, ObjKind::Array, None);
        if rc == 0 {
            // SAFETY: out-pointers from the caller; the handle was just made.
            unsafe {
                let h = &d.objs.handles[&(*oh).cookie];
                *cell_size = h.cell;
                *chunk_size = h.chunk;
            }
        }
        rc
    }

    unsafe fn daos_array_open_with_attr(
        &self,
        coh: daos_handle_t,
        oid: daos_obj_id_t,
        _th: daos_handle_t,
        mode: u32,
        cell_size: u64,
        chunk_size: u64,
        oh: *mut daos_handle_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter("daos_array_open_with_attr") {
            return rc;
        }
        if !matches!(oid.hi >> 56, 12 | 13) || cell_size == 0 {
            return -daos::DER_INVAL;
        }
        self.daos.lock().obj_open(
            coh,
            oid,
            mode,
            oh,
            ObjKind::Array,
            Some((cell_size, chunk_size)),
        )
    }

    unsafe fn daos_array_close(&self, oh: daos_handle_t, _ev: *mut c_void) -> c_int {
        self.logged("daos_array_close", oh.cookie, || {
            if let Some(rc) = self.enter("daos_array_close") {
                return rc;
            }
            self.daos.lock().obj_close(oh, ObjKind::Array)
        })
    }

    unsafe fn daos_array_read(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        iod: *mut daos_array_iod_t,
        sgl: *mut d_sg_list_t,
        ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_array_read", th) {
            return rc;
        }
        #[cfg(all(test, feature = "mock"))]
        self.note_ranges(iod);
        #[cfg(feature = "eq")]
        if !ev.is_null() {
            return self.launch_array(ev, "daos_array_read", oh, th, iod, sgl);
        }
        #[cfg(not(feature = "eq"))]
        let _ = ev;
        // SAFETY: descriptors from the caller.
        unsafe {
            self.daos
                .lock()
                .array_io(oh, th, iod, sgl, false, Partial::Shared)
        }
    }

    unsafe fn daos_array_write(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        iod: *mut daos_array_iod_t,
        sgl: *mut d_sg_list_t,
        ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_array_write", th) {
            return rc;
        }
        #[cfg(all(test, feature = "mock"))]
        self.note_ranges(iod);
        #[cfg(feature = "eq")]
        if !ev.is_null() {
            return self.launch_array(ev, "daos_array_write", oh, th, iod, sgl);
        }
        #[cfg(not(feature = "eq"))]
        let _ = ev;
        // SAFETY: descriptors from the caller.
        unsafe {
            self.daos
                .lock()
                .array_io(oh, th, iod, sgl, true, Partial::Shared)
        }
    }

    unsafe fn daos_array_get_size(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        size: *mut u64,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_array_get_size", th) {
            return rc;
        }
        match self.daos.lock().array_size(oh, th, None) {
            Ok((n, _)) => {
                // SAFETY: out-pointer from the caller.
                unsafe { *size = n };
                0
            }
            Err(rc) => rc,
        }
    }

    unsafe fn daos_array_set_size(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        size: u64,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_array_set_size", th) {
            return rc;
        }
        match self.daos.lock().array_size(oh, th, Some(size)) {
            Ok(_) => 0,
            Err(rc) => rc,
        }
    }

    unsafe fn daos_array_stat(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        stbuf: *mut daos_array_stbuf_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_array_stat", th) {
            return rc;
        }
        match self.daos.lock().array_size(oh, th, None) {
            Ok((n, e)) => {
                // SAFETY: out-pointer from the caller.
                unsafe {
                    (*stbuf).st_size = n;
                    (*stbuf).st_max_epoch = e;
                }
                0
            }
            Err(rc) => rc,
        }
    }

    unsafe fn daos_array_punch(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        iod: *mut daos_array_iod_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_array_punch", th) {
            return rc;
        }
        #[cfg(all(test, feature = "mock"))]
        self.note_ranges(iod);
        // SAFETY: descriptors from the caller.
        unsafe { self.daos.lock().array_punch(oh, th, iod) }
    }

    unsafe fn daos_array_destroy(
        &self,
        oh: daos_handle_t,
        th: daos_handle_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter_tx("daos_array_destroy", th) {
            return rc;
        }
        self.daos.lock().obj_destroy(oh, th)
    }

    unsafe fn daos_tx_open(
        &self,
        coh: daos_handle_t,
        th: *mut daos_handle_t,
        flags: u64,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter("daos_tx_open") {
            return rc;
        }
        self.daos.lock().tx_open(coh, flags, None, th)
    }

    unsafe fn daos_tx_open_snap(
        &self,
        coh: daos_handle_t,
        epoch: u64,
        th: *mut daos_handle_t,
        _ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter("daos_tx_open_snap") {
            return rc;
        }
        self.daos.lock().tx_open(coh, 0, Some(epoch), th)
    }

    unsafe fn daos_tx_commit(&self, th: daos_handle_t, _ev: *mut c_void) -> c_int {
        if let Some(rc) = self.enter("daos_tx_commit") {
            self.daos.lock().tx_commit_failed(th, rc);
            return rc;
        }
        self.daos.lock().tx_end(th, "commit")
    }

    unsafe fn daos_tx_abort(&self, th: daos_handle_t, _ev: *mut c_void) -> c_int {
        if let Some(rc) = self.enter("daos_tx_abort") {
            return rc;
        }
        self.daos.lock().tx_end(th, "abort")
    }

    unsafe fn daos_tx_close(&self, th: daos_handle_t, _ev: *mut c_void) -> c_int {
        if let Some(rc) = self.enter("daos_tx_close") {
            return rc;
        }
        self.daos.lock().tx_end(th, "close")
    }

    unsafe fn daos_tx_restart(&self, th: daos_handle_t, _ev: *mut c_void) -> c_int {
        if let Some(rc) = self.enter("daos_tx_restart") {
            return rc;
        }
        self.daos.lock().tx_end(th, "restart")
    }

    unsafe fn daos_tx_hdl2epoch(&self, th: daos_handle_t, epoch: *mut u64) -> c_int {
        if let Some(rc) = self.enter("daos_tx_hdl2epoch") {
            return rc;
        }
        self.daos.lock().tx_epoch(th, epoch)
    }

    unsafe fn dfs_mount(
        &self,
        poh: daos_handle_t,
        coh: daos_handle_t,
        flags: c_int,
        dfs: *mut *mut dfs_t,
    ) -> c_int {
        self.logged("dfs_mount", coh.cookie, || {
            #[cfg(all(test, feature = "mock"))]
            self.mount_flags.lock().unwrap().push(flags);
            if let Some(rc) = self.enter("dfs_mount") {
                return rc;
            }
            if !self.dfs_ready.load(Ordering::SeqCst) {
                return libc::EACCES;
            }
            if dfs.is_null() {
                return libc::EINVAL;
            }
            match self.daos.cont_use(Some(poh), coh, 0) {
                Ok((true, ro)) => {
                    if ro && flags & libc::O_ACCMODE == libc::O_RDWR {
                        return libc::EPERM;
                    }
                }
                Ok((false, _)) | Err(_) => return libc::EINVAL,
            }
            // A container created balanced is mounted balanced or not at
            // all.
            let created = match self.daos.lock().container_of(coh) {
                Ok(c) => c.attr.mode,
                Err(_) => return libc::EINVAL,
            };
            let balanced = sys::DFS_BALANCED;
            if created & balanced as u32 != 0 && flags & balanced == 0 {
                return libc::EPERM;
            }
            let _ = self.daos.cont_use(Some(poh), coh, 1);
            let read_only = flags & libc::O_ACCMODE == libc::O_RDONLY;
            // As libdfs: a container created balanced always uses DTX; on
            // one created relaxed the flag decides, and the variable
            // replaces that answer.
            let use_dtx = created & balanced as u32 != 0
                || crate::dfs::apply_bool_variable(
                    flags & balanced != 0,
                    self.variable("DFS_USE_DTX").as_deref(),
                );
            let root = {
                let st = self.state.lock().unwrap();
                st.nodes
                    .get(&ROOT)
                    .map_or((0, 0), |n| (n.def_class, n.def_chunk))
            };
            self.mounts.fetch_add(1, Ordering::SeqCst);
            // SAFETY: out-pointer from the caller.
            unsafe {
                *dfs = Box::into_raw(Box::new(MemMount {
                    read_only,
                    coh: coh.cookie,
                    use_dtx,
                    root: Mutex::new(root),
                })) as *mut dfs_t
            };
            0
        })
    }

    #[cfg(feature = "eq")]
    unsafe fn daos_eq_create(&self, eqh: *mut sys::daos_handle_t) -> c_int {
        self.logged("daos_eq_create", 0, || {
            if let Some(rc) = self.enter("daos_eq_create") {
                return rc;
            }
            if !self.daos_ready.load(Ordering::SeqCst) {
                return -events::DER_UNINIT;
            }
            let cookie = self.events.create();
            // SAFETY: the caller passes a writable handle.
            unsafe { *eqh = sys::daos_handle_t { cookie } };
            0
        })
    }

    #[cfg(feature = "eq")]
    unsafe fn daos_eq_destroy(&self, eqh: sys::daos_handle_t, flags: c_int) -> c_int {
        self.logged("daos_eq_destroy", eqh.cookie, || {
            if let Some(rc) = self.enter("daos_eq_destroy") {
                return rc;
            }
            self.events.destroy(eqh.cookie, flags)
        })
    }

    #[cfg(feature = "eq")]
    unsafe fn daos_eq_poll(
        &self,
        eqh: sys::daos_handle_t,
        wait_running: c_int,
        timeout: i64,
        nevents: std::os::raw::c_uint,
        events: *mut *mut sys::daos_event_t,
    ) -> c_int {
        self.logged("daos_eq_poll", eqh.cookie, || {
            if let Some(rc) = self.enter("daos_eq_poll") {
                return rc;
            }
            // SAFETY: the events of the queue are alive until the library
            // finalised them, and so are their buffers.
            self.events.poll(
                eqh.cookie,
                wait_running,
                timeout,
                nevents,
                events,
                &|p| unsafe { self.run_io(p) },
            )
        })
    }

    #[cfg(feature = "eq")]
    unsafe fn daos_eq_query(
        &self,
        eqh: sys::daos_handle_t,
        query: sys::daos_eq_query_t,
        nevents: std::os::raw::c_uint,
        events: *mut *mut sys::daos_event_t,
    ) -> c_int {
        self.logged("daos_eq_query", eqh.cookie, || {
            if let Some(rc) = self.enter("daos_eq_query") {
                return rc;
            }
            self.events.query(eqh.cookie, query, nevents, events)
        })
    }

    #[cfg(feature = "eq")]
    unsafe fn daos_event_init(
        &self,
        ev: *mut sys::daos_event_t,
        eqh: sys::daos_handle_t,
        parent: *mut sys::daos_event_t,
    ) -> c_int {
        self.logged("daos_event_init", ev as u64, || {
            if let Some(rc) = self.enter("daos_event_init") {
                return rc;
            }
            if ev.is_null() || !parent.is_null() {
                return -daos::DER_INVAL;
            }
            self.events.init(ev, eqh.cookie)
        })
    }

    #[cfg(feature = "eq")]
    unsafe fn daos_event_fini(&self, ev: *mut sys::daos_event_t) -> c_int {
        self.logged("daos_event_fini", ev as u64, || {
            if let Some(rc) = self.enter("daos_event_fini") {
                return rc;
            }
            self.events.fini(ev)
        })
    }

    #[cfg(feature = "eq")]
    unsafe fn daos_event_test(
        &self,
        ev: *mut sys::daos_event_t,
        timeout: i64,
        flag: *mut bool,
    ) -> c_int {
        let _ = timeout;
        self.logged("daos_event_test", ev as u64, || {
            if let Some(rc) = self.enter("daos_event_test") {
                return rc;
            }
            self.events.test(ev, flag)
        })
    }

    unsafe fn dfs_umount(&self, dfs: *mut dfs_t) -> c_int {
        self.logged("dfs_umount", dfs as u64, || {
            if let Some(rc) = self.enter("dfs_umount") {
                return rc;
            }
            if dfs.is_null() {
                return libc::EINVAL;
            }
            // SAFETY: created by dfs_mount above, unmounted once.
            let m = unsafe { Box::from_raw(dfs as *mut MemMount) };
            let _ = self
                .daos
                .cont_use(None, daos_handle_t { cookie: m.coh }, -1);
            self.mounts.fetch_sub(1, Ordering::SeqCst);
            0
        })
    }

    unsafe fn dfs_lookup(
        &self,
        dfs: *mut dfs_t,
        path: *const c_char,
        flags: c_int,
        obj: *mut *mut dfs_obj_t,
        mode: *mut mode_t,
        stbuf: *mut stat_t,
    ) -> c_int {
        if let Some(rc) = self.enter("dfs_lookup") {
            return rc;
        }
        let ro = tri!(unsafe { self.mount_ro(dfs) });
        if ro && flags & libc::O_ACCMODE != libc::O_RDONLY {
            return libc::EPERM;
        }
        if path.is_null() || obj.is_null() {
            return libc::EINVAL;
        }
        // SAFETY: NUL-terminated path from the caller.
        let p = unsafe { CStr::from_ptr(path) }.to_bytes().to_vec();
        if p.first() != Some(&b'/') || p.len() >= sys::DFS_MAX_PATH {
            return libc::EINVAL;
        }
        let st = self.state.lock().unwrap();
        // Component by component, as libdfs; links are followed.
        let root = unsafe { Self::found_of(std::ptr::null_mut()) };
        let found = tri!(st.walk(root, &p, flags & libc::O_NOFOLLOW == 0, 0));
        let e = match st.nodes.get(&found.oid) {
            Some(e) => e,
            None => return libc::ENOENT,
        };
        if !mode.is_null() {
            // SAFETY: out-pointer from the caller.
            unsafe { *mode = e.mode };
        }
        if !stbuf.is_null() {
            // SAFETY: out-pointer from the caller.
            Self::fill_stat(e, unsafe { &mut *stbuf });
        }
        let defaults = unsafe { Self::defaults_of(&st, dfs, found.oid) };
        let o = self.new_obj(found, e.mode, flags, defaults);
        // SAFETY: out-pointer from the caller.
        unsafe { *obj = o };
        0
    }

    unsafe fn dfs_open(
        &self,
        dfs: *mut dfs_t,
        parent: *mut dfs_obj_t,
        name: *const c_char,
        mode: mode_t,
        flags: c_int,
        cid: u32,
        chunk_size: u64,
        value: *const c_char,
        obj: *mut *mut dfs_obj_t,
    ) -> c_int {
        if let Some(rc) = self.enter("dfs_open") {
            return rc;
        }
        let ro = tri!(unsafe { self.mount_ro(dfs) });
        let created = tri!(unsafe { self.container_attr(dfs) });
        if flags & libc::O_APPEND != 0 {
            return libc::ENOTSUP;
        }
        if ro && flags & libc::O_CREAT != 0 {
            return libc::EPERM;
        }
        if obj.is_null() {
            return libc::EINVAL;
        }
        let kind = mode & sys::S_IFMT;
        if kind != sys::S_IFREG && kind != sys::S_IFLNK {
            return libc::EINVAL; // directories are made with dfs_mkdir
        }
        // As libdfs: the object id for the class is prepared before the
        // entry is looked up, so a class that cannot be placed fails the
        // call whether the file exists or not.
        // The class of a file is that of the call, else of the parent
        // directory, else of the container.
        let inherited = unsafe { Self::parent_defaults(dfs, parent) };
        let class = match (cid, inherited.0) {
            _ if kind == sys::S_IFLNK => cid,
            (0, 0) => created.file_class(),
            (0, c) | (c, _) => c,
        };
        if flags & libc::O_CREAT != 0 && class != 0 && !class_fits(class) {
            return libc::EINVAL;
        }
        let mut st = self.state.lock().unwrap();
        let dir = tri!(unsafe { Self::dir_of(parent) });
        let name = tri!(unsafe { Self::name_of(name) });
        // The creating request is conditional; the lookup is not.
        let existing = if flags & libc::O_CREAT != 0 {
            st.child_seen(dir, name)
        } else {
            st.child(dir, name)
        };
        let oid = if kind == sys::S_IFLNK {
            // libdfs makes a link here and never opens one.
            if flags & libc::O_CREAT == 0 {
                return libc::ENOTSUP;
            }
            if value.is_null() {
                return libc::EINVAL;
            }
            // SAFETY: NUL-terminated value from the caller.
            let value = unsafe { CStr::from_ptr(value) }.to_bytes();
            if value.len() >= sys::DFS_MAX_PATH {
                return libc::EINVAL;
            }
            if existing.is_some() {
                return libc::EEXIST;
            }
            st.add(dir, name, mode, value, 0, 0)
        } else {
            match existing {
                Some(oid) => {
                    if flags & libc::O_CREAT != 0 && flags & libc::O_EXCL != 0 {
                        return libc::EEXIST;
                    }
                    let e = st.nodes.get_mut(&oid).expect("an entry names an object");
                    if e.mode & sys::S_IFMT != sys::S_IFREG {
                        return libc::EINVAL;
                    }
                    if flags & libc::O_TRUNC != 0 {
                        if ro {
                            return libc::EPERM;
                        }
                        let old = e.data.len();
                        e.data.clear();
                        if old > 0 {
                            e.written = Some(now_secs());
                        }
                        st.resized(old, 0);
                    }
                    oid
                }
                None => {
                    if flags & libc::O_CREAT == 0 {
                        return libc::ENOENT;
                    }
                    let chunk = match (chunk_size, inherited.1) {
                        (0, 0) => created.chunk(),
                        (0, c) | (c, _) => c,
                    };
                    st.add(dir, name, mode, b"", class, chunk)
                }
            }
        };
        let found = Found {
            oid,
            parent: dir,
            name: name.to_vec(),
        };
        let o = self.new_obj(found, mode, flags, (0, 0));
        // SAFETY: out-pointer from the caller.
        unsafe { *obj = o };
        0
    }

    unsafe fn dfs_release(&self, obj: *mut dfs_obj_t) -> c_int {
        self.logged("dfs_release", obj as u64, || {
            // SAFETY: the caller's promise, passed on.
            unsafe { self.release_obj(obj) }
        })
    }

    unsafe fn dfs_read(
        &self,
        dfs: *mut dfs_t,
        obj: *mut dfs_obj_t,
        sgl: *mut d_sg_list_t,
        off: u64,
        read_size: *mut u64,
        ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter("dfs_read") {
            return rc;
        }
        tri!(unsafe { self.mount_ro(dfs) });
        if sgl.is_null() || read_size.is_null() {
            return libc::EINVAL;
        }
        let mut st = self.state.lock().unwrap();
        let (o, _) = tri!(unsafe { Self::obj_node(&mut st, obj) });
        if o.mode & sys::S_IFMT != sys::S_IFREG {
            return libc::EINVAL;
        }
        if o.flags & libc::O_ACCMODE == libc::O_WRONLY {
            return libc::EPERM;
        }
        // SAFETY: sgl from the caller describes sg_nr iovs.
        let list = unsafe { &*sgl };
        for i in 0..list.sg_nr as usize {
            // SAFETY: i < sg_nr.
            let iov = unsafe { &*list.sg_iovs.add(i) };
            if iov.iov_len > iov.iov_buf_len {
                return libc::EINVAL;
            }
        }
        // A pending partial failure is taken here and applied by the I/O.
        let partial = self.partial.lock().unwrap().remove("dfs_read");
        #[cfg(feature = "eq")]
        if !ev.is_null() {
            drop(st);
            let args = [obj as u64, sgl as u64, off, read_size as u64];
            let p = events::Pending::new("dfs_read", args, partial);
            // SAFETY: the I/O runs while the library keeps the buffers and
            // the object of the operation.
            return self
                .events
                .launch(ev.cast(), "dfs_read", p, &|p| unsafe { self.run_io(p) });
        }
        #[cfg(not(feature = "eq"))]
        let _ = ev;
        // SAFETY: the arguments of this call, checked above.
        unsafe { self.read_io(&mut st, obj, sgl, off, read_size, partial) }
    }

    unsafe fn dfs_write(
        &self,
        dfs: *mut dfs_t,
        obj: *mut dfs_obj_t,
        sgl: *mut d_sg_list_t,
        off: u64,
        ev: *mut c_void,
    ) -> c_int {
        if let Some(rc) = self.enter("dfs_write") {
            return rc;
        }
        if tri!(unsafe { self.mount_ro(dfs) }) {
            return libc::EPERM;
        }
        if sgl.is_null() {
            return libc::EINVAL;
        }
        let mut st = self.state.lock().unwrap();
        let (o, _) = tri!(unsafe { Self::obj_node(&mut st, obj) });
        if o.mode & sys::S_IFMT != sys::S_IFREG {
            return libc::EINVAL;
        }
        if o.flags & libc::O_ACCMODE == libc::O_RDONLY {
            return libc::EPERM;
        }
        // SAFETY: sgl from the caller describes sg_nr iovs.
        let list = unsafe { &*sgl };
        let start = match usize::try_from(off) {
            Ok(p) if p <= MAX_FILE_SIZE => p,
            _ => return libc::EFBIG,
        };
        // The whole request is checked before a byte is stored.
        let mut end = start;
        for i in 0..list.sg_nr as usize {
            // SAFETY: i < sg_nr.
            let iov = unsafe { &*list.sg_iovs.add(i) };
            if iov.iov_len > iov.iov_buf_len {
                return libc::EINVAL;
            }
            end = match end.checked_add(iov.iov_len) {
                Some(end) if end <= MAX_FILE_SIZE => end,
                _ => return libc::EFBIG,
            };
        }
        // A pending partial failure is taken here and applied by the I/O.
        let partial = self.partial.lock().unwrap().remove("dfs_write");
        #[cfg(feature = "eq")]
        if !ev.is_null() {
            drop(st);
            let p = events::Pending::new("dfs_write", [obj as u64, sgl as u64, off, 0], partial);
            // SAFETY: as in `dfs_read`.
            let rc = self
                .events
                .launch(ev.cast(), "dfs_write", p, &|p| unsafe { self.run_io(p) });
            #[cfg(all(test, feature = "mock"))]
            self.pause_at("dfs_write after launch");
            return rc;
        }
        #[cfg(not(feature = "eq"))]
        let _ = ev;
        // SAFETY: the arguments of this call, checked above.
        unsafe { self.write_io(&mut st, obj, sgl, start, end, partial) }
    }

    unsafe fn dfs_get_size(&self, dfs: *mut dfs_t, obj: *mut dfs_obj_t, size: *mut u64) -> c_int {
        if let Some(rc) = self.enter("dfs_get_size") {
            return rc;
        }
        tri!(unsafe { self.mount_ro(dfs) });
        if size.is_null() {
            return libc::EINVAL;
        }
        let mut st = self.state.lock().unwrap();
        let (_, e) = tri!(unsafe { Self::obj_node(&mut st, obj) });
        // SAFETY: out-pointer from the caller.
        unsafe { *size = e.data.len() as u64 };
        0
    }

    unsafe fn dfs_iterate(
        &self,
        dfs: *mut dfs_t,
        obj: *mut dfs_obj_t,
        anchor: *mut daos_anchor_t,
        nr: *mut u32,
        size: usize,
        op: dfs_filler_cb_t,
        arg: *mut c_void,
    ) -> c_int {
        #[cfg(all(test, feature = "mock"))]
        self.note("dfs_iterate", obj as u64, None);
        if let Some(rc) = self.enter("dfs_iterate") {
            return rc;
        }
        tri!(unsafe { self.mount_ro(dfs) });
        if nr.is_null() || anchor.is_null() {
            return libc::EINVAL;
        }
        if self.iterate_stall.load(Ordering::SeqCst) {
            // SAFETY: in/out pointer from the caller.
            unsafe { *nr = 0 };
            return 0;
        }
        let (names, attaches): (Vec<Vec<u8>>, bool) = {
            let st = self.state.lock().unwrap();
            if obj.is_null() {
                return libc::EINVAL;
            }
            // SAFETY: a pointer this backend created.
            let o = unsafe { &*(obj as *const MemObj) };
            if o.mode & sys::S_IFMT != sys::S_IFDIR {
                return libc::ENOTDIR;
            }
            // A removed directory lists only what was created through stale
            // handles of it, like the removed object in libdfs.
            match st.nodes.get(&o.oid) {
                Some(dir) => (
                    dir.children.keys().cloned().collect(),
                    dir.is_erasure_coded(),
                ),
                None => return libc::ENOENT,
            }
        };
        // SAFETY: in/out pointers from the caller.
        let (anchor, nr) = unsafe { (&mut *anchor, &mut *nr) };
        if size == 0 || *nr == 0 {
            return 0;
        }
        let copies = 1 + usize::from(self.iterate_twice.load(Ordering::SeqCst));
        if (*nr as usize) < copies {
            return libc::EINVAL;
        }
        let null_name = self.iterate_null_name.load(Ordering::SeqCst);
        let mut left = size;
        let mut got = 0u32;
        // Like DFS: list calls until the count or the bytes are used up, each
        // with what is left of both.
        while anchor.da_type != sys::DAOS_ANCHOR_TYPE_EOF && got < *nr && left > 0 {
            if let Some(rc) = self.listings.begin(anchor, attaches) {
                return rc;
            }
            // The anchor moves past the whole page before the callbacks.
            let max = (*nr - got) as usize / copies;
            if max == 0 {
                break;
            }
            // With memory attached a key must leave a byte: see `page`.
            let room = match anchor.da_sub_anchors {
                0 => left / copies,
                _ => left.div_ceil(copies),
            };
            let page = match self.listings.page(anchor, names.iter(), max, room) {
                Ok(page) => page,
                Err(_) => return libc::E2BIG,
            };
            for n in page {
                if let Some(op) = op {
                    let mut buf = n.to_vec();
                    buf.push(0);
                    let p = if null_name && got == 0 {
                        std::ptr::null()
                    } else {
                        buf.as_ptr() as *const c_char
                    };
                    for _ in 0..copies {
                        // SAFETY: callback supplied by the crate; p is NULL (fault
                        // injection) or a NUL-terminated buffer alive for the call.
                        let rc = unsafe { op(dfs, obj, p, arg) };
                        if rc != 0 {
                            return rc; // like DFS: *nr is not updated
                        }
                    }
                }
                left -= n.len() * copies;
                got += copies as u32;
            }
        }
        *nr = got;
        0
    }

    unsafe fn dfs_mkdir(
        &self,
        dfs: *mut dfs_t,
        parent: *mut dfs_obj_t,
        name: *const c_char,
        mode: mode_t,
        cid: u32,
    ) -> c_int {
        if let Some(rc) = self.enter("dfs_mkdir") {
            return rc;
        }
        if tri!(unsafe { self.mount_ro(dfs) }) {
            return libc::EPERM;
        }
        let created = tri!(unsafe { self.container_attr(dfs) });
        let mut st = self.state.lock().unwrap();
        let dir = tri!(unsafe { Self::dir_of(parent) });
        let name = tri!(unsafe { Self::name_of(name) });
        // The order of libdfs: the call, the parent directory, the
        // container. An erasure-code default of the parent is not used for
        // a directory (DAOS 2.6.5 and 2.8).
        let inherited = unsafe { Self::parent_defaults(dfs, parent) };
        let class = match (cid, inherited.0) {
            (0, 0) => created.dir_class(),
            (0, c) if is_ec(c) => created.dir_class(),
            (0, c) | (c, _) => c,
        };
        // The object id is prepared before the entry is looked up, as in
        // `dfs_open`.
        if !class_fits(class) {
            return libc::EINVAL;
        }
        if st.child_seen(dir, name).is_some() {
            return libc::EEXIST;
        }
        let oid = st.add(dir, name, sys::S_IFDIR | mode, b"", class, 0);
        // The new directory starts with the defaults of its parent.
        if let Some(n) = st.nodes.get_mut(&oid) {
            (n.def_class, n.def_chunk) = inherited;
        }
        0
    }

    unsafe fn dfs_remove(
        &self,
        dfs: *mut dfs_t,
        parent: *mut dfs_obj_t,
        name: *const c_char,
        force: bool,
        _oid: *mut daos_obj_id_t,
    ) -> c_int {
        if let Some(rc) = self.enter("dfs_remove") {
            return rc;
        }
        if tri!(unsafe { self.mount_ro(dfs) }) {
            return libc::EPERM;
        }
        let mut st = self.state.lock().unwrap();
        let dir = tri!(unsafe { Self::dir_of(parent) });
        let name = tri!(unsafe { Self::name_of(name) });
        let oid = match st.child(dir, name) {
            Some(oid) => oid,
            None => return libc::ENOENT,
        };
        let e = st.nodes.get(&oid).expect("an entry names an object");
        if e.mode & sys::S_IFMT == sys::S_IFDIR && !e.children.is_empty() && !force {
            return libc::ENOTEMPTY;
        }
        // SAFETY: a pointer this backend created.
        let use_dtx = unsafe { &*(dfs as *const MemMount) }.use_dtx;
        let mut emptied = Vec::new();
        // Before DAOS 2.6.5 the recursion passes over entries: their objects
        // keep their content and lose their names with the directory.
        if self.model_line() != sys::Line::V28 {
            st.forget_every_second(oid);
        }
        let rc = if use_dtx {
            st.drop_name(dir, name);
            st.punch(oid, &mut emptied);
            0
        } else {
            match st.remove_conditional(dir, name, &mut emptied) {
                Ok(()) => 0,
                Err(rc) => rc,
            }
        };
        self.reclaim(&mut st, emptied);
        rc
    }

    unsafe fn dfs_stat(
        &self,
        dfs: *mut dfs_t,
        parent: *mut dfs_obj_t,
        name: *const c_char,
        stbuf: *mut stat_t,
    ) -> c_int {
        if let Some(rc) = self.enter("dfs_stat") {
            return rc;
        }
        tri!(unsafe { self.mount_ro(dfs) });
        if stbuf.is_null() {
            return libc::EINVAL;
        }
        let st = self.state.lock().unwrap();
        let oid = if parent.is_null() && name.is_null() {
            Some(ROOT)
        } else {
            let dir = tri!(unsafe { Self::dir_of(parent) });
            let name = tri!(unsafe { Self::name_of(name) });
            st.child(dir, name)
        };
        match oid.and_then(|oid| st.nodes.get(&oid)) {
            // As measured. A handle that was opened for writing still gives
            // the size (`dfs_ostat`).
            Some(e) if e.lost => return libc::EINVAL,
            // SAFETY: out-pointer from the caller.
            Some(e) => Self::fill_stat(e, unsafe { &mut *stbuf }),
            None => return libc::ENOENT,
        }
        0
    }

    unsafe fn dfs_ostat(&self, dfs: *mut dfs_t, obj: *mut dfs_obj_t, stbuf: *mut stat_t) -> c_int {
        if let Some(rc) = self.enter("dfs_ostat") {
            return rc;
        }
        tri!(unsafe { self.mount_ro(dfs) });
        if stbuf.is_null() || obj.is_null() {
            return libc::EINVAL;
        }
        let st = self.state.lock().unwrap();
        // SAFETY: a pointer this backend created.
        let o = unsafe { &*(obj as *const MemObj) };
        // As libdfs: the entry is read again by the directory and the name
        // of the handle, and must still name the object of the handle.
        let named = if o.oid == ROOT {
            Some(ROOT)
        } else {
            st.child(o.parent, &o.name)
        };
        match named
            .filter(|oid| *oid == o.oid)
            .and_then(|oid| st.nodes.get(&oid))
        {
            Some(e) if e.lost && o.flags & libc::O_ACCMODE == libc::O_RDONLY => {
                return libc::EINVAL
            }
            // SAFETY: out-pointer from the caller.
            Some(e) => Self::fill_stat(e, unsafe { &mut *stbuf }),
            None => return libc::ENOENT,
        }
        0
    }

    unsafe fn dfs_lookup_rel(
        &self,
        dfs: *mut dfs_t,
        parent: *mut dfs_obj_t,
        name: *const c_char,
        flags: c_int,
        obj: *mut *mut dfs_obj_t,
        mode: *mut mode_t,
        stbuf: *mut stat_t,
    ) -> Option<c_int> {
        if self.gone("dfs_lookup_rel") {
            return None;
        }
        let run = || {
            if let Some(rc) = self.enter("dfs_lookup_rel") {
                return rc;
            }
            let ro = tri!(unsafe { self.mount_ro(dfs) });
            if ro && flags & libc::O_ACCMODE != libc::O_RDONLY {
                return libc::EPERM;
            }
            if obj.is_null() {
                return libc::EINVAL;
            }
            if flags & libc::O_APPEND != 0 {
                return libc::ENOTSUP;
            }
            let st = self.state.lock().unwrap();
            let dir = tri!(unsafe { Self::dir_of(parent) });
            let name = tri!(unsafe { Self::name_of(name) });
            #[cfg(all(test, feature = "mock"))]
            self.rel_lookups
                .lock()
                .unwrap()
                .push((name.to_vec(), flags, stbuf.is_null()));
            if name == b"." {
                return libc::ENOTSUP;
            }
            let child = match st.child(dir, name) {
                Some(oid) => oid,
                None => return libc::ENOENT,
            };
            let mut found = Found {
                oid: child,
                parent: dir,
                name: name.to_vec(),
            };
            let mut e = st.nodes.get(&child).expect("an entry names an object");
            let is_link = e.mode & sys::S_IFMT == sys::S_IFLNK;
            if is_link && e.link.is_empty() {
                return libc::EIO;
            }
            if is_link && flags & libc::O_NOFOLLOW == 0 {
                let start = unsafe { Self::found_of(parent) };
                found = tri!(st.walk(start, &e.link, true, 0));
                e = match st.nodes.get(&found.oid) {
                    Some(e) => e,
                    None => return libc::ENOENT,
                };
            }
            if !mode.is_null() {
                // SAFETY: out-pointer from the caller.
                unsafe { *mode = e.mode };
            }
            if !stbuf.is_null() {
                // SAFETY: out-pointer from the caller.
                Self::fill_stat(e, unsafe { &mut *stbuf });
            }
            let defaults = unsafe { Self::defaults_of(&st, dfs, found.oid) };
            let o = self.new_obj(found, e.mode, flags, defaults);
            // SAFETY: out-pointer from the caller.
            unsafe { *obj = o };
            0
        };
        Some(run())
    }

    unsafe fn dfs_query(&self, dfs: *mut dfs_t, attr: *mut dfs_attr_t) -> Option<c_int> {
        if self.gone("dfs_query") {
            return None;
        }
        let run = || {
            if let Some(rc) = self.enter("dfs_query") {
                return rc;
            }
            tri!(unsafe { self.mount_ro(dfs) });
            if attr.is_null() {
                return libc::EINVAL;
            }
            let created = tri!(unsafe { self.container_attr(dfs) });
            let mut out = dfs_attr_t::zeroed();
            out.da_mode = created.mode;
            out.da_chunk_size = created.chunk();
            out.da_oclass_id = created.oclass;
            // As libdfs keeps them: one class for all sets both.
            out.da_dir_oclass_id = match created.dir_oclass {
                0 => created.oclass,
                c => c,
            };
            out.da_file_oclass_id = match created.file_oclass {
                0 => created.oclass,
                c => c,
            };
            if self.model_line() == sys::Line::V28 {
                // DAOS 2.8 asks for the class an object would get, without
                // the hints of the container; 2.6 returns the 0.
                if out.da_dir_oclass_id == 0 {
                    out.da_dir_oclass_id = DIR_CLASS;
                }
                if out.da_file_oclass_id == 0 {
                    out.da_file_oclass_id = FILE_CLASS;
                }
            }
            for (to, from) in out.da_hints.iter_mut().zip(&created.hints) {
                *to = *from as c_char;
            }
            // SAFETY: out-pointer from the caller.
            unsafe { *attr = out };
            0
        };
        Some(run())
    }

    unsafe fn dfs_obj2id(&self, obj: *mut dfs_obj_t, oid: *mut daos_obj_id_t) -> Option<c_int> {
        if self.gone("dfs_obj2id") {
            return None;
        }
        let run = || {
            if let Some(rc) = self.enter("dfs_obj2id") {
                return rc;
            }
            if obj.is_null() || oid.is_null() {
                return libc::EINVAL;
            }
            // SAFETY: a pointer this backend created.
            let o = unsafe { &*(obj as *const MemObj) };
            let st = self.state.lock().unwrap();
            let class = st.nodes.get(&o.oid).map_or(0, |n| n.class);
            // SAFETY: out-pointer from the caller.
            unsafe {
                *oid = daos_obj_id_t {
                    lo: o.oid,
                    hi: oid_hi(class, otype_of(o.mode)),
                };
            }
            0
        };
        Some(run())
    }

    unsafe fn dfs_get_symlink_value(
        &self,
        obj: *mut dfs_obj_t,
        buf: *mut c_char,
        size: *mut u64,
    ) -> Option<c_int> {
        if self.gone("dfs_get_symlink_value") {
            return None;
        }
        let run = || {
            if let Some(rc) = self.enter("dfs_get_symlink_value") {
                return rc;
            }
            if obj.is_null() || size.is_null() {
                return libc::EINVAL;
            }
            // SAFETY: a pointer this backend created.
            let o = unsafe { &*(obj as *const MemObj) };
            if o.mode & sys::S_IFMT != sys::S_IFLNK {
                return libc::EINVAL;
            }
            let st = self.state.lock().unwrap();
            let value = match st.nodes.get(&o.oid) {
                Some(n) => &n.link,
                None => return libc::EINVAL,
            };
            // The length libdfs reports includes the terminator.
            let needed = value.len() as u64 + 1;
            // SAFETY: in/out pointer from the caller; the buffer, when
            // given, holds `*size` bytes.
            unsafe {
                let room = *size;
                if room != 0 && !buf.is_null() {
                    let n = value.len().min(room as usize - 1);
                    std::ptr::copy_nonoverlapping(value.as_ptr(), buf as *mut u8, n);
                    *buf.add(n) = 0;
                }
                *size = needed;
            }
            0
        };
        Some(self.logged("dfs_get_symlink_value", obj as u64, run))
    }

    unsafe fn dfs_move(
        &self,
        dfs: *mut dfs_t,
        parent: *mut dfs_obj_t,
        name: *const c_char,
        new_parent: *mut dfs_obj_t,
        new_name: *const c_char,
        _oid: *mut daos_obj_id_t,
    ) -> Option<c_int> {
        if self.gone("dfs_move") {
            return None;
        }
        let run = || {
            if let Some(rc) = self.enter("dfs_move") {
                return rc;
            }
            if tri!(unsafe { self.mount_ro(dfs) }) {
                return libc::EPERM;
            }
            // SAFETY: a pointer this backend created.
            let use_dtx = unsafe { &*(dfs as *const MemMount) }.use_dtx;
            let mut st = self.state.lock().unwrap();
            let dir = tri!(unsafe { Self::dir_of(parent) });
            let new_dir = tri!(unsafe { Self::dir_of(new_parent) });
            let name = tri!(unsafe { Self::name_of(name) });
            let new_name = tri!(unsafe { Self::name_of(new_name) });
            // The steps of libdfs, in its order. Like DAOS 2.6.4 there is
            // no check for a move of an entry onto itself, and none that a
            // directory stays outside itself. With DTX a failure undoes
            // the steps before it; without, they stay.
            let before = use_dtx.then(|| (st.nodes.clone(), st.used, st.unseen.clone()));
            let failed = |st: &mut State| {
                if let Some((nodes, used, unseen)) = &before {
                    st.nodes = nodes.clone();
                    st.used = *used;
                    st.unseen = unseen.clone();
                }
                libc::EIO
            };
            let src = match st.child(dir, name) {
                Some(oid) => oid,
                None => return libc::ENOENT,
            };
            let mut emptied = Vec::new();
            let replaces = st.child(new_dir, new_name).is_some();
            let is_dir = |st: &State, oid: u64| {
                st.nodes
                    .get(&oid)
                    .is_some_and(|n| n.mode & sys::S_IFMT == sys::S_IFDIR)
            };
            if let Some(dst) = st.child(new_dir, new_name) {
                if is_dir(&st, dst) {
                    if !is_dir(&st, src) {
                        return libc::EINVAL;
                    }
                    if st.nodes.get(&dst).is_some_and(|n| !n.children.is_empty()) {
                        return libc::ENOTEMPTY;
                    }
                }
                // The entry goes and its object is emptied: handles that
                // were open on it read nothing from now on.
                st.drop_name(new_dir, new_name);
                st.punch(dst, &mut emptied);
                if self.move_fails_after("remove") {
                    let rc = failed(&mut st);
                    self.reclaim(&mut st, emptied);
                    return rc;
                }
            }
            st.enter_name(new_dir, new_name, src);
            if self.move_fails_after("insert") {
                let rc = failed(&mut st);
                self.reclaim(&mut st, emptied);
                return rc;
            }
            // Without DTX the removal of the old name is conditional.
            if !use_dtx && st.child_seen(dir, name).is_none() {
                self.reclaim(&mut st, emptied);
                return libc::ENOENT;
            }
            // Only the old name goes; the object stays as it is.
            st.drop_name(dir, name);
            if use_dtx && replaces && st.child(new_dir, new_name).is_some() {
                st.unseen.insert((new_dir, new_name.to_vec()));
            }
            if let Some(n) = st.nodes.get_mut(&src) {
                n.parent = new_dir;
                n.mtime = now_secs();
                n.ctime = n.mtime;
            }
            // A replaced object, and a moved one that lost its only name
            // to a move onto itself.
            emptied.push(src);
            self.reclaim(&mut st, emptied);
            0
        };
        Some(run())
    }

    unsafe fn dfs_osetattr(
        &self,
        dfs: *mut dfs_t,
        obj: *mut dfs_obj_t,
        stbuf: *mut stat_t,
        flags: c_int,
    ) -> Option<c_int> {
        if self.gone("dfs_osetattr") {
            return None;
        }
        let run = || {
            if let Some(rc) = self.enter("dfs_osetattr") {
                return rc;
            }
            let ro = tri!(unsafe { self.mount_ro(dfs) });
            if stbuf.is_null() || obj.is_null() {
                return libc::EINVAL;
            }
            // SAFETY: a pointer this backend created.
            let o = unsafe { &*(obj as *const MemObj) };
            if ro || o.flags & libc::O_ACCMODE == libc::O_RDONLY {
                return libc::EPERM;
            }
            // The crate sets no other attribute.
            if flags != sys::DFS_SET_ATTR_GID {
                return libc::EINVAL;
            }
            let mut st = self.state.lock().unwrap();
            // As libdfs: a plain look for the entry, which must still name
            // the object of the handle, then a conditional update.
            if st.child(o.parent, &o.name) != Some(o.oid)
                || st.child_seen(o.parent, &o.name).is_none()
            {
                return libc::ENOENT;
            }
            let Some(n) = st.nodes.get_mut(&o.oid) else {
                return libc::ENOENT;
            };
            // SAFETY: a buffer of the caller for both directions.
            let out = unsafe { &mut *stbuf };
            n.gid = out.st_gid as _;
            n.ctime = now_secs();
            Self::fill_stat(n, out);
            0
        };
        Some(run())
    }

    unsafe fn dfs_readdirplus(
        &self,
        dfs: *mut dfs_t,
        obj: *mut dfs_obj_t,
        anchor: *mut daos_anchor_t,
        nr: *mut u32,
        dirs: *mut sys::dirent,
        stbufs: *mut stat_t,
    ) -> Option<c_int> {
        if self.gone("dfs_readdirplus") {
            return None;
        }
        let run = || {
            if let Some(rc) = self.enter("dfs_readdirplus") {
                return rc;
            }
            tri!(unsafe { self.mount_ro(dfs) });
            if obj.is_null() {
                return libc::ENOTDIR;
            }
            // SAFETY: a pointer this backend created.
            let o = unsafe { &*(obj as *const MemObj) };
            if o.mode & sys::S_IFMT != sys::S_IFDIR {
                return libc::ENOTDIR;
            }
            if nr.is_null() {
                return libc::EINVAL;
            }
            // SAFETY: in/out pointer from the caller.
            let nr = unsafe { &mut *nr };
            if *nr == 0 {
                return 0;
            }
            if dirs.is_null() || anchor.is_null() {
                return libc::EINVAL;
            }
            // SAFETY: in/out pointer from the caller.
            let anchor = unsafe { &mut *anchor };
            let st = self.state.lock().unwrap();
            let dir = match st.nodes.get(&o.oid) {
                Some(dir) => dir,
                None => return libc::ENOENT,
            };
            let mut filled = 0usize;
            // Like DFS: list calls until the count is reached, each with a
            // buffer for `*nr` names of the longest length.
            while anchor.da_type != sys::DAOS_ANCHOR_TYPE_EOF && filled < *nr as usize {
                let injected = self.listings.begin(anchor, dir.is_erasure_coded());
                let page = match self.listings.page(
                    anchor,
                    dir.children.keys(),
                    *nr as usize - filled,
                    *nr as usize * sys::DFS_MAX_NAME,
                ) {
                    Ok(page) => page,
                    Err(_) => return libc::E2BIG,
                };
                // As when the metadata of an entry cannot be read: the
                // anchor is past the names.
                if let Some(rc) = injected {
                    return rc;
                }
                for name in page {
                    // SAFETY: both arrays hold `*nr` elements; filled < *nr.
                    unsafe {
                        let d = &mut *dirs.add(filled);
                        for (i, b) in name.iter().enumerate() {
                            d.d_name[i] = *b as c_char;
                        }
                        d.d_name[name.len()] = 0;
                        if !stbufs.is_null() {
                            match dir.children.get(name).and_then(|c| st.nodes.get(c)) {
                                Some(e) => Self::fill_stat(e, &mut *stbufs.add(filled)),
                                None => return libc::ENOENT,
                            }
                        }
                    }
                    filled += 1;
                }
            }
            *nr = filled as u32;
            0
        };
        Some(run())
    }

    unsafe fn dfs_obj_get_info(
        &self,
        dfs: *mut dfs_t,
        obj: *mut dfs_obj_t,
        info: *mut sys::dfs_obj_info_t,
    ) -> Option<c_int> {
        if self.gone("dfs_obj_get_info") {
            return None;
        }
        let run = || {
            if let Some(rc) = self.enter("dfs_obj_get_info") {
                return rc;
            }
            if obj.is_null() || info.is_null() {
                return libc::EINVAL;
            }
            let created = tri!(unsafe { self.container_attr(dfs) });
            // SAFETY: a pointer this backend created.
            let o = unsafe { &*(obj as *const MemObj) };
            let st = self.state.lock().unwrap();
            let node = match st.nodes.get(&o.oid) {
                Some(n) => n,
                None => return libc::ENOENT,
            };
            // SAFETY: out-pointer from the caller. As libdfs, only the
            // fields of the entry's kind are written.
            let out = unsafe { &mut *info };
            out.doi_oid = daos_obj_id_t {
                lo: o.oid,
                hi: oid_hi(node.class, otype_of(o.mode)),
            };
            match o.mode & sys::S_IFMT {
                m if m == sys::S_IFDIR => {
                    out.doi_oclass_id = placed_class(node.class);
                    // From the copy of the handle, as libdfs: a recorded
                    // class is the default of both kinds, except that an
                    // erasure-code class is not used for directories.
                    match o.defaults.0 {
                        0 => {
                            out.doi_dir_oclass_id = created.dir_class();
                            out.doi_file_oclass_id = created.file_class();
                        }
                        c => {
                            out.doi_dir_oclass_id = if is_ec(c) { created.dir_class() } else { c };
                            out.doi_file_oclass_id = c;
                        }
                    }
                    out.doi_chunk_size = match o.defaults.1 {
                        0 => created.chunk(),
                        c => c,
                    };
                }
                m if m == sys::S_IFREG => {
                    out.doi_oclass_id = placed_class(node.class);
                    out.doi_chunk_size = node.chunk;
                }
                m if m == sys::S_IFLNK => {
                    out.doi_oclass_id = 0;
                    out.doi_chunk_size = 0;
                }
                _ => return libc::EINVAL,
            }
            0
        };
        Some(run())
    }

    unsafe fn dfs_obj_set_oclass(
        &self,
        dfs: *mut dfs_t,
        obj: *mut dfs_obj_t,
        _flags: c_int,
        cid: u32,
    ) -> Option<c_int> {
        if self.gone("dfs_obj_set_oclass") {
            return None;
        }
        let run = || {
            if let Some(rc) = self.enter("dfs_obj_set_oclass") {
                return rc;
            }
            if obj.is_null() {
                return libc::EINVAL;
            }
            let created = tri!(unsafe { self.container_attr(dfs) });
            if cid != 0 && crate::ObjectClass::from_id(cid).redundancy().is_none() {
                return libc::EINVAL;
            }
            // 0 stands for the directory class of the container, which may
            // itself be unset.
            let recorded = match (cid, created.dir_oclass, created.oclass) {
                (0, 0, c) | (0, c, _) | (c, _, _) => c,
            };
            tri!(unsafe { self.record_default(dfs, obj, |n| n.def_class = recorded) });
            0
        };
        Some(run())
    }

    unsafe fn dfs_obj_set_chunk_size(
        &self,
        dfs: *mut dfs_t,
        obj: *mut dfs_obj_t,
        _flags: c_int,
        csize: u64,
    ) -> Option<c_int> {
        if self.gone("dfs_obj_set_chunk_size") {
            return None;
        }
        let run = || {
            if let Some(rc) = self.enter("dfs_obj_set_chunk_size") {
                return rc;
            }
            if obj.is_null() {
                return libc::EINVAL;
            }
            let created = tri!(unsafe { self.container_attr(dfs) });
            // 0 stands for the chunk size of the container.
            let recorded = if csize == 0 { created.chunk() } else { csize };
            tri!(unsafe { self.record_default(dfs, obj, |n| n.def_chunk = recorded) });
            0
        };
        Some(run())
    }

    unsafe fn dfs_punch(
        &self,
        dfs: *mut dfs_t,
        obj: *mut dfs_obj_t,
        offset: u64,
        len: u64,
    ) -> Option<c_int> {
        if self.gone("dfs_punch") {
            return None;
        }
        let run = || {
            if let Some(rc) = self.enter("dfs_punch") {
                return rc;
            }
            if tri!(unsafe { self.mount_ro(dfs) }) {
                return libc::EPERM;
            }
            let mut st = self.state.lock().unwrap();
            let (o, e) = tri!(unsafe { Self::obj_node(&mut st, obj) });
            if o.mode & sys::S_IFMT != sys::S_IFREG {
                return libc::EINVAL;
            }
            if o.flags & libc::O_ACCMODE == libc::O_RDONLY {
                return libc::EPERM;
            }
            let (Ok(start), size) = (usize::try_from(offset), e.data.len()) else {
                return libc::EFBIG;
            };
            // libdaos does not return from a punch of zero bytes inside a
            // file. This backend cannot hang; it fails the call, so a
            // caller that issues it is noticed.
            if len == 0 && start < size {
                return libc::EIO;
            }
            let oid = o.oid;
            // The three cases of libdfs, with a correct truncation.
            let new = if len == sys::DFS_MAX_FSIZE {
                // To the end of the file: the size becomes the offset.
                if start > MAX_FILE_SIZE {
                    return libc::EFBIG;
                }
                start
            } else if size <= start {
                // Nothing behind the end.
                size
            } else {
                match offset
                    .checked_add(len)
                    .and_then(|hi| usize::try_from(hi).ok())
                {
                    // A hole inside the file.
                    Some(hi) if hi < size => {
                        e.data[start..hi].fill(0);
                        size
                    }
                    // The range covers the end: truncate to the offset.
                    _ => start,
                }
            };
            // A file that grows must fit; nothing is changed when it does
            // not.
            if !st.fits(size, new) {
                return libc::ENOSPC;
            }
            let e = st.nodes.get_mut(&oid).expect("looked up above");
            e.data.resize(new, 0);
            e.written = Some(now_secs());
            st.resized(size, new);
            0
        };
        Some(run())
    }
}
