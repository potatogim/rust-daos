// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! DFS mounts: [`Dfs`], the mount on a crate-owned container connection, the
//! open handle table and the directory handle cache.
//!
//! A mount is shared between its users and its container connection. The
//! users ([`Dfs`], [`File`], [`ReadDir`], a directory handle while it
//! releases its object) hold a [`MountRef`]; the registry holds it weakly.
//! The container connection lists the [`Mount`] itself, and the mount holds
//! a lease of the connection until its `dfs_umount` succeeds. The drop of the last
//! `MountRef` unmounts, unless a close got there first.
//!
//! The states of a mount, the rule that every call of a mount comes from a
//! thread that holds a user (with the two teardowns as the exceptions), the
//! rule on the last container lease and the lock order are described in
//! `crate::conn`.

mod dir;
mod file;
mod layout;
mod metadata;
mod remove;
mod rename;
mod space;
mod walk;
mod writer;

pub use dir::{DirEntry, ReadDir, ReadDirPlus};
pub use file::{File, OpenOptions};
pub use layout::{CreateLayout, DfsAttributes, DirDefaults, Layout};
pub use metadata::{FileType, Metadata};
pub use writer::Writer;

use std::cell::Cell;
use std::collections::HashMap;
use std::ffi::{CStr, CString};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use crate::conn::{state, Access, ContConn, Key, Link, Native, Parent, Registry, Request, Work};
use crate::error::{Error, Result};
use crate::fork::Stamp;
use crate::gate::{Begun, Check, Deadline, Final, Gate, Gated, Pass, TryBegin};
use crate::obj::ObjectId;
use crate::path;
use crate::sys::api::Raw;
use crate::sys::{self, dfs_obj_t, dfs_t};

/// Default number of cached directory handles per mount.
pub const DEFAULT_DIR_CACHE_CAPACITY: usize = 1024;

/// How a mount asks libdfs to keep the namespace consistent.
///
/// libdfs updates several objects for one namespace change (a move, a
/// removal). In its balanced mode it runs them in one distributed
/// transaction (DTX); in its relaxed mode it issues them one after the
/// other. Files and directories are created without a transaction in both
/// modes. A POSIX container is created in one of the two modes (relaxed by
/// default). A container created balanced can only be mounted balanced; a
/// container created relaxed can be mounted either way.
///
/// The mode a mount really runs in is
/// [`Dfs::effective_consistency`](Dfs::effective_consistency).
///
/// The balanced mode is the less used of the two. In DAOS-20070 a DAOS
/// developer writes that it is not tested much and not meant for production
/// before DAOS 3. This crate needs it to replace a file and to move a
/// directory. What a replace leaves behind on the current releases, which
/// concerns creating in the balanced mode too, is described at
/// [`Dfs::rename`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub enum Consistency {
    /// Mount without the balanced flag; when libdfs refuses that with
    /// `EPERM` (as it does for a container created balanced), try once more
    /// with the flag. The default.
    #[default]
    Auto,
    /// Mount without the balanced flag and return the error libdfs gives.
    Relaxed,
    /// Mount with the balanced flag (`DFS_BALANCED`).
    Balanced,
}

/// Whether a mount moves and removes entries in a distributed transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum EffectiveConsistency {
    /// The changes that one libdfs call makes to several objects, a move for
    /// example, commit together or not at all. A method that takes several
    /// such calls can still end halfway: [`Dfs::create_dir_all`], and on DAOS
    /// 2.6 [`Dfs::remove_dir_all`] and [`Dfs::remove_all`] of a directory.
    Dtx,
    /// Such changes are separate updates; a failure between them leaves the
    /// earlier ones in place.
    NoDtx,
    /// The library could not be asked (`dfs_query` is absent or failed) where
    /// the answer depends on it, see [`Dfs::effective_consistency`]. Calls
    /// that need [`EffectiveConsistency::Dtx`] treat this as
    /// [`EffectiveConsistency::NoDtx`].
    Unknown,
}

/// Options of [`Dfs::connect_with`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConnectOptions {
    /// Pool label or UUID string.
    pub pool: String,
    /// Container label or UUID string.
    pub container: String,
    /// DAOS system name; `None` = the default system.
    pub sys_name: Option<String>,
    /// Mount read-only (`O_RDONLY`); default false (`O_RDWR`).
    pub read_only: bool,
    /// Number of cached directory handles; default 1024, 0 disables the cache.
    /// It is set when the mount is made: a connect that shares a live mount
    /// gets the cache of that one (see [`Dfs::connect_with`]).
    ///
    /// With the cache, opening a file for reading, asking for the metadata or
    /// the type of an entry, and [`Dfs::read_dir`] do not resolve `/a/b/c`
    /// every time they are given `/a/b/c/f`. A call that creates or removes an
    /// entry or opens a file for writing resolves the whole path every time,
    /// and so do [`Dfs::rename`], [`Dfs::rename_dir`],
    /// [`Dfs::set_dir_defaults`], [`Dfs::layout`] and [`Dfs::read_dir_plus`].
    ///
    /// A handle refers to a directory object, not to its path. When another
    /// process moves, removes or replaces a directory on the path, the calls
    /// that use the cache can go on with the old directory until its handle
    /// leaves the cache, which can take as long as the mount lives. Until then
    /// they find the files of the old directory under the old name, also those
    /// that were created there since, and miss the files of the new one. A write
    /// to the same path or its removal looks the path up again, so it can change
    /// another file than the one that was read. Use 0 when other processes
    /// do this to directories that this process reads.
    ///
    /// Often the crate notices the change. [`Dfs::read_dir`] of a directory
    /// other than the root checks a cached handle with one `dfs_ostat`, and so
    /// does a call through it that gets `ENOENT` or `ESTALE`. This compares the
    /// last directory of the path with the entry in the one above, but looks
    /// no further up. An outdated handle is dropped and the directory looked
    /// up again. When the lookup of a path finds something else than the cache
    /// has for a part of it, what is below that part leaves the cache too. After
    /// a directory move through any mount of this process ([`Dfs::rename_dir`])
    /// each of them drops its cached handles the next time it looks for one. A
    /// listing that is open keeps its directory, and a [`File`] its file.
    ///
    /// A directory is kept only when its lookup met no symbolic link, because
    /// another client can replace a link by one that leads elsewhere.
    ///
    /// Measured with files at depth 5 on single-engine systems of DAOS 2.6.4
    /// and 2.8.1, the cache made stats 3 to 3.6 times and whole-file reads
    /// 2.5 to 2.9 times as fast.
    pub dir_cache_capacity: usize,
    /// Consistency mode asked of libdfs; default [`Consistency::Auto`].
    pub consistency: Consistency,
}

impl ConnectOptions {
    /// Options for `pool` and `container` with defaults (read-write, default
    /// system, 1024 cached directory handles, [`Consistency::Auto`]).
    pub fn new(pool: impl Into<String>, container: impl Into<String>) -> Self {
        ConnectOptions {
            pool: pool.into(),
            container: container.into(),
            sys_name: None,
            read_only: false,
            dir_cache_capacity: DEFAULT_DIR_CACHE_CAPACITY,
            consistency: Consistency::Auto,
        }
    }

    /// Set the DAOS system name.
    pub fn sys_name(mut self, name: impl Into<String>) -> Self {
        self.sys_name = Some(name.into());
        self
    }

    /// Mount read-only.
    pub fn read_only(mut self, yes: bool) -> Self {
        self.read_only = yes;
        self
    }

    /// Set the directory handle cache capacity (0 disables it), see
    /// [`dir_cache_capacity`](ConnectOptions::dir_cache_capacity).
    pub fn dir_cache_capacity(mut self, n: usize) -> Self {
        self.dir_cache_capacity = n;
        self
    }

    /// Set the consistency mode asked of libdfs.
    pub fn consistency(mut self, mode: Consistency) -> Self {
        self.consistency = mode;
        self
    }

    fn validate(&self) -> Result<()> {
        if self.pool.is_empty() {
            return Err(Error::InvalidArgument("pool is empty"));
        }
        if self.container.is_empty() {
            return Err(Error::InvalidArgument("container is empty"));
        }
        let has_nul = |s: &str| s.as_bytes().contains(&0);
        if has_nul(&self.pool)
            || has_nul(&self.container)
            || self.sys_name.as_deref().is_some_and(has_nul)
        {
            return Err(Error::InvalidArgument(
                "pool, container and system names must not contain NUL",
            ));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Raw pointer wrappers

/// `dfs_t *` owned by one [`Mount`].
struct DfsPtr(*mut dfs_t);
/// `dfs_obj_t *` of an open object.
#[derive(Clone, Copy)]
pub(crate) struct ObjPtr(pub(crate) *mut dfs_obj_t);

// SAFETY: libdfs protects shared mount state with the dfs_t lock ("lock for
// threadsafety", dfs_internal.h) and the module mutexes; blocking calls use a
// per-thread private event (client/api/event.c). The calls this crate makes
// on a shared dfs_obj_t (read, write, get_size, ostat, iterate, and use as a
// parent) only read the object's fields. dfs_release, which frees the object,
// runs only under the exclusive rules of the close gate (see Mount).
unsafe impl Send for DfsPtr {}
// SAFETY: see above.
unsafe impl Sync for DfsPtr {}
// SAFETY: see above.
unsafe impl Send for ObjPtr {}
// SAFETY: see above.
unsafe impl Sync for ObjPtr {}

// ---------------------------------------------------------------------------
// Operations

/// One running operation: holds the mount's gate shared.
pub(crate) struct Op<'a> {
    mount: &'a Mount,
    _pass: Pass<'a>,
}

impl Op<'_> {
    pub(crate) fn dfs(&self) -> *mut dfs_t {
        self.mount.raw.0
    }
    pub(crate) fn backend(&self) -> &dyn Raw {
        self.mount.backend.as_ref()
    }

    /// The pass of this operation, from which a lease can be made.
    #[cfg(feature = "eq")]
    pub(crate) fn pass(&self) -> &Pass<'_> {
        &self._pass
    }
}

// ---------------------------------------------------------------------------
// Open objects

/// An open object of a mount (a file or a directory handle) in the handle
/// table, with the uses that keep its release away.
///
/// A use is an operation that the library may still run on the object
/// after the call that started it returned. A close of the object with
/// uses left marks the slot closing and deferred and releases nothing; the
/// end of the last use hands the release to the helper thread. Taking the
/// entry out of the table is the one claim for `dfs_release`.
pub(crate) struct Slot {
    obj: ObjPtr,
    uses: Mutex<SlotUses>,
}

#[derive(Default)]
struct SlotUses {
    /// Uses that have not ended.
    count: usize,
    /// Set by the first close: no use begins after it.
    closing: bool,
    /// The close found uses left: the release is deferred, and a failure
    /// of it is counted, not returned.
    deferred: bool,
}

impl Slot {
    fn new(obj: ObjPtr) -> Slot {
        Slot {
            obj,
            uses: Mutex::new(SlotUses::default()),
        }
    }

    fn uses(&self) -> std::sync::MutexGuard<'_, SlotUses> {
        self.uses.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Begin a use of slot `number` of the mount behind `mount`, made in
    /// the process of `stamp`. `None` once a close of the slot began.
    #[cfg_attr(
        not(any(feature = "eq", all(test, feature = "mock"))),
        allow(dead_code)
    )]
    pub(crate) fn begin_use(
        self: &Arc<Self>,
        mount: Weak<MountRef>,
        number: u64,
        stamp: Stamp,
    ) -> Option<SlotUse> {
        let mut u = self.uses();
        if u.closing {
            return None;
        }
        u.count += 1;
        drop(u);
        Some(SlotUse {
            slot: Arc::clone(self),
            mount,
            number,
            stamp,
        })
    }
}

/// One use of a [`Slot`]; the use ends when this is dropped. The end of the
/// last use of a slot that a close marked gives its release to the helper
/// thread.
#[cfg_attr(
    not(any(feature = "eq", all(test, feature = "mock"))),
    allow(dead_code)
)]
pub(crate) struct SlotUse {
    slot: Arc<Slot>,
    /// Weak: a use does not keep the mount from being unmounted when its
    /// last handle goes (the teardown releases every slot then).
    mount: Weak<MountRef>,
    number: u64,
    stamp: Stamp,
}

impl Drop for SlotUse {
    fn drop(&mut self) {
        if self.stamp.is_foreign() {
            return; // fork child: no lock, no release
        }
        let release = {
            let mut u = self.slot.uses();
            u.count -= 1;
            u.count == 0 && u.closing
        };
        if !release {
            return;
        }
        // Without a handle the mount is being unmounted, and the teardown
        // releases the slot.
        if let Some(mount) = self.mount.upgrade() {
            let backend = Arc::clone(&mount.backend);
            backend
                .registry()
                .give(self.stamp, Work::Release(mount, self.number));
        }
    }
}

/// Let go of a handle of a mount on a thread that must not unmount: when it
/// is the last handle, the helper thread drops it, and so unmounts.
#[cfg_attr(
    not(any(feature = "eq", all(test, feature = "mock"))),
    allow(dead_code)
)]
pub(crate) fn hand_off(mount: Arc<MountRef>) {
    let backend = Arc::clone(&mount.backend);
    let stamp = mount.stamp;
    if let Some(last) = Arc::into_inner(mount) {
        backend.registry().give(stamp, Work::Unmount(last));
    }
}

// ---------------------------------------------------------------------------
// Directory handles

/// An open directory, also one in the cache. Released when the last
/// reference drops, so a call never sees a freed pointer.
pub(crate) struct DirHandle {
    /// The users' handle of the mount, not the mount itself.
    mount: Weak<MountRef>,
    pub(crate) obj: ObjPtr,
    slot: u64,
    stamp: Stamp,
}

impl Drop for DirHandle {
    fn drop(&mut self) {
        if self.stamp.is_foreign() {
            return; // fork child: leak, never touch locks or libdfs
        }
        // The upgraded handle makes this release a user of the mount until
        // `release_slot` has returned, so no teardown runs under it. When
        // the upgrade fails, the teardown releases this slot with the
        // others.
        if let Some(m) = self.mount.upgrade() {
            m.release_dir_slot(self.slot);
            drop(m);
        }
    }
}

// ---------------------------------------------------------------------------
// Mount

/// What the users of a mount hold: [`Dfs`], [`File`], [`ReadDir`], a
/// directory handle while it releases its object, and the registry (weak).
/// Its drop means that the last user is gone, and it unmounts.
pub(crate) struct MountRef {
    core: Arc<Mount>,
}

impl MountRef {
    /// The mount itself.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn core(&self) -> Arc<Mount> {
        Arc::clone(&self.core)
    }
}

impl Gated for MountRef {
    /// The gate of the mount.
    fn gate(&self) -> &Gate {
        &self.core.gate
    }
}

impl std::ops::Deref for MountRef {
    type Target = Mount;

    fn deref(&self) -> &Mount {
        &self.core
    }
}

#[cfg(all(test, feature = "mock"))]
pub(crate) static VIEW_DROPS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

impl Drop for MountRef {
    fn drop(&mut self) {
        #[cfg(all(test, feature = "mock"))]
        VIEW_DROPS.fetch_add(1, Ordering::SeqCst);
        // Before any lock: this may be a fork child.
        match self.core.stamp.check_cold() {
            Ok(()) => {}
            Err(Error::Forked {
                created_pid,
                current_pid: 0,
            }) => {
                // The owner cannot be confirmed: leave the mount as it is,
                // listed with its lease, and record why.
                #[cfg(all(test, feature = "mock"))]
                crate::gate::testing::run("ViewDropBeforeOrphan", 0, &());
                self.core.orphan(created_pid);
                return;
            }
            // Fork child: leak everything. Tearing down could send messages
            // on connections the parent still uses.
            Err(_) => return,
        }
        #[cfg(all(test, feature = "mock"))]
        crate::gate::testing::run("ViewDropBeforeUnmount", 0, &());
        if self.core.begin_unmount() {
            let _ = self.core.teardown();
            drop(self.core.take_dir_cache());
        }
    }
}

/// What a close of a mount did.
pub(crate) enum Unmount {
    /// The process check failed. This call touched nothing.
    Refused(Error),
    /// The mount gate could not be taken by the deadline (calls of the
    /// mount, or another close of it, held it). This call touched nothing.
    Busy(Error),
    /// Closed before, or another thread is closing it. Nothing was done
    /// here.
    Elsewhere,
    /// This call ran the teardown; its result.
    Done(Result<()>),
}

/// One try of a mount gate for a container close (see [`Mount::begin_now`]).
pub(crate) enum BeginUnmount<'a> {
    /// The process check failed. Nothing was touched.
    Refused(Error),
    /// Others hold the mount gate, or leases of it are left: the gate's own
    /// `Busy`. Nothing was touched.
    Busy(Error),
    /// A close marked the mount gate closed before.
    Elsewhere,
    /// The mount gate is held exclusively until committed or dropped.
    Begun(Unmounting<'a>),
}

/// A mount whose gate is held exclusively by a container close. Dropped
/// without [`Unmounting::commit`], it gives the gate back unchanged.
pub(crate) struct Unmounting<'a> {
    mount: &'a Arc<Mount>,
    begun: Begun<'a>,
}

impl Unmounting<'_> {
    /// The mount.
    pub(crate) fn mount(&self) -> &Arc<Mount> {
        self.mount
    }

    /// A users' handle of the mount, while a user is left.
    pub(crate) fn user(&self) -> Option<Arc<MountRef>> {
        self.mount.view.upgrade()
    }

    /// Unmount: exchange the state from mounted to unmounting, then mark
    /// the gate closed and run the teardown while it is still held, as a
    /// close of the mount does. The cached directory handles are dropped
    /// after the gate was released.
    pub(crate) fn commit(self) -> Unmount {
        let m = self.mount;
        let won = m.begin_unmount();
        let r = self.begun.commit(|| {
            #[cfg(all(test, feature = "mock"))]
            crate::gate::testing::run("MountGateClosed", 0, &());
            won.then(|| (m.teardown(), m.take_dir_cache()))
        });
        match r {
            None => Unmount::Elsewhere,
            Some((result, cached)) => {
                drop(cached);
                Unmount::Done(result)
            }
        }
    }
}

/// While it lives, new calls of the mount are refused with `Closed`, as
/// they are while a close of the mount waits. Owns the mount; raises the
/// gate's count of waiting closes by one when made and lowers it by one
/// when dropped. Takes no lock.
pub(crate) struct CloseHold(Arc<Mount>);

impl CloseHold {
    fn new(m: &Arc<Mount>) -> CloseHold {
        let m = Arc::clone(m);
        m.gate.raise_closers();
        CloseHold(m)
    }
}

impl Drop for CloseHold {
    fn drop(&mut self) {
        self.0.gate.lower_closers();
    }
}

/// One `dfs_t` (from `dfs_mount`) and everything attached to it, shared
/// between its [`MountRef`] and the mount list of its container.
///
/// Close and handle synchronisation: every operation that passes the `dfs_t`
/// or a `dfs_obj_t` to libdfs holds the gate shared and checks the closed
/// flag, and its thread holds a [`MountRef`]. An explicit close takes the
/// gate exclusively and wins the exchange of `state` from mounted to
/// unmounting before it marks the gate closed; the drop of the last
/// `MountRef` wins the same exchange with no gate. The one winner releases
/// every pointer in the handle table, unmounts, and publishes the end in
/// `state`. A handle never passes its pointer without holding the gate, so
/// no call can run on a freed object.
pub(crate) struct Mount {
    pub(crate) backend: Arc<dyn Raw>,
    raw: DfsPtr,
    pool: String,
    container: String,
    sys_name: Option<String>,
    read_only: bool,
    /// The mode this mount was asked for; part of its registry key.
    requested: Consistency,
    /// The mode libdfs runs it in, derived once after `dfs_mount`.
    effective: EffectiveConsistency,
    pub(crate) stamp: Stamp,
    gate: Gate,
    handles: Mutex<HashMap<u64, Arc<Slot>>>,
    next_slot: AtomicU64,
    dir_cache: Mutex<DirCache>,
    dir_cache_capacity: usize,
    /// The value of the registry's `dir_epoch` this cache was last emptied
    /// for. Read and written under the cache lock.
    seen_epoch: AtomicU64,
    /// Where the mount stands: mounted, being unmounted, unmounted, or left
    /// mounted for good (see `crate::conn::state`). One atomic value,
    /// readable without a lock.
    state: AtomicU64,
    /// The users' handle, for directory handles made by this mount.
    view: Weak<MountRef>,
    /// The container lease. Taken out after `dfs_umount` returned 0, kept
    /// otherwise.
    cont: Mutex<Option<Arc<ContConn>>>,
    /// The connection this mount was made on, compared by address only and
    /// never upgraded: a check that takes no lock.
    made_on: Weak<ContConn>,
    /// The generation of this mount.
    pub(crate) generation: u64,
    /// Set once: the mount is no longer shared.
    retired: std::sync::atomic::AtomicBool,
    /// The record of the container handle this mount uses.
    pub(crate) native: Arc<Native>,
    /// The counters of the registry that made this mount.
    gauges: Arc<crate::stats::Gauges>,
}

impl Mount {
    /// Enter an operation: hold the gate shared and check the closed flag.
    /// While a close waits for the gate, new operations get `Closed`.
    pub(crate) fn enter(&self) -> Result<Op<'_>> {
        Ok(Op {
            mount: self,
            _pass: self.gate.enter(false)?,
        })
    }

    /// True after a successful close. In a fork child always true: nothing
    /// inherited may be used there.
    pub(crate) fn is_closed(&self) -> bool {
        if self.stamp.is_foreign() {
            return true;
        }
        self.gate.is_closed()
    }

    /// Whether the mount is open. An error when this process is not, or
    /// cannot be shown to be, the one that mounted it. One pid read: not
    /// `is_closed()`, which asks the stamp again and would turn a failed
    /// second read into "closed".
    pub(crate) fn live(&self) -> Result<bool> {
        self.stamp.check_cold()?;
        Ok(!self.gate.is_closed())
    }

    /// The packed state (see `crate::conn::state`).
    pub(crate) fn state(&self) -> u64 {
        self.state.load(Ordering::SeqCst)
    }

    /// The own retired flag, or a retired record of the container or the
    /// pool.
    pub(crate) fn chain_retired(&self) -> bool {
        self.retired.load(Ordering::SeqCst) || self.native.chain_retired()
    }

    /// Stop sharing this mount: set its own retired flag and remove the
    /// registry entry that points at this very mount. Nothing is closed. In
    /// a process that cannot be shown to own it, nothing is done.
    pub(crate) fn retire(&self) {
        if self.stamp.check_cold().is_err() {
            return;
        }
        if !self.retired.swap(true, Ordering::SeqCst) {
            crate::stats::Gauges::up(&self.gauges.retired_mounts);
        }
        let registry = self.backend.registry();
        let mut inner = registry.lock();
        inner.mounts.retain(|_, w| !w.ptr_eq(&self.view));
    }

    /// Whether the registry may hand this mount to a new user: open, not
    /// retired along its chain, and its container not being cleaned up.
    fn reusable(&self) -> Result<bool> {
        Ok(self.live()? && !self.chain_retired() && !self.native.chain_leaving())
    }

    /// The mount gate.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn gate(&self) -> &Gate {
        &self.gate
    }

    /// The counters of the backend.
    pub(crate) fn gauges(&self) -> &Arc<crate::stats::Gauges> {
        &self.gauges
    }

    /// Register an open object pointer; returns its slot number and the
    /// slot.
    pub(crate) fn track(&self, obj: ObjPtr) -> (u64, Arc<Slot>) {
        let number = self.next_slot.fetch_add(1, Ordering::Relaxed);
        let slot = Arc::new(Slot::new(obj));
        self.handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(number, Arc::clone(&slot));
        (number, slot)
    }

    /// Release the object in slot `number` (dfs_release) if the mount is
    /// still open and the slot still exists. While a close holds the mount
    /// gate this waits for it, so the call returns only after that close
    /// released the slot. After close the slot is gone: nothing to do.
    ///
    /// With uses of the slot left, the slot is marked closing and deferred
    /// and `Ok` is returned at once; the end of the last use releases it
    /// on the helper thread.
    pub(crate) fn release_slot(&self, number: u64) -> Result<()> {
        // Releasing is allowed while a close waits.
        let _pass = match self.gate.enter(true) {
            Ok(p) => p,
            Err(_) => return Ok(()),
        };
        let slot = self
            .handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&number)
            .cloned();
        let Some(slot) = slot else {
            return Ok(());
        };
        {
            let mut u = slot.uses();
            u.closing = true;
            if u.count > 0 {
                u.deferred = true;
                return Ok(());
            }
        }
        drop(slot);
        let taken = self
            .handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&number);
        match taken {
            // The gate is held, so no teardown releases it concurrently.
            Some(slot) => self.release_taken(&slot),
            None => Ok(()),
        }
    }

    /// `dfs_release` of a slot taken out of the table. A failure is the
    /// caller's error, except for a deferred release: that one is counted
    /// in `Stats::deferred_release_errors` and reported to nobody, since
    /// the close that asked for it has returned long ago.
    fn release_taken(&self, slot: &Slot) -> Result<()> {
        let deferred = {
            let mut u = slot.uses();
            u.closing = true;
            u.deferred
        };
        // SAFETY: the pointer came from dfs_open/dfs_lookup on this mount
        // and was taken out of the table by the caller (so it is released
        // once); the caller holds the gate or is the one teardown, so no
        // other release or unmount runs with it.
        let rc = unsafe { self.backend.dfs_release(slot.obj.0) };
        if rc == 0 {
            return Ok(());
        }
        if deferred {
            self.gauges
                .deferred_release_errors
                .fetch_add(1, Ordering::SeqCst);
            return Ok(());
        }
        Err(Error::Dfs {
            op: "dfs_release",
            errno: rc,
            path: None,
        })
    }

    /// The slot numbers in the handle table.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn slot_numbers(&self) -> Vec<u64> {
        let mut v: Vec<u64> = self
            .handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .copied()
            .collect();
        v.sort_unstable();
        v
    }

    /// [`Mount::release_slot`] for a dropped directory handle, which reports
    /// nothing and so need not wait for a close: once the mount is closed for
    /// good, the teardown releases every slot. Read before the gate, which
    /// another close may hold exclusively, also while the caller holds a
    /// container gate.
    fn release_dir_slot(&self, slot: u64) {
        if self.gate.is_closed() {
            return;
        }
        let _ = self.release_slot(slot);
    }

    /// Exchange mounted for unmounting. The one caller that gets true runs
    /// the teardown.
    fn begin_unmount(&self) -> bool {
        self.state
            .compare_exchange(
                state::pack(state::MOUNTED, 0),
                state::pack(state::UNMOUNTING, 0),
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_ok()
    }

    /// Exchange mounted for orphaned with the recorded process id; any other
    /// state is kept.
    fn orphan(&self, pid: u32) {
        let _ = self.state.compare_exchange(
            state::pack(state::MOUNTED, 0),
            state::pack(state::ORPHANED, pid),
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
    }

    fn take_dir_cache(&self) -> Dirs {
        let mut cache = self.dir_cache.lock().unwrap_or_else(|e| e.into_inner());
        std::mem::take(&mut cache.dirs)
    }

    /// Release every tracked object, unmount, and, when `dfs_umount`
    /// succeeded, take the mount out of the list and give up the container
    /// lease (which closes the container, and then the pool, when it was the
    /// last lease). Run only by the thread whose [`Mount::begin_unmount`]
    /// returned true: no call of the mount runs or can start then.
    ///
    /// A `dfs_release` that fails leaves its object allocated inside libdfs
    /// (`obj.c`: the object is freed only on success); the crate forgets the
    /// pointer anyway and reports the first error, so such an object leaks.
    /// A failed `dfs_umount` is never tried again: the mount stays listed
    /// with its lease.
    fn teardown(&self) -> Result<()> {
        let slots: Vec<Arc<Slot>> = self
            .handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
            .map(|(_, s)| s)
            .collect();
        let mut first_err = None;
        for slot in slots {
            // The one teardown (see above); each slot was taken out of the
            // table, so it is released once. It runs with no lease left,
            // so no use of a slot is left either.
            if let Err(e) = self.release_taken(&slot) {
                first_err.get_or_insert(e);
            }
        }
        // SAFETY: every object of this mount was released above; the dfs_t is
        // unmounted at most once (the exchange to unmounting has one winner,
        // and a failed unmount is never tried again).
        let rc = unsafe { self.backend.dfs_umount(self.raw.0) };
        if rc == 0 {
            self.native.mounts.fetch_sub(1, Ordering::SeqCst);
            self.native.unmounted.fetch_add(1, Ordering::SeqCst);
            crate::stats::Gauges::down(&self.gauges.open_mounts);
        }
        if rc != 0 {
            // The dfs_t may still use the container handle: the lease and
            // the list entry stay.
            self.state
                .store(state::pack(state::FAILED, rc as u32), Ordering::SeqCst);
            #[cfg(all(test, feature = "mock"))]
            crate::gate::testing::run("AfterFailedStore", 0, &());
            return Err(crate::conn::umount_error(
                &format!("{}/{}", self.pool, self.container),
                rc,
            ));
        }
        self.state
            .store(state::pack(state::UNMOUNTED, 0), Ordering::SeqCst);
        #[cfg(all(test, feature = "mock"))]
        crate::gate::testing::run("AfterUnmountedStore", 0, &());
        let lease = self.cont.lock().unwrap_or_else(|e| e.into_inner()).take();
        let released = match lease {
            Some(lease) => {
                let removed = remove_listed(&lease, self);
                // Outside the list lock.
                drop(removed);
                // The only reference this call held.
                ContConn::release(lease)
            }
            None => Ok(()),
        };
        match first_err {
            Some(e) => Err(e),
            None => released,
        }
    }

    /// Close this mount, waiting for its calls until `deadline`.
    pub(crate) fn close_by(&self, deadline: Deadline) -> Unmount {
        // Before any lock: this may be a fork child.
        if let Err(e) = self.stamp.check_cold() {
            return Unmount::Refused(e);
        }
        self.close_checked(deadline)
    }

    /// [`Mount::close_by`] after its process check.
    fn close_checked(&self, deadline: Deadline) -> Unmount {
        let won = Cell::new(false);
        let r = self.gate.close_by(
            deadline,
            || None,
            |_| {
                // Before the gate reads closed: a container close that sees
                // the closed gate also sees the mount leave the mounted
                // state.
                won.set(self.begin_unmount());
                Check::Ready
            },
            |last, _| Final::Error(last.reason()),
            || {
                #[cfg(all(test, feature = "mock"))]
                crate::gate::testing::run("MountGateClosed", 0, &());
                won.get().then(|| (self.teardown(), self.take_dir_cache()))
            },
        );
        match r {
            Err(e) => Unmount::Busy(e),
            Ok(None) | Ok(Some(None)) => Unmount::Elsewhere,
            Ok(Some(Some((result, cached)))) => {
                #[cfg(all(test, feature = "mock"))]
                crate::gate::testing::run("BeforeCachedDrop", 0, &());
                // Dropped after the gate is released: their slots are gone
                // already, and their release enters no gate.
                drop(cached);
                Unmount::Done(result)
            }
        }
    }

    /// `Dfs::close`: waits for calls of the mount up to `timeout`.
    pub(crate) fn close(&self, timeout: Duration) -> Result<()> {
        let deadline = Deadline::after(timeout);
        #[cfg(all(test, feature = "mock"))]
        crate::gate::testing::note(crate::gate::testing::Note::Made("mount", deadline.id));
        match self.close_by(deadline) {
            Unmount::Refused(e) | Unmount::Busy(e) => Err(e),
            Unmount::Elsewhere => Ok(()),
            Unmount::Done(r) => r,
        }
    }

    /// For the container close: one try of the mount gate, no sleep. When
    /// the process check has passed and `hold` is given and empty, a
    /// [`CloseHold`] of this mount is put into it before the gate is tried.
    pub(crate) fn close_now(this: &Arc<Mount>, hold: Option<&mut Option<CloseHold>>) -> Unmount {
        #[cfg(all(test, feature = "mock"))]
        crate::fork::testing::fault_point("mount_close");
        if let Err(e) = this.stamp.check_cold() {
            return Unmount::Refused(e);
        }
        if let Some(h) = hold {
            if h.is_none() {
                *h = Some(CloseHold::new(this));
            }
        }
        let deadline = Deadline::passed();
        #[cfg(all(test, feature = "mock"))]
        crate::gate::testing::note(crate::gate::testing::Note::Handed(deadline.id));
        this.close_checked(deadline)
    }

    /// One try of the mount gate for a container close: no sleep, no
    /// teardown yet. When the process check has passed and `hold` is given
    /// and empty, a [`CloseHold`] of this mount is put into it before the
    /// gate is tried.
    pub(crate) fn begin_now<'a>(
        this: &'a Arc<Mount>,
        hold: Option<&mut Option<CloseHold>>,
    ) -> BeginUnmount<'a> {
        #[cfg(all(test, feature = "mock"))]
        crate::fork::testing::fault_point("mount_close");
        if let Err(e) = this.stamp.check_cold() {
            return BeginUnmount::Refused(e);
        }
        if let Some(h) = hold {
            if h.is_none() {
                *h = Some(CloseHold::new(this));
            }
        }
        match this.gate.try_begin() {
            TryBegin::Begun(begun) => BeginUnmount::Begun(Unmounting { mount: this, begun }),
            TryBegin::Busy(e) => BeginUnmount::Busy(e),
            TryBegin::Closed => BeginUnmount::Elsewhere,
        }
    }

    /// True when no user of the mount is left. A zero is final: no new
    /// user can be made from the registry's weak pointer then.
    pub(crate) fn has_no_user(&self) -> bool {
        self.view.strong_count() == 0
    }

    /// The `dfs_t` pointer, as the call log of the in-memory backend
    /// records it.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn cookie(&self) -> u64 {
        self.raw.0 as u64
    }

    fn access(&self) -> Access {
        if self.read_only {
            Access::ReadOnly
        } else {
            Access::ReadWrite
        }
    }

    /// The container connection, or `Closed` after unmount.
    fn container_conn(&self) -> Result<Arc<ContConn>> {
        if !self.live()? {
            return Err(Error::Closed);
        }
        self.cont
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or(Error::Closed)
    }

    fn lookup_flags(&self) -> i32 {
        if self.read_only {
            libc::O_RDONLY
        } else {
            libc::O_RDWR
        }
    }

    /// Look up a directory and follow the links on the way (no cache).
    ///
    /// The links are followed here and not by `dfs_lookup` of DAOS 2.6.0 to 2.8.1.
    /// After a `..` it can go on from a wrong directory when another link lies
    /// before the next `..`. It uses the handle of a file as one of a directory when
    /// the path goes on after a link to a file. See the tests
    /// `links_that_lead_up_twice` and `a_link_to_a_file_is_no_directory`.
    fn lookup_dir(&self, op: &Op<'_>, dir: &str) -> Result<Arc<DirHandle>> {
        const WHAT: &str = "dfs_lookup";
        let mut walk = walk::Walk::resolve(self, op, dir, true, WHAT).map_err(|e| {
            match e.raw_os_error() {
                // The answer of `dfs_lookup` also for a file in the middle.
                Some(libc::ENOENT | libc::ENOTDIR) => Error::dfs(WHAT, libc::ENOENT, dir),
                _ => e,
            }
        })?;
        let handle = self.adopt_dir(walk.take_dir(WHAT, dir)?);
        walk.finish()?;
        Ok(handle)
    }

    /// Look up a directory other than the root one component at a time and
    /// follow no link. `None` when there is a link on the path or a lookup
    /// fails for another reason than a missing entry: [`Mount::lookup_dir`] has
    /// the answer then.
    ///
    /// `way` gets each part of the path that was looked up, by its length, with
    /// the object id of the directory there; `None` for the part that is not
    /// known to be a directory.
    ///
    /// A failed release is reported only when nothing failed before it.
    fn lookup_dir_without_links(
        &self,
        op: &Op<'_>,
        dir: &str,
        way: &mut Vec<(usize, Option<ObjectId>)>,
    ) -> Result<Option<Arc<DirHandle>>> {
        let mut found: Option<Arc<DirHandle>> = None;
        let mut names = dir.split('/').filter(|n| !n.is_empty()).peekable();
        let mut end = 0;
        while let Some(name) = names.next() {
            end += 1 + name.len();
            way.push((end, None));
            let name = cstring(name)?;
            let entry = remove::open_entry(self, op, parent_ptr(found.as_ref()), &name, dir)
                .map(|(obj, mode)| (self.adopt_dir(obj), mode));
            // Here and not by the drop of the handle, which reports nothing.
            let released = found.take().map_or(Ok(()), |d| self.release_slot(d.slot));
            let (handle, mode) = match entry {
                Ok(entry) => entry,
                // No link so far, so the path does not exist.
                Err(e) if e.raw_os_error() == Some(libc::ENOENT) => {
                    return Err(Error::dfs("dfs_lookup", libc::ENOENT, dir))
                }
                Err(e) => return released.map(|()| None).map_err(|_| e),
            };
            released?;
            match mode & sys::S_IFMT {
                sys::S_IFDIR => {
                    let id = match walk::object_id(op, handle.obj, dir) {
                        Ok(id) => id,
                        // Without it the cache cannot compare what it has.
                        Err(e) => {
                            let released = self.release_slot(handle.slot);
                            return released.map(|()| None).map_err(|_| e);
                        }
                    };
                    way.last_mut().expect("pushed above").1 = Some(id);
                    found = Some(handle);
                }
                sys::S_IFLNK => {
                    self.release_slot(handle.slot)?;
                    return Ok(None);
                }
                // The answers of `dfs_lookup` and `lookup_dir`.
                _ => {
                    let errno = match names.peek() {
                        Some(_) => libc::ENOENT,
                        None => libc::ENOTDIR,
                    };
                    return Err(Error::dfs("dfs_lookup", errno, dir));
                }
            }
        }
        Ok(found)
    }

    /// Take over a directory handle that a walk opened: it is tracked and
    /// released like one from [`Mount::lookup_dir`].
    pub(crate) fn adopt_dir(&self, obj: ObjPtr) -> Arc<DirHandle> {
        let (slot, _) = self.track(obj);
        Arc::new(DirHandle {
            mount: self.view.clone(),
            obj,
            slot,
            stamp: self.stamp,
        })
    }

    /// Directory handle for `dir` (normalised): from the cache, or looked up
    /// and cached. Returns whether it came from the cache.
    ///
    /// A path that leads through a symbolic link is looked up every time.
    /// Another client can point the link elsewhere, and
    /// [`Mount::handle_valid`] would not notice: the directory that a cached
    /// handle refers to is still where it was.
    ///
    /// A directory move anywhere on this backend raises the registry's
    /// `dir_epoch`. A cache that was filled before that is emptied first,
    /// and a handle whose lookup overlapped such a move is returned but not
    /// cached: both could name a directory under a path it no longer has.
    fn dir_handle(&self, op: &Op<'_>, dir: &str) -> Result<(Arc<DirHandle>, bool)> {
        let registry = self.backend.registry();
        let epoch = registry.dir_epoch.load(Ordering::SeqCst);
        if self.dir_cache_capacity > 0 {
            // The comparison, the new value and the emptying are one hold
            // of the cache lock; the handles are dropped after it.
            let (outdated, hit) = {
                let mut cache = self.dir_cache.lock().unwrap_or_else(|e| e.into_inner());
                let outdated = if self.seen_epoch.load(Ordering::SeqCst) < epoch {
                    self.seen_epoch.store(epoch, Ordering::SeqCst);
                    cache.evict("/")
                } else {
                    Vec::new()
                };
                (outdated, cache.dirs.get(dir).map(|(h, _)| h.clone()))
            };
            drop(outdated);
            if let Some(h) = hit {
                return Ok((h, true));
            }
        }
        Ok((self.new_dir_handle(op, dir)?, false))
    }

    /// Directory handle for `dir` (normalised), looked up now and cached if
    /// it may be, see [`Mount::dir_handle`].
    ///
    /// The caller gets what this call has looked up, and not what is in the
    /// cache: another thread that looked `dir` up earlier can put an outdated
    /// directory there at any time.
    fn new_dir_handle(&self, op: &Op<'_>, dir: &str) -> Result<Arc<DirHandle>> {
        let registry = self.backend.registry();
        let epoch = registry.dir_epoch.load(Ordering::SeqCst);
        if self.dir_cache_capacity == 0 {
            return self.lookup_dir(op, dir);
        }
        let lookup = {
            let mut cache = self.dir_cache.lock().unwrap_or_else(|e| e.into_inner());
            cache.begin(dir)
        };
        let mut way = Vec::new();
        let found = match dir {
            "/" => self.lookup_dir(op, dir).map(Some),
            _ => self.lookup_dir_without_links(op, dir, &mut way),
        };
        // Every handle that leaves the cache is dropped after the cache
        // lock is released: its drop may release its object.
        let evicted = {
            let mut cache = self.dir_cache.lock().unwrap_or_else(|e| e.into_inner());
            let mut evicted = Vec::new();
            let mut keep = cache.end(lookup);
            for (end, id) in &way {
                let part = &dir[..*end];
                let same = |cached: &(_, Option<ObjectId>)| id.is_some() && cached.1 == *id;
                if id.is_none() || !cache.dirs.get(part).map_or(true, same) {
                    // The path leads elsewhere by now, or did when the other
                    // one was looked up. Which is the later answer is not
                    // known, so neither stays.
                    evicted.append(&mut cache.evict(part));
                    keep = false;
                }
            }
            // Read again together with the insert.
            keep &= registry.dir_epoch.load(Ordering::SeqCst) == epoch;
            if let (Ok(Some(h)), true) = (&found, keep) {
                if cache.dirs.len() >= self.dir_cache_capacity && !cache.dirs.contains_key(dir) {
                    evicted.append(&mut cache.evict("/"));
                }
                let id = way.last().and_then(|(_, id)| *id);
                let replaced = cache.dirs.insert(dir.to_string(), (h.clone(), id));
                evicted.extend(replaced.map(|(h, _)| h));
            }
            evicted
        };
        drop(evicted);
        match found? {
            Some(h) => Ok(h),
            None => self.lookup_dir(op, dir),
        }
    }

    /// One `dfs_ostat` on a cached directory handle: true when the entry it
    /// was looked up from still exists with the same object ID (libdfs
    /// compares the OID, `common.c` `entry_stat`, in 2.6 and 2.8) and is a
    /// directory. A directory removed (and maybe recreated) by another mount
    /// or process fails this check. A change further up the path is not
    /// noticed: libdfs opens the directory above by its object ID.
    fn handle_valid(&self, op: &Op<'_>, h: &DirHandle) -> bool {
        let mut st = sys::zeroed_stat();
        // SAFETY: live handle under the gate; out-pointer to a local.
        let rc = unsafe { op.backend().dfs_ostat(op.dfs(), h.obj.0, &mut st) };
        rc == 0 && st.st_mode & sys::S_IFMT == sys::S_IFDIR
    }

    /// Directory handle for `dir`, to list it. A handle from the cache, other
    /// than the one of the root, is checked with [`Mount::handle_valid`] and
    /// looked up again when it is outdated.
    pub(crate) fn dir_handle_checked(&self, op: &Op<'_>, dir: &str) -> Result<Arc<DirHandle>> {
        let (h, cached) = self.dir_handle(op, dir)?;
        if !cached || dir == "/" || self.handle_valid(op, &h) {
            return Ok(h);
        }
        drop(h);
        self.evict(dir);
        self.new_dir_handle(op, dir)
    }

    /// Drop cache entries at or below `dir`.
    pub(crate) fn evict(&self, dir: &str) {
        let removed = {
            let mut cache = self.dir_cache.lock().unwrap_or_else(|e| e.into_inner());
            cache.evict(dir)
        };
        drop(removed);
    }

    /// Run `f(parent_obj, name)` for the normalised non-root `path`, with the
    /// parent directory handle from the cache. For calls that change nothing;
    /// the others use [`Mount::parent_now`].
    ///
    /// An `ENOENT` or `ESTALE` from a call that used a cached parent triggers
    /// the check of [`Mount::handle_valid`]: a valid parent means the error
    /// stands (an ordinary "not found"); an outdated one is evicted and the
    /// call is made once more with a fresh lookup.
    pub(crate) fn with_parent<T>(
        &self,
        op: &Op<'_>,
        path: &str,
        f: impl Fn(*mut dfs_obj_t, &CStr) -> Result<T>,
    ) -> Result<T> {
        let (parent, name) = parent_and_name(path)?;
        let ask = || {
            if parent == "/" {
                return f(std::ptr::null_mut(), &name);
            }
            let (h, cached) = self.dir_handle(op, parent)?;
            match f(h.obj.0, &name) {
                Err(e)
                    if cached
                        && matches!(e.raw_os_error(), Some(libc::ENOENT) | Some(libc::ESTALE)) =>
                {
                    if self.handle_valid(op, &h) {
                        return Err(e);
                    }
                    drop(h);
                    self.evict(parent);
                    f(self.new_dir_handle(op, parent)?.obj.0, &name)
                }
                r => r,
            }
        };
        let answer = ask();
        if matches!(&answer, Err(e) if e.raw_os_error() == Some(libc::ENOENT)) {
            // Nothing is there now, so no directory either.
            self.evict(path);
        }
        answer
    }

    /// The parent directory (`None`: the root) of the normalised non-root
    /// `path`, and the name in it, for a call that changes something.
    ///
    /// The directory is looked up from the root every time. What another
    /// client has replaced or moved before the call began, anywhere on the
    /// path, is so seen by it: a cached handle would lead the change to a
    /// directory that has another name now, or none. The caller does all its
    /// requests with this one directory.
    pub(crate) fn parent_now(
        &self,
        op: &Op<'_>,
        path: &str,
    ) -> Result<(Option<Arc<DirHandle>>, CString)> {
        let (parent, name) = parent_and_name(path)?;
        let dir = match parent {
            "/" => None,
            _ => Some(self.new_dir_handle(op, parent)?),
        };
        Ok((dir, name))
    }
}

/// Directory handles by their paths, with the object ids.
type Dirs = HashMap<String, (Arc<DirHandle>, Option<ObjectId>)>;

/// The directory cache of a mount.
#[derive(Default)]
struct DirCache {
    dirs: Dirs,
    /// The lookups that are under way, each with its path, and whether the
    /// cache may keep what it finds.
    lookups: HashMap<u64, (String, bool)>,
    next_lookup: u64,
}

impl DirCache {
    /// Note that `dir` is being looked up.
    fn begin(&mut self, dir: &str) -> u64 {
        let id = self.next_lookup;
        self.next_lookup += 1;
        self.lookups.insert(id, (dir.to_string(), true));
        id
    }

    /// End a lookup; `false` when an eviction has overtaken it. What it has
    /// found can be from the time before that.
    fn end(&mut self, id: u64) -> bool {
        self.lookups.remove(&id).is_some_and(|(_, keep)| keep)
    }

    /// Take out the entries at or below `dir`, for the caller to drop after the
    /// lock is released. What a lookup under way finds there does not come in
    /// either: with the entries goes the knowledge that it is outdated.
    fn evict(&mut self, dir: &str) -> Vec<Arc<DirHandle>> {
        for (path, keep) in self.lookups.values_mut() {
            *keep &= !path::is_at_or_below(path, dir);
        }
        let keys: Vec<String> = self
            .dirs
            .keys()
            .filter(|k| path::is_at_or_below(k, dir))
            .cloned()
            .collect();
        let removed = keys.into_iter().filter_map(|k| self.dirs.remove(&k));
        removed.map(|(h, _)| h).collect()
    }
}

/// The path of the parent directory of the normalised `path`, and the name.
fn parent_and_name(path: &str) -> Result<(&str, CString)> {
    let (parent, name) = path::split_parent(path)
        .ok_or(Error::InvalidArgument("the container root has no parent"))?;
    Ok((parent, cstring(name)?))
}

/// The pointer by which libdfs takes a parent directory: NULL for the root.
pub(crate) fn parent_ptr(dir: Option<&Arc<DirHandle>>) -> *mut dfs_obj_t {
    dir.map_or(std::ptr::null_mut(), |d| d.obj.0)
}

/// Take `mount` out of the list of `cont`, keeping the order of the others,
/// and raise the list generation in the same hold of the list lock. Returns
/// the entry, for the caller to drop after the lock is released.
pub(crate) fn remove_listed(cont: &ContConn, mount: &Mount) -> Option<Arc<Mount>> {
    let mut list = cont.mounts.lock().unwrap_or_else(|e| e.into_inner());
    let i = list.iter().position(|m| std::ptr::eq(&**m, mount));
    cont.mounts_gen.fetch_add(1, Ordering::SeqCst);
    i.map(|i| list.remove(i))
}

pub(crate) fn cstring(s: &str) -> Result<CString> {
    CString::new(s).map_err(|_| Error::InvalidPath {
        path: s.to_string(),
        reason: "contains a NUL byte",
    })
}

// ---------------------------------------------------------------------------
// Mounting

/// Attempts of `dfs_mount` while it reports `ENOENT`: container creation and
/// superblock creation are not atomic, so libdfs's own `dfs_connect` retries
/// (`src/client/dfs/mnt.c`, 7 attempts with a sleep of 10^b microseconds).
const MOUNT_ATTEMPTS: u32 = 7;

/// `dfs_mount` with `flags`, retried while it reports `ENOENT`.
fn mount_with_flags(cont: &Arc<ContConn>, flags: i32) -> std::result::Result<*mut dfs_t, i32> {
    let mut rc = 0;
    for attempt in 0..MOUNT_ATTEMPTS {
        if attempt > 0 {
            std::thread::sleep(Duration::from_micros(10u64.pow(attempt - 1)));
        }
        let mut raw: *mut dfs_t = std::ptr::null_mut();
        // SAFETY: live pool and container handles (the Arc holds both
        // leases); out-pointer to a local.
        rc = unsafe { cont.backend.dfs_mount(cont.poh, cont.coh, flags, &mut raw) };
        if rc == 0 {
            return Ok(raw);
        }
        if rc != libc::ENOENT {
            break;
        }
    }
    Err(rc)
}

/// `dfs_mount` on a container connection in the requested mode. Returns the
/// mount and the flags of the call that succeeded.
///
/// The first flags are retried while libdfs reports `ENOENT`. With
/// [`Consistency::Auto`], an `EPERM` for them is followed by one call with
/// the balanced flag added; the result of that call stands.
fn mount_raw(
    cont: &Arc<ContConn>,
    access: Access,
    mode: Consistency,
) -> std::result::Result<(*mut dfs_t, i32), i32> {
    let balanced = |flags: i32| flags | sys::DFS_BALANCED;
    let first = match mode {
        Consistency::Balanced => balanced(access.open_flags()),
        Consistency::Auto | Consistency::Relaxed => access.open_flags(),
    };
    match mount_with_flags(cont, first) {
        Ok(raw) => Ok((raw, first)),
        Err(libc::EPERM) if mode == Consistency::Auto => {
            let second = balanced(first);
            let mut raw: *mut dfs_t = std::ptr::null_mut();
            // SAFETY: as in mount_with_flags.
            let rc = unsafe { cont.backend.dfs_mount(cont.poh, cont.coh, second, &mut raw) };
            if rc == 0 {
                Ok((raw, second))
            } else {
                Err(rc)
            }
        }
        Err(rc) => Err(rc),
    }
}

/// `d_getenv_bool` of libgurt applied to the bytes of a variable: the
/// variable turns a flag off only when `strtoll(value, &end, 10)` reads the
/// whole value, at least one digit, without a range error, and gives 0. An
/// unset variable keeps `flag`.
pub(crate) fn apply_bool_variable(flag: bool, value: Option<&[u8]>) -> bool {
    let Some(value) = value else {
        return flag;
    };
    // strtoll skips leading white space of the C locale and takes one sign.
    let rest = match value
        .iter()
        .position(|b| !matches!(b, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r'))
    {
        Some(i) => &value[i..],
        None => return true,
    };
    let digits = match rest.first() {
        Some(b'+') | Some(b'-') => &rest[1..],
        _ => rest,
    };
    // Any other digit makes the number non-zero (or out of range); any
    // other byte ends the number before the end of the value.
    digits.is_empty() || !digits.iter().all(|b| *b == b'0')
}

/// The bytes of `DFS_USE_DTX` as libdfs saw them at the mount.
fn dtx_variable(backend: &dyn Raw) -> Option<Vec<u8>> {
    #[cfg(all(test, feature = "mock"))]
    if let Some(v) = backend.test_variable("DFS_USE_DTX") {
        return v;
    }
    let _ = backend;
    use std::os::unix::ffi::OsStringExt;
    std::env::var_os("DFS_USE_DTX").map(|v| v.into_vec())
}

/// The mode libdfs chose at `dfs_mount` (`mnt.c`): a container created
/// balanced always uses DTX; one created relaxed uses it when the mount
/// flags had the balanced bit, and `DFS_USE_DTX`, when set, replaces that
/// answer.
fn effective_mode(created: u32, flags: i32, variable: Option<&[u8]>) -> EffectiveConsistency {
    let balanced = sys::DFS_BALANCED as u32;
    let dtx = if created & balanced != 0 {
        true
    } else {
        apply_bool_variable(flags & sys::DFS_BALANCED != 0, variable)
    };
    if dtx {
        EffectiveConsistency::Dtx
    } else {
        EffectiveConsistency::NoDtx
    }
}

/// The mode a fresh mount runs in. libdfs is asked only when the answer
/// depends on how the container was created, that is with the balanced flag
/// while `DFS_USE_DTX` turns DTX off: `dfs_query` of DAOS 2.8 can end the
/// process while the pool misses targets. `Unknown` when that query is absent
/// or fails; the mount is usable either way.
fn query_effective(backend: &dyn Raw, raw: *mut dfs_t, flags: i32) -> EffectiveConsistency {
    // Read first: libdfs read the variable inside `dfs_mount`.
    let variable = dtx_variable(backend);
    let variable = variable.as_deref();
    // Without the balanced flag libdfs mounts only a container created
    // relaxed. With the flag both kinds run with DTX, unless the variable
    // turns it off, which counts for a container created relaxed.
    let asked = flags & sys::DFS_BALANCED != 0;
    if !asked || apply_bool_variable(true, variable) {
        return effective_mode(0, flags, variable);
    }
    let mut attr = sys::dfs_attr_t::zeroed();
    // SAFETY: a mount that `dfs_mount` just returned and nothing else uses
    // yet; out-pointer to a local of the layout libdfs writes.
    match unsafe { crate::sys::api::opt::dfs_query(backend, raw, &mut attr) } {
        Ok(0) => effective_mode(attr.da_mode, flags, variable),
        Ok(_) | Err(_) => EffectiveConsistency::Unknown,
    }
}

/// Options of [`Container::mount_dfs_with`](crate::Container::mount_dfs_with).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct MountOptions {
    /// Number of cached directory handles; default 1024, 0 disables the
    /// cache (see [`ConnectOptions::dir_cache_capacity`]).
    pub dir_cache_capacity: usize,
    /// Consistency mode asked of libdfs; default [`Consistency::Auto`].
    pub consistency: Consistency,
}

impl Default for MountOptions {
    fn default() -> Self {
        MountOptions {
            dir_cache_capacity: DEFAULT_DIR_CACHE_CAPACITY,
            consistency: Consistency::Auto,
        }
    }
}

impl MountOptions {
    /// Default options (1024 cached directory handles,
    /// [`Consistency::Auto`]).
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the directory handle cache capacity (0 disables it), see
    /// [`dir_cache_capacity`](ConnectOptions::dir_cache_capacity).
    pub fn dir_cache_capacity(mut self, n: usize) -> Self {
        self.dir_cache_capacity = n;
        self
    }

    /// Set the consistency mode asked of libdfs.
    pub fn consistency(mut self, mode: Consistency) -> Self {
        self.consistency = mode;
        self
    }
}

/// The shared mount for the options' key: pool connection, container
/// connection, then `dfs_mount` (each shared through the registry).
///
/// Opens existing containers only. A container that cannot be mounted (not
/// a POSIX container) gives the `dfs_mount` error; the connections opened
/// for this call are closed again when their leases drop.
pub(crate) fn mount(
    registry: &Registry,
    backend: Arc<dyn Raw>,
    opts: &ConnectOptions,
) -> Result<Arc<MountRef>> {
    opts.validate()?;
    let sys = opts.sys_name.as_deref();
    let access = if opts.read_only {
        Access::ReadOnly
    } else {
        Access::ReadWrite
    };
    let sys_key = crate::conn::system_key(sys);
    let req = registry.request()?;
    // Check the system rule before any connection is opened.
    registry.acquire::<MountRef>(
        &req,
        Key::Mount(
            opts.pool.clone(),
            opts.container.clone(),
            access,
            opts.consistency,
        ),
        &sys_key,
        None,
        |r| {
            let key = (
                opts.pool.clone(),
                opts.container.clone(),
                access,
                opts.consistency,
            );
            r.mounts.get(&key).and_then(Weak::upgrade)
        },
        |m| m.reusable(),
        suspect_below,
        || {
            #[cfg(all(test, feature = "mock"))]
            registry.hook("BeforeNestedLookup", &());
            let attempt = || {
                let cont = registry.container_for(
                    &req,
                    &backend,
                    &opts.pool,
                    &opts.container,
                    sys,
                    access,
                )?;
                let stamp = Stamp::fresh()?;
                new_mount(
                    cont,
                    opts.sys_name.clone(),
                    opts.dir_cache_capacity,
                    opts.consistency,
                    stamp,
                )
            };
            match attempt() {
                // The shared container connection was closed by another
                // view while this call used it: connect again once.
                Err(Error::Closed) => attempt(),
                r => r,
            }
        },
        |_, _| {},
        store_mount,
    )
}

/// The shared mount on an existing container connection.
#[cfg(all(test, feature = "mock"))]
pub(crate) fn mount_on(
    cont: &Arc<ContConn>,
    sys_name: Option<String>,
    options: &MountOptions,
) -> Result<Arc<MountRef>> {
    let req = cont.backend.registry().request()?;
    mount_on_for(&req, cont, sys_name, options)
}

/// [`mount_on`] for a request.
pub(crate) fn mount_on_for(
    req: &Request,
    cont: &Arc<ContConn>,
    sys_name: Option<String>,
    options: &MountOptions,
) -> Result<Arc<MountRef>> {
    let registry = cont.backend.registry();
    let sys_key = crate::conn::system_key(sys_name.as_deref());
    let key = (
        cont.pool_name.clone(),
        cont.name.clone(),
        cont.access,
        options.consistency,
    );
    // A container whose chain is retired gets no new mount; a marked one
    // is probed first.
    registry.acquire::<MountRef>(
        req,
        Key::Mount(key.0.clone(), key.1.clone(), key.2, key.3),
        &sys_key,
        Some(Parent::Cont(cont)),
        |r| r.mounts.get(&key).and_then(Weak::upgrade),
        // A live mount of another connection under the same key is not
        // shared: the mount made here, if any, is this connection's own.
        |m| Ok(m.reusable()? && std::ptr::eq(m.made_on.as_ptr(), Arc::as_ptr(cont))),
        suspect_below,
        || {
            if !cont.usable()? {
                return Err(Error::Closed);
            }
            let stamp = Stamp::fresh()?;
            new_mount(
                cont.clone(),
                sys_name.clone(),
                options.dir_cache_capacity,
                options.consistency,
                stamp,
            )
        },
        |_, _| {},
        store_mount,
    )
}

/// The lowest marked level below a cached mount: its container or its
/// pool, reached through the connection it was made on. Called under the
/// registry lock.
fn suspect_below(m: &Arc<MountRef>) -> Option<Link> {
    m.made_on.upgrade().map(Link::below_mount)
}

/// Publish a new mount, unless its chain is retired: such a mount works
/// and is returned, but is not shared.
fn store_mount(r: &mut crate::conn::RegistryInner, m: &Arc<MountRef>) {
    if m.chain_retired() || m.native.chain_leaving() {
        return;
    }
    r.mounts.retain(|_, w| w.strong_count() > 0);
    r.mounts.insert(
        (m.pool.clone(), m.container.clone(), m.access(), m.requested),
        Arc::downgrade(m),
    );
}

/// A new mount on `cont`, listed on the connection before the container
/// pass is released, so a container close that waits for that pass finds
/// it.
fn new_mount(
    cont: Arc<ContConn>,
    sys_name: Option<String>,
    dir_cache_capacity: usize,
    requested: Consistency,
    stamp: Stamp,
) -> Result<Arc<MountRef>> {
    let access = cont.access;
    let pass = match cont.enter() {
        // A container close is waiting: wait for its outcome. After a
        // `Busy` the container is open again; after a close this is
        // `Closed` again.
        Err(Error::Closed) if !cont.gate.is_closed() => {
            cont.gate.wait_closers();
            cont.enter()?
        }
        r => r?,
    };
    // A connection that can never be closed gets no new mount. Checked once:
    // the retries of `dfs_mount` belong to this one attempt.
    if let Some(e) = cont.standing_error() {
        return Err(e);
    }
    let (raw, flags) = mount_raw(&cont, access, requested)
        .map_err(|rc| Error::dfs("dfs_mount", rc, cont.target()))?;
    let effective = query_effective(cont.backend.as_ref(), raw, flags);
    let m = Arc::new_cyclic(|view| MountRef {
        core: Arc::new(Mount {
            backend: cont.backend.clone(),
            raw: DfsPtr(raw),
            pool: cont.pool_name.clone(),
            container: cont.name.clone(),
            sys_name,
            read_only: access == Access::ReadOnly,
            requested,
            effective,
            stamp,
            gate: Gate::new(),
            handles: Mutex::new(HashMap::new()),
            next_slot: AtomicU64::new(1),
            dir_cache: Mutex::default(),
            dir_cache_capacity,
            seen_epoch: AtomicU64::new(cont.backend.registry().dir_epoch.load(Ordering::SeqCst)),
            state: AtomicU64::new(state::pack(state::MOUNTED, 0)),
            view: view.clone(),
            cont: Mutex::new(Some(cont.clone())),
            made_on: Arc::downgrade(&cont),
            generation: crate::conn::next_generation(),
            retired: std::sync::atomic::AtomicBool::new(false),
            native: Arc::clone(&cont.native),
            gauges: Arc::clone(&cont.gauges),
        }),
    });
    cont.native.mounts.fetch_add(1, Ordering::SeqCst);
    crate::stats::Gauges::up(&cont.gauges.open_mounts);
    {
        let mut list = cont.mounts.lock().unwrap_or_else(|e| e.into_inner());
        list.push(Arc::clone(&m.core));
        cont.mounts_gen.fetch_add(1, Ordering::SeqCst);
    }
    // Released only now: a container close waits for this pass, so it
    // finds the mount in its list.
    drop(pass);
    Ok(m)
}

// ---------------------------------------------------------------------------
// Dfs

/// A connected DFS mount. Cheap to clone; all clones share one `dfs_t`.
///
/// `Dfs` is `Send + Sync`; all calls are blocking. From async code, call it
/// inside `spawn_blocking`, or read and write files through an event queue
/// (feature `eq`).
///
/// # Changes by other clients during a call
///
/// A call sends several requests to the servers. It finds the directory of its
/// path, often looks at the entry, and then changes the entry by its name in this
/// directory. DTX holds the steps of one request together, not those of a call.
/// When another client changes the same names in between, the call can act on
/// what was there before or on what has come there since, and still return `Ok`.
///
/// So while a call creates, writes, removes or moves something, other clients
/// must not
///
/// - move, remove or replace the directories and the links of its paths,
/// - move, remove or replace the entry itself, or put anything else under its
///   name; for a move this is true of both names, also when the new one is free,
/// - change anything below a directory that is removed or moved.
///
/// This holds for a call of another client that began earlier as well: once it
/// has found a directory it goes on there, also when the directory has been
/// removed or replaced since.
///
/// An open [`File`] stays with its file. What is written through it after the
/// file was removed or replaced can end up where no path leads to it, without an
/// error. So the last write through every handle must have ended before a file
/// is removed or replaced.
///
/// Otherwise data can be lost without an error:
///
/// - A new file or directory goes into a directory that was removed or replaced.
///   No path leads to it.
/// - What is written goes to a file that was removed or replaced.
/// - A removal or a move takes away what has the name by then. This can be a
///   directory with everything in it.
/// - A file that is moved while another client removes it without DTX is empty
///   under its new name.
///
/// A move with DTX can also go on for ever when another client puts an entry under
/// the new name, and nothing had this name before.
///
/// Some changes need turns also when their names differ, because an engine of DAOS can
/// end: moves with DTX into a new directory; all moves and removals, also without DTX, in a
/// directory of an erasure-code class or of one with several groups of shards; and every
/// change of a directory while the servers move its shards, or while one is missing in
/// an erasure-code class. [`rename`](Dfs::rename) tells more about this, "Moves and other
/// clients".
///
/// The crate notices some of these changes, and the call then begins again or
/// fails. It cannot notice all of them. [`rename`](Dfs::rename),
/// [`remove_file`](Dfs::remove_file) and
/// [`remove_dir_all`](Dfs::remove_dir_all) say more about their cases, and
/// [`File::read_at`] about reading a file that changes.
///
/// An error can also come after the change is complete, for example when a handle
/// cannot be released. Look at what the names lead to before you repeat a call
/// that changes something.
///
/// ```no_run
/// # fn main() -> Result<(), daos::Error> {
/// unsafe { daos::init(&daos::InitOptions::default())? };
/// let dfs = daos::Dfs::connect("tank", "data")?;
/// dfs.create_dir("/daos-example")?; // fails when the name is taken
/// dfs.write("/daos-example/hello.txt", b"hello")?;
/// let mut buf = [0u8; 5];
/// let file = dfs.open("/daos-example/hello.txt")?;
/// file.read_exact_at(&mut buf, 0)?;
/// file.close()?;
/// for entry in dfs.read_dir("/daos-example")? {
///     println!("{}", entry?.path());
/// }
/// dfs.remove_file("/daos-example/hello.txt")?;
/// dfs.remove_dir("/daos-example")?;
/// dfs.close(std::time::Duration::from_secs(10))?;
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct Dfs {
    pub(crate) mount: Arc<MountRef>,
}

impl fmt::Debug for Dfs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Dfs")
            .field("pool", &self.mount.pool)
            .field("container", &self.mount.container)
            .field("sys_name", &self.mount.sys_name)
            .field("read_only", &self.mount.read_only)
            .finish()
    }
}

/// Mode bits of new directories.
const DIR_MODE: u32 = 0o755;

impl Dfs {
    /// Connect read-write to the default system.
    ///
    /// Requires a completed [`init`](crate::init); otherwise
    /// [`Error::NotInitialized`].
    pub fn connect(pool: &str, container: &str) -> Result<Dfs> {
        // Before the options allocate: in a child made with a raw `clone` a
        // lock of the allocator may be held for ever.
        crate::runtime::runtime()?;
        Self::connect_with(&ConnectOptions::new(pool, container))
    }

    /// Connect with options.
    ///
    /// Connects to the pool, opens the existing container and mounts it with
    /// `dfs_mount`. Pool and container connections are shared through a
    /// process-wide registry keyed by the strings given and the access mode;
    /// a second connect with the same pool, container, access mode and
    /// [`Consistency`] request returns the live mount (with that mount's
    /// settings). A read-only and a read-write mount of the same container
    /// use separate pool and container handles. Two consistency requests on
    /// one container are two mounts on the same container handle.
    ///
    /// The first successful connect of the process fixes the system name
    /// (`None` and `"daos_server"`, the DAOS default, are the same); another
    /// system returns [`Error::Conflict`].
    ///
    /// With the default [`Consistency::Auto`] a container created in the
    /// balanced mode is mounted too: libdfs refuses the first `dfs_mount`
    /// with `EPERM`, and one more call adds the balanced flag.
    ///
    /// The container must exist and be a POSIX container. Errors:
    /// [`Error::Daos`] with `op` `"daos_pool_connect"` or
    /// `"daos_cont_open"` (for example `DER_NONEXIST`, for which
    /// [`Error::is_not_found`] is true), or [`Error::Dfs`] with `op`
    /// `"dfs_mount"`.
    ///
    /// A live mount keeps referring to the container it opened, even when
    /// another process renames it or destroys it and creates a new one under
    /// the same label.
    ///
    /// The live mount of the key is returned if there is one. Else, when the
    /// container connection is kept open for good (see
    /// [`Container::close`](crate::Container::close)), the error that keeps
    /// it open is returned and no mount is made. That check is made once,
    /// before `dfs_mount`; its retries on `ENOENT` are part of the same
    /// attempt.
    pub fn connect_with(options: &ConnectOptions) -> Result<Dfs> {
        let rt = crate::runtime::runtime()?;
        let mount = mount(rt.backend.registry(), rt.backend.clone(), options)?;
        Ok(Dfs { mount })
    }

    /// Connect to an in-memory backend (feature `mock`). Uses pool `"mock"`
    /// and container `"mock"`. Needs no [`init`](crate::init).
    #[cfg(feature = "mock")]
    pub fn connect_mock(backend: Arc<crate::mock::MemDfs>) -> Result<Dfs> {
        // As in `connect`.
        let backend = backend.of_this_process()?;
        Self::connect_mock_with(backend, &ConnectOptions::new("mock", "mock"))
    }

    /// Connect to an in-memory backend with options (feature `mock`). The
    /// registry rules apply per backend.
    #[cfg(feature = "mock")]
    pub fn connect_mock_with(
        backend: Arc<crate::mock::MemDfs>,
        options: &ConnectOptions,
    ) -> Result<Dfs> {
        let backend = backend.of_this_process()?;
        backend.ensure_init()?;
        let raw: Arc<dyn Raw> = backend.clone();
        let mount = mount(backend.registry(), raw, options)?;
        Ok(Dfs { mount })
    }

    /// Pool label or UUID as given.
    pub fn pool(&self) -> &str {
        &self.mount.pool
    }
    /// Container label or UUID as given.
    pub fn container(&self) -> &str {
        &self.mount.container
    }
    /// System name as given.
    pub fn sys_name(&self) -> Option<&str> {
        self.mount.sys_name.as_deref()
    }
    /// True for a read-only mount.
    pub fn is_read_only(&self) -> bool {
        self.mount.read_only
    }

    /// The consistency mode this mount was asked for
    /// ([`ConnectOptions::consistency`], [`MountOptions::consistency`]).
    /// Works on a closed mount.
    pub fn requested_consistency(&self) -> Consistency {
        self.mount.requested
    }

    /// Whether libdfs runs the namespace changes of this mount that touch
    /// several objects, a move or a removal, in a distributed transaction.
    /// Files and directories are created without one on every mount.
    ///
    /// Derived once, right after `dfs_mount`, from the mode the container was
    /// created with, the flags of the mount and the environment variable
    /// `DFS_USE_DTX` as libdfs reads it; it never changes afterwards. Works
    /// on a closed mount.
    ///
    /// [`EffectiveConsistency::Unknown`] only when the mount was made with
    /// the balanced flag, the variable turns DTX off and `dfs_query`, which
    /// then has to tell how the container was created, is absent or failed.
    /// Otherwise a container created balanced always gives
    /// [`EffectiveConsistency::Dtx`]. On a container created relaxed,
    /// `DFS_USE_DTX` overrides the request when it is set: a value that the C
    /// function `strtoll` reads completely as the number 0 (`0`, `+0`, `00`,
    /// with leading white space) turns DTX off, any other value, also an empty
    /// one, `false` or `0` followed by a space, turns it on. So a
    /// [`Consistency::Balanced`] request can give
    /// [`EffectiveConsistency::NoDtx`], and code that needs atomic changes
    /// checks this value, not the request.
    ///
    /// The derivation relies on `dfs_mount` refusing a container created
    /// balanced when the balanced flag is missing, as DAOS 2.6.0 to 2.6.5,
    /// 2.8.0 and 2.8.1 do. A later DAOS release accepts such a mount and runs
    /// it with DTX (DAOS-20070). [`Consistency::Auto`] and
    /// [`Consistency::Relaxed`] then give [`EffectiveConsistency::NoDtx`] for
    /// it, and calls that need DTX are refused although it is there; ask for
    /// [`Consistency::Balanced`] to use them.
    pub fn effective_consistency(&self) -> EffectiveConsistency {
        self.mount.effective
    }

    /// The container connection this mount uses: the same handle, as a new
    /// [`Container`](crate::Container) view. [`Error::Closed`] after
    /// [`Dfs::close`].
    ///
    /// Objects created through it in a POSIX container are invisible to DFS
    /// (and may be reported or removed by a DFS consistency check); see
    /// [`Container`](crate::Container).
    pub fn container_handle(&self) -> Result<crate::Container> {
        Ok(crate::Container::from_conn(self.mount.container_conn()?))
    }

    /// The pool connection this mount uses, as a new
    /// [`Pool`](crate::Pool) view. [`Error::Closed`] after [`Dfs::close`].
    pub fn pool_handle(&self) -> Result<crate::Pool> {
        Ok(crate::Pool::from_conn(self.mount.container_conn()?.pool()?))
    }

    // -- files -------------------------------------------------------------

    /// Open an existing file read-only.
    pub fn open(&self, path: &str) -> Result<File> {
        self.open_with(path, OpenOptions::new().read(true))
    }

    /// Create or truncate a file, opened read-write, mode 0644. The parent
    /// directory must exist.
    pub fn create(&self, path: &str) -> Result<File> {
        self.open_with(
            path,
            OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true),
        )
    }

    /// Open with explicit options.
    pub fn open_with(&self, path: &str, options: &OpenOptions) -> Result<File> {
        self.mount.stamp.check()?;
        File::open(&self.mount, path, options)
    }

    /// Streaming writer: create or truncate, parents created. For a new
    /// file with an object class or chunk size of its own, open it with
    /// [`Dfs::open_with`] and write through the [`File`].
    pub fn writer(&self, path: &str) -> Result<Writer> {
        let f = self.open_with(
            path,
            OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .create_parents(true),
        )?;
        Ok(Writer::new(f))
    }

    // -- whole-object helpers ------------------------------------------------

    /// Read a whole file: open it, ask for its size, read that many bytes. A
    /// file that shrinks after its size was asked gives [`Error::ShortRead`].
    /// One that is truncated, or replaced by a [`rename`](Dfs::rename), between
    /// the open and that moment is read as the shorter file it is then, which
    /// can be an empty `Vec`. When that or a removal happens during the read,
    /// parts of the file can come back as zeros ([`File::read_at`]).
    pub fn read(&self, path: &str) -> Result<Vec<u8>> {
        let f = self.open(path)?;
        let size = f.size()?;
        let len = usize::try_from(size)
            .map_err(|_| Error::InvalidArgument("file larger than the address space"))?;
        let mut buf = vec![0u8; len];
        f.read_exact_at(&mut buf, 0)?;
        f.close()?;
        Ok(buf)
    }

    /// Read up to `buf.len()` bytes at `offset` into `buf`; returns the count.
    pub fn read_range_into(&self, path: &str, offset: u64, buf: &mut [u8]) -> Result<usize> {
        let f = self.open(path)?;
        let n = f.read_at(buf, offset)?;
        f.close()?;
        Ok(n)
    }

    /// Create or truncate `path` (parents created) and write `data`. A new
    /// file gets the object class and chunk size its directory or the
    /// container gives it; [`Dfs::write_with`] chooses them.
    ///
    /// An existing file is truncated before the write: after an error it can
    /// be empty, or hold a part of `data` or of the old content, for example
    /// when the pool has no space for the data (`ENOSPC`). In a pool without
    /// free space for metadata the call fails before it truncates, with the
    /// limits given at [`OpenOptions::truncate`]. To keep the old content until
    /// the new one is complete, publish the file with a
    /// [`rename`](Dfs::rename). Do the same instead of writing over a file of
    /// an erasure-code class on DAOS 2.6.4, see [`File::set_len`].
    pub fn write(&self, path: &str, data: &[u8]) -> Result<()> {
        let f = self.open_with(
            path,
            OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .create_parents(true),
        )?;
        f.write_all_at(data, 0)?;
        f.close()
    }

    // -- metadata ------------------------------------------------------------

    /// Metadata of `path` (`dfs_stat`).
    pub fn metadata(&self, path: &str) -> Result<Metadata> {
        self.mount.stamp.check()?;
        let p = path::normalize(path)?;
        let op = self.mount.enter()?;
        let mut st = sys::zeroed_stat();
        let stp: *mut sys::stat_t = &mut st;
        if p == "/" {
            // SAFETY: NULL parent and NULL name address the container root.
            let rc = unsafe {
                op.backend()
                    .dfs_stat(op.dfs(), std::ptr::null_mut(), std::ptr::null(), stp)
            };
            if rc != 0 {
                return Err(Error::dfs("dfs_stat", rc, p));
            }
        } else {
            self.mount.with_parent(&op, &p, |parent, name| {
                // SAFETY: parent is NULL (root) or a live handle under the
                // gate; name is NUL-terminated; stp points to a local.
                let rc = unsafe { op.backend().dfs_stat(op.dfs(), parent, name.as_ptr(), stp) };
                if rc != 0 {
                    return Err(Error::dfs("dfs_stat", rc, p.as_str()));
                }
                Ok(())
            })?;
        }
        Ok(Metadata::from_stat(&st))
    }

    /// The type of the entry at `path`, without its size or times: one
    /// `dfs_lookup_rel` on the parent directory that does not follow a
    /// symbolic link in the last component, so a link is
    /// [`FileType::Symlink`] also when its target is missing. Cheaper than
    /// [`Dfs::metadata`] for files, whose size is a query of its own. The
    /// container root is [`FileType::Dir`].
    ///
    /// [`Error::MissingSymbol`] when the loaded libdfs has no
    /// `dfs_lookup_rel`.
    pub fn file_type(&self, path: &str) -> Result<FileType> {
        self.mount.stamp.check()?;
        let p = path::normalize(path)?;
        let op = self.mount.enter()?;
        if p == "/" {
            return Ok(FileType::Dir);
        }
        self.mount
            .with_parent(&op, &p, |parent, name| entry_type(&op, parent, name, &p))
    }

    /// As [`Dfs::file_type`], or `None` when the path does not exist
    /// (`ENOENT`, `ENOTDIR`).
    pub fn try_file_type(&self, path: &str) -> Result<Option<FileType>> {
        match self.file_type(path) {
            Ok(t) => Ok(Some(t)),
            Err(e)
                if matches!(e.raw_os_error(), Some(libc::ENOENT) | Some(libc::ENOTDIR))
                    && is_dfs(&e) =>
            {
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    /// Metadata, or `None` when the path does not exist (`ENOENT`, `ENOTDIR`).
    pub fn try_metadata(&self, path: &str) -> Result<Option<Metadata>> {
        match self.metadata(path) {
            Ok(m) => Ok(Some(m)),
            Err(e)
                if matches!(e.raw_os_error(), Some(libc::ENOENT) | Some(libc::ENOTDIR))
                    && is_dfs(&e) =>
            {
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    /// True when `path` exists.
    pub fn exists(&self, path: &str) -> Result<bool> {
        Ok(self.try_metadata(path)?.is_some())
    }

    // -- directories -----------------------------------------------------------

    /// Create a directory (mode 0755). The parent must exist; an existing
    /// entry is `EEXIST`, or `ENOSPC` in a pool without free space for
    /// metadata (see [`OpenOptions::create_new`]). On a writable mount the crate
    /// looks for the entry before it calls `dfs_mkdir`, which does not see every
    /// existing name (see "Names that a replace leaves" at
    /// [`rename`](Dfs::rename)). On a read-only mount `/` is `EEXIST`, and any
    /// other path whose parent was found is `EPERM`, whether there is an entry or
    /// not.
    pub fn create_dir(&self, path: &str) -> Result<()> {
        self.mount.stamp.check()?;
        let p = path::normalize(path)?;
        if p == "/" {
            return Err(Error::dfs("dfs_mkdir", libc::EEXIST, p));
        }
        let op = self.mount.enter()?;
        self.mkdir_one(&op, &p, sys::OC_UNKNOWN, true)
    }

    /// `dfs_mkdir` of `p` with object class `class` (0: inherited). An existing
    /// name is `EEXIST`; with `ask_for_space` it is `ENOSPC` when there would
    /// be no space to create it again.
    pub(crate) fn mkdir_one(
        &self,
        op: &Op<'_>,
        p: &str,
        class: u32,
        ask_for_space: bool,
    ) -> Result<()> {
        let (dir, name) = self.mount.parent_now(op, p)?;
        self.mkdir_in(op, parent_ptr(dir.as_ref()), &name, p, class, ask_for_space)
    }

    /// As [`Dfs::mkdir_one`], for the entry `name` of `parent`.
    fn mkdir_in(
        &self,
        op: &Op<'_>,
        parent: *mut dfs_obj_t,
        name: &CStr,
        p: &str,
        class: u32,
        ask_for_space: bool,
    ) -> Result<()> {
        // `dfs_mkdir` does not see every existing name, see
        // `remove::entry_exists`. A read-only mount is left to libdfs.
        if !self.mount.read_only && remove::entry_exists(&self.mount, op, parent, name, p)? {
            if ask_for_space {
                space::for_entry(&self.mount, op, parent, name, "dfs_mkdir", p)?;
            }
            return Err(Error::dfs("dfs_mkdir", libc::EEXIST, p));
        }
        // SAFETY: parent NULL or live under the gate; NUL-terminated name.
        let rc = unsafe {
            op.backend().dfs_mkdir(
                op.dfs(),
                parent,
                name.as_ptr(),
                sys::S_IFDIR | DIR_MODE,
                class,
            )
        };
        if rc != 0 {
            return Err(Error::dfs("dfs_mkdir", rc, p));
        }
        Ok(())
    }

    /// Create a directory and all missing parents. An existing directory is
    /// success; an existing non-directory is an error as in
    /// [`create_dir`](Dfs::create_dir). Tolerates concurrent creators, also when
    /// they use up the space of the pool. The path is resolved again for each
    /// directory that is missing. On a read-only mount only `/` is success. Any
    /// other path is `EPERM`, unless the lookup of a parent fails with another
    /// error than `ENOENT`.
    pub fn create_dir_all(&self, path: &str) -> Result<()> {
        self.mount.stamp.check()?;
        let p = path::normalize(path)?;
        if p == "/" {
            return Ok(());
        }
        let op = self.mount.enter()?;
        self.mkdir_all(&op, &p)
    }

    pub(crate) fn mkdir_all(&self, op: &Op<'_>, p: &str) -> Result<()> {
        // Walk up to the first directory whose parent exists, then come back
        // down. Only the lookup of the parent tells that it is missing, not
        // an `ENOENT` for the entry itself.
        let mut missing: Vec<&str> = Vec::new();
        let mut cur = p;
        let mut found = loop {
            match self.mount.parent_now(op, cur) {
                Err(e) if e.raw_os_error() == Some(libc::ENOENT) => {
                    missing.push(cur);
                    // Not the root, which is not looked up as a parent.
                    (cur, _) = path::split_parent(cur).expect("non-root path");
                }
                r => break r?,
            }
        };
        loop {
            let (dir, name) = &found;
            self.make_or_find_dir(op, parent_ptr(dir.as_ref()), name, cur)?;
            let Some(next) = missing.pop() else {
                return Ok(());
            };
            cur = next;
            found = self.mount.parent_now(op, cur)?;
        }
    }

    /// Create the directory `name` of `parent`, or find it there. Another kind
    /// of entry is an error as in [`Dfs::create_dir`].
    fn make_or_find_dir(
        &self,
        op: &Op<'_>,
        parent: *mut dfs_obj_t,
        name: &CStr,
        p: &str,
    ) -> Result<()> {
        let look = || remove::entry_kind(&self.mount, op, parent, name, p);
        let is_full = |e: &Error| e.raw_os_error() == Some(libc::ENOSPC);
        let (full, released) = match self.mkdir_in(op, parent, name, p, sys::OC_UNKNOWN, false) {
            Err(e) if e.raw_os_error() == Some(libc::EEXIST) => {
                let (kind, released) = look()?;
                if kind == FileType::Dir {
                    return released;
                }
                match space::for_entry(&self.mount, op, parent, name, "dfs_mkdir", p) {
                    Ok(()) => return Err(e),
                    Err(f) if is_full(&f.error) => {
                        let full = Error::dfs("dfs_mkdir", libc::ENOSPC, p);
                        (full, released.and(f.passed_over()))
                    }
                    Err(f) => return Err(f.error),
                }
            }
            Err(e) if is_full(&e) => (e, Ok(())),
            r => return r,
        };
        // The servers look for free space before the name. Another client may
        // have just made the directory with the last of it.
        match look() {
            Ok((FileType::Dir, last)) => released.and(last),
            _ => Err(full),
        }
    }

    /// Iterate over the names in a directory. DFS does not store the type
    /// next to the name: [`ReadDir::file_type_of`] and [`Dfs::file_type`] ask
    /// for it, and [`Dfs::read_dir_plus`] lists with all metadata.
    ///
    /// On a directory of an erasure-code class libdaos can return a name
    /// more than once. If the names do not change meanwhile and the listing
    /// completes without an error, every name is returned. Collect into a
    /// set when repeats matter.
    pub fn read_dir(&self, path: &str) -> Result<ReadDir> {
        self.mount.stamp.check()?;
        let p = path::normalize(path)?;
        let op = self.mount.enter()?;
        let h = self.mount.dir_handle_checked(&op, &p)?;
        drop(op);
        Ok(ReadDir::new(self.mount.clone(), h, p))
    }

    /// Iterate over the entries of a directory with the metadata of each
    /// (`dfs_readdirplus`): one call to libdfs per 128 entries instead of
    /// one [`metadata`](Dfs::metadata) call per entry. Inside libdfs each
    /// entry still costs a lookup, and a file one size query. How much this
    /// saves depends on the system: in one measurement on DAOS 2.8.1 with
    /// three engines, 300 entries took 0.6 times as long as with one
    /// `metadata` call each. In another with 20,000 entries both took the
    /// same time, [`ReadDir::file_type_of`] half of it, and the names alone
    /// less than a hundredth.
    ///
    /// Symbolic links in `path` are followed by the crate, also in the last
    /// component and with absolute values in any directory. When the last
    /// component of `path` is missing the error is `ENOENT`, and when the
    /// path leads to another kind of entry `ENOTDIR`, both with `op`
    /// `"read_dir_plus"`. A component before the last that is missing is
    /// `ENOENT` with `op` `"dfs_lookup_rel"`.
    ///
    /// [`Error::Unsupported`] for a directory whose own object class is an
    /// erasure-code class, with a library older than DAOS 2.6.4.
    /// [`Error::MissingSymbol`] when the loaded libdfs has no
    /// `dfs_readdirplus` or `dfs_obj2id`.
    ///
    /// On a directory of an erasure-code class libdaos can return a name
    /// more than once. If the names do not change meanwhile and the listing
    /// completes without an error, every name is returned. Collect into a
    /// set when repeats matter.
    pub fn read_dir_plus(&self, path: &str) -> Result<ReadDirPlus> {
        self.mount.stamp.check()?;
        let p = path::normalize(path)?;
        let op = self.mount.enter()?;
        if let Some(e) = op.backend().lacks("dfs_readdirplus") {
            return Err(e);
        }
        let mut walk = walk::Walk::resolve(&self.mount, &op, &p, true, "read_dir_plus")?;
        let h = self.mount.adopt_dir(walk.take_dir("read_dir_plus", &p)?);
        walk.finish()?;
        if walk::object_id(&op, h.obj, &p)?.is_erasure_coded()
            && !op.backend().line().offers_ec_listing()
        {
            return Err(Error::Unsupported {
                what: "a listing with metadata of a directory of an erasure-code class on this \
                       DAOS release",
            });
        }
        drop(op);
        Ok(ReadDirPlus::new(self.mount.clone(), h, p))
    }

    // -- lifetime ------------------------------------------------------------------

    /// Stop accepting operations (new ones get [`Error::Closed`] from the
    /// moment `close` starts), wait up to `timeout` for running ones, release
    /// every open handle of this mount (also those held by [`File`],
    /// [`Writer`] and [`ReadDir`] values), `dfs_umount`, and give up the
    /// mount's container connection: when nothing else uses it, the
    /// container is closed and then the pool disconnected. Idempotent: this
    /// returns `Ok` when the mount is closed already, or when its unmount was
    /// started elsewhere by the time this call takes the mount gate.
    ///
    /// Affects every clone of this `Dfs`. Later operations that need the
    /// closed handles return [`Error::Closed`] (a [`ReadDir`] or
    /// [`ReadDirPlus`] may first return entries it had already read, and
    /// [`File::read_at`] and [`File::write_all_at`] with an empty buffer
    /// return `Ok`); a later [`Dfs::connect`] creates a new mount. DAOS itself
    /// stays initialised.
    ///
    /// [`Error::Busy`] when operations still run after `timeout`, or when
    /// another close of the mount (also a container close) still holds the
    /// mount gate at the deadline, while it waits or while it unmounts; this
    /// call then released and unmounted nothing. When that other close was
    /// unmounting, the mount is closed already and this call still returns
    /// `Busy`. Otherwise this call leaves the mount connected; new calls are
    /// accepted again only if the mount is still open after the last
    /// waiting close of it has returned.
    ///
    /// A failed `dfs_umount` is never tried again: the mount is then closed
    /// for its users and its files are released, but the container
    /// connection stays open for the rest of the process and makes no new
    /// mount (see [`Container::close`](crate::Container::close)).
    ///
    /// On an inherited handle `close` returns [`Error::Forked`] before any
    /// DAOS call when the process check at entry fails. It also returns that
    /// error when, during cleanup, the mount held the last reference of its
    /// container connection (or that one the last reference of its pool
    /// connection) and this process cannot be confirmed as the one that
    /// opened it: the native release of that handle is skipped, and the
    /// unmount or container close already done is not undone. A failed
    /// `dfs_umount` is returned before any other error (the container is then
    /// left open). After a successful unmount, when several cleanup steps
    /// fail, the error returned is the first of: a `dfs_release` error, then
    /// the error of the container release (this one or a `daos_cont_close`
    /// error), then that of the pool release.
    pub fn close(&self, timeout: Duration) -> Result<()> {
        self.mount.close(timeout)
    }

    /// The generation of this mount: a number given to every mount, pool
    /// connection and container connection when it is made, never reused
    /// in the process. Clones share it; a connect that returns the shared
    /// mount returns it too.
    pub fn generation(&self) -> u64 {
        self.mount.generation
    }

    /// True when this mount, its container connection or its pool
    /// connection was retired (see [`Dfs::retire`]).
    pub fn is_retired(&self) -> bool {
        self.mount.chain_retired()
    }

    /// Stop sharing this mount: later connects of the same key make a new
    /// mount (a higher [`generation`](Dfs::generation)) instead of returning
    /// this one. This mount keeps working as long as its handles do, and is
    /// unmounted as before (by [`Dfs::close`], a container close or the drop
    /// of its last user). Retiring is never undone; a second call does
    /// nothing, and so does a call in a fork child. The container and pool
    /// connections are not retired.
    pub fn retire(&self) {
        self.mount.retire();
    }

    /// Probe the container connection of this mount and, when needed, its
    /// pool connection; see [`Container::probe`](crate::Container::probe).
    /// A result other than [`Health::Ok`](crate::Health::Ok) retires this
    /// mount with the connection it names. DFS errors themselves never
    /// mark a connection: they cannot tell a forgotten handle from other
    /// causes. [`Error::Closed`] after the mount was unmounted, without a
    /// query.
    pub fn probe(&self) -> Result<crate::Health> {
        // Before any lock: this may be a fork child.
        self.mount.stamp.check_cold()?;
        let cont = self.mount.container_conn()?;
        ContConn::probe(&cont)
    }

    /// True after a successful [`Dfs::close`], and always in a fork child.
    pub fn is_closed(&self) -> bool {
        self.mount.is_closed()
    }
}

/// The type of the entry `name` of `parent` (NULL: the root directory): one
/// `dfs_lookup_rel` that does not follow a link, without a stat buffer, and
/// the release of the handle it returns.
pub(crate) fn entry_type(
    op: &Op<'_>,
    parent: *mut dfs_obj_t,
    name: &CStr,
    path: &str,
) -> Result<FileType> {
    let mut obj: *mut dfs_obj_t = std::ptr::null_mut();
    let mut mode: sys::mode_t = 0;
    // SAFETY: parent is NULL (root) or a live handle under the gate; the
    // name is NUL-terminated; out-pointers to locals; stbuf may be NULL.
    let rc = unsafe {
        sys::api::opt::dfs_lookup_rel(
            op.backend(),
            op.dfs(),
            parent,
            name.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW,
            &mut obj,
            &mut mode,
            std::ptr::null_mut(),
        )
    }?;
    if rc != 0 {
        return Err(Error::dfs("dfs_lookup_rel", rc, path));
    }
    // SAFETY: the handle the lookup just returned, known to nothing else.
    let rc = unsafe { op.backend().dfs_release(obj) };
    if rc != 0 {
        return Err(Error::dfs("dfs_release", rc, path));
    }
    Ok(FileType::from_mode(mode))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Expect {
    File,
    Dir,
    Any,
}

fn is_dfs(e: &Error) -> bool {
    matches!(e, Error::Dfs { .. })
}

// Dfs, File, Writer, ReadDir and ReadDirPlus are Send and Sync (crate
// docs, "Threads").
const _: () = {
    const fn send_sync<T: Send + Sync>() {}
    send_sync::<Dfs>();
    send_sync::<File>();
    send_sync::<Writer>();
    send_sync::<ReadDir>();
    send_sync::<ReadDirPlus>();
};

#[cfg(all(test, feature = "mock"))]
mod tests {
    use super::*;
    use crate::fork::testing::{
        count_raw_pid_reads, force_plain, rerun_alone, with_raw_pid_after, with_raw_pid_once_after,
    };
    use crate::mock::MemDfs;

    /// Plain mode first, then the backend, then its init, then a container
    /// connection of the registry.
    fn plain_container() -> (Arc<MemDfs>, Arc<dyn Raw>, Arc<ContConn>) {
        force_plain();
        let mem = Arc::new(MemDfs::new());
        mem.ensure_init().unwrap();
        let backend: Arc<dyn Raw> = mem.clone();
        let registry = backend.registry();
        let p = registry
            .pool(&backend, "p", None, Access::ReadWrite)
            .unwrap();
        let c = registry.container_on(&p, "c").unwrap();
        (mem, backend, c)
    }

    fn is_forked<T>(r: &Result<T>) -> bool {
        matches!(r, Err(Error::Forked { .. }))
    }

    /// A lookup that filters with a boolean mounts a second time.
    #[test]
    fn failed_pid_read_keeps_the_cached_mount() {
        if rerun_alone("dfs::tests::failed_pid_read_keeps_the_cached_mount") {
            return;
        }
        let (mem, backend, c) = plain_container();
        let options = MountOptions::default();
        let m1 = mount_on(&c, None, &options).unwrap();
        assert_eq!(mem.calls("dfs_mount"), 1);

        let call = || mount_on(&c, None, &options);
        let mut hit = None;
        let n = count_raw_pid_reads(|| hit = Some(call()));
        assert!(n >= 1);
        assert!(Arc::ptr_eq(&hit.unwrap().unwrap(), &m1));
        let r = with_raw_pid_once_after(n - 1, -1, call);
        assert!(is_forked(&r), "{:?}", r.err());
        assert_eq!(mem.calls("dfs_mount"), 1);
        assert!(Arc::ptr_eq(&call().unwrap(), &m1));
        assert_eq!(mem.calls("dfs_mount"), 1);

        let opts = ConnectOptions::new("p", "c");
        let call = || mount(backend.registry(), backend.clone(), &opts);
        let mut hit = None;
        let n = count_raw_pid_reads(|| hit = Some(call()));
        assert!(n >= 1);
        assert!(Arc::ptr_eq(&hit.unwrap().unwrap(), &m1));
        let r = with_raw_pid_once_after(n - 1, -1, call);
        assert!(is_forked(&r), "{:?}", r.err());
        assert_eq!(mem.calls("dfs_mount"), 1);
        assert!(Arc::ptr_eq(&call().unwrap(), &m1));
        assert_eq!(mem.calls("dfs_mount"), 1);
    }

    /// A `live()` that asks the stamp twice takes a failed second read for
    /// "closed" and goes on to mount again.
    #[test]
    fn cached_mount_is_found_with_one_pid_read() {
        if rerun_alone("dfs::tests::cached_mount_is_found_with_one_pid_read") {
            return;
        }
        let (mem, _, c) = plain_container();
        let options = MountOptions::default();
        let m1 = mount_on(&c, None, &options).unwrap();
        let mut r = None;
        let n = count_raw_pid_reads(|| {
            // One healthy read, every later read fails.
            r = Some(with_raw_pid_after(1, -1, || mount_on(&c, None, &options)));
        });
        assert!(Arc::ptr_eq(&r.unwrap().unwrap(), &m1));
        assert_eq!(mem.calls("dfs_mount"), 1);
        assert_eq!(n, 1);
    }
}

/// Unmounts, directory handles and new mounts on a connection.
#[cfg(all(test, feature = "mock"))]
mod mount_tests {
    use super::*;
    use crate::conn::support::*;
    use crate::cont::{Container, ContainerOptions};
    use crate::fork::testing::{rerun_alone, with_pid_fault_at};
    use crate::gate::testing;
    use crate::mock::MemDfs;
    use crate::tx::TxMode;
    use std::cell::RefCell;

    const T1: Duration = Duration::from_secs(1);

    /// A mount whose last handle is held by a lease only.
    fn leased(dfs: Dfs) -> crate::gate::Lease<MountRef> {
        let pass = dfs.mount.gate().enter(false).unwrap();
        let lease = crate::gate::Lease::new(&dfs.mount, &pass).unwrap();
        drop(pass);
        drop(dfs);
        lease
    }

    #[test]
    fn file_close_with_a_use_defers_the_release() {
        for by_drop in [false, true] {
            testing::clear();
            let mem = Arc::new(MemDfs::new());
            let dfs = Dfs::connect_mock(mem.clone()).unwrap();
            let file = dfs.create("/f").unwrap();
            let u = file.begin_use().unwrap();
            if by_drop {
                drop(file);
            } else {
                file.close().unwrap();
            }
            assert_eq!(mem.calls("dfs_release"), 0);
            assert_eq!(mem.stats().deferred_pending, 0);
            let pause = mem.pause_next("dfs_release");
            drop(u);
            assert!(pause.wait_entered(LIMIT));
            assert_eq!(pause.thread_name().as_deref(), Some("daos-helper"));
            pause.release();
            assert!(settled(&mem));
            assert_eq!(mem.calls("dfs_release"), 1);
            assert_eq!(mem.stats().deferred_release_errors, 0);
            drop(dfs);
            assert_eq!(mem.calls("dfs_release"), 1);
            assert_eq!(mem.calls("dfs_umount"), 1);
            assert_eq!(mem.open_objects(), 0);
        }
    }

    #[test]
    fn deferred_release_error_is_counted() {
        testing::clear();
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        let file = dfs.create("/f").unwrap();
        let u = file.begin_use().unwrap();
        file.close().unwrap();
        mem.fail_next("dfs_release", libc::EIO);
        drop(u);
        assert!(settled(&mem));
        assert_eq!(mem.calls("dfs_release"), 1);
        assert_eq!(mem.stats().deferred_release_errors, 1);
        dfs.close(T1).unwrap();
        assert_eq!(mem.calls("dfs_release"), 1);
    }

    #[test]
    fn unmount_takes_a_deferred_slot_under_the_same_rule() {
        testing::clear();
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        let file = dfs.create("/f").unwrap();
        let u = file.begin_use().unwrap();
        file.close().unwrap();
        let helper = mem.registry().helper(mem.stamp()).unwrap();
        let held = helper.hold_queue_elsewhere();
        // The end of the use lists the release, then waits for the queue.
        let ender = std::thread::spawn(move || drop(u));
        let end = std::time::Instant::now() + LIMIT;
        while mem.stats().deferred_pending != 1 {
            assert!(std::time::Instant::now() < end);
            std::thread::sleep(Duration::from_millis(1));
        }
        mem.fail_next("dfs_release", libc::EIO);
        dfs.close(T1).unwrap();
        assert_eq!(mem.stats().deferred_release_errors, 1);
        assert_eq!(mem.calls("dfs_release"), 1);
        assert_eq!(mem.calls("dfs_umount"), 1);
        drop(held);
        ender.join().unwrap();
        assert!(settled(&mem));
        assert_eq!(mem.calls("dfs_release"), 1);
        drop(dfs);

        // A slot that is not deferred: its failure is the error of the
        // close, and nothing is counted.
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        let _file = dfs.create("/g").unwrap();
        mem.fail_next("dfs_release", libc::EIO);
        match dfs.close(T1) {
            Err(Error::Dfs {
                op: "dfs_release",
                errno,
                ..
            }) => assert_eq!(errno, libc::EIO),
            other => panic!("{other:?}"),
        }
        assert_eq!(mem.stats().deferred_release_errors, 1);
        assert_eq!(mem.calls("dfs_release"), 2);
    }

    #[test]
    fn closing_slot_admits_no_new_use() {
        for with_use in [false, true] {
            testing::clear();
            let mem = Arc::new(MemDfs::new());
            let dfs = Dfs::connect_mock(mem.clone()).unwrap();
            let file = dfs.create("/f").unwrap();
            let entry = file.entry();
            let number = file.slot_number();
            let u = with_use.then(|| file.begin_use().unwrap());
            file.close().unwrap();
            assert!(entry
                .begin_use(Arc::downgrade(&dfs.mount), number, mem.stamp())
                .is_none());
            assert_eq!(mem.calls("dfs_release"), u64::from(!with_use));
            drop(u);
            assert!(settled(&mem));
            assert_eq!(mem.calls("dfs_release"), 1);
            assert!(dfs.mount.slot_numbers().is_empty());
        }
    }

    #[test]
    fn last_mount_handle_goes_to_the_helper() {
        testing::clear();
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        let file = dfs.create("/f").unwrap();
        let core = dfs.mount.core();
        let lease = leased(dfs);
        drop(file);
        assert_eq!(core.gate().leases(), 1);
        assert_eq!(mem.calls("dfs_umount"), 0);
        let pause = mem.pause_next("dfs_umount");
        hand_off(lease.into_owner());
        assert!(pause.wait_entered(LIMIT));
        assert_eq!(core.gate().leases(), 0);
        assert_eq!(pause.thread_name().as_deref(), Some("daos-helper"));
        pause.release();
        assert!(settled(&mem));
        assert_eq!(mem.calls("dfs_umount"), 1);
        assert_eq!(mem.stats().open.mounts, 0);
    }

    /// A deferred release on a mount of `c` and the last handle of another
    /// mount of `c`, both listed after two failed starts of the helper.
    /// Returns the mount with the release and its handle.
    fn two_refused(mem: &Arc<MemDfs>, c: &Container) -> Dfs {
        mem.registry().helper_fails.store(2, Ordering::SeqCst);
        let a = c.mount_dfs().unwrap();
        let file = a.create("/a").unwrap();
        let u = file.begin_use().unwrap();
        file.close().unwrap();
        drop(u);
        let b = c
            .mount_dfs_with(&MountOptions::new().consistency(Consistency::Relaxed))
            .unwrap();
        hand_off(leased(b).into_owner());
        assert_eq!(mem.registry().helper_fails.load(Ordering::SeqCst), 0);
        a
    }

    #[test]
    fn refused_work_stays_listed_and_is_tried_again() {
        testing::clear();
        let mem = Arc::new(MemDfs::new());
        let c = Container::open_mock(mem.clone(), &ContainerOptions::new("p", "c")).unwrap();
        let a = two_refused(&mem, &c);
        assert_eq!(mem.calls("dfs_release"), 0);
        assert_eq!(mem.calls("dfs_umount"), 0);
        assert_eq!(mem.stats().deferred_pending, 2);
        assert_eq!(work_listed(&mem), ["release", "unmount"]);
        // The next item starts the helper, which runs all three.
        let file = a.create("/b").unwrap();
        let u = file.begin_use().unwrap();
        file.close().unwrap();
        drop(u);
        assert!(settled(&mem));
        assert!(work_listed(&mem).is_empty());
        assert_eq!(mem.calls("dfs_release"), 2);
        assert_eq!(mem.calls("dfs_umount"), 1);
        let me = std::thread::current().id();
        for l in mem.log() {
            if l.op == "dfs_release" || l.op == "dfs_umount" {
                assert_ne!(l.thread, me, "{l:?}");
            }
        }
        drop(a);
        drop(c);

        // Listed work that a close of the container got to first.
        testing::clear();
        let mem = Arc::new(MemDfs::new());
        let c = Container::open_mock(mem.clone(), &ContainerOptions::new("p", "c")).unwrap();
        let a = two_refused(&mem, &c);
        c.close(T1).unwrap();
        assert_eq!(mem.calls("dfs_release"), 1);
        assert_eq!(mem.calls("dfs_umount"), 2);
        let calls = mem.calls_total();
        mem.registry().ask(mem.stamp());
        assert!(settled(&mem));
        assert!(work_listed(&mem).is_empty());
        assert_eq!(mem.calls_total(), calls);
        drop(a);
        assert_eq!(mem.calls_total(), calls);
    }

    #[test]
    fn directory_release_holds_off_the_unmount() {
        testing::clear();
        let mem = Arc::new(MemDfs::new());
        let options = ConnectOptions::new("mock", "mock").dir_cache_capacity(0);
        let dfs = Dfs::connect_mock_with(mem.clone(), &options).unwrap();
        dfs.create_dir("/d").unwrap();
        let rd = dfs.read_dir("/d").unwrap();
        let pause = mem.pause_next("dfs_release");
        let a = std::thread::spawn(move || drop(rd));
        assert!(pause.wait_entered(LIMIT));
        std::thread::spawn(move || drop(dfs)).join().unwrap();
        assert_eq!(mem.calls("dfs_umount"), 0);
        assert_eq!(mem.calls("daos_cont_close"), 0);
        pause.release();
        a.join().unwrap();
        assert_eq!(mem.calls("dfs_umount"), 1);
        assert_eq!(mem.calls("daos_cont_close"), 1);
        assert_eq!(mem.open_objects(), 0);
    }

    #[test]
    fn replaced_cache_entry_is_dropped_outside_the_cache_lock() {
        testing::clear();
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        dfs.create_dir("/z").unwrap();
        dfs.create_dir("/d").unwrap();
        // Caches /z.
        assert!(!dfs.exists("/z/x").unwrap());
        let first = mem.pause_also("dfs_lookup_rel");
        let second = mem.pause_also("dfs_lookup_rel");
        let look = |dfs: &Dfs| {
            let dfs = dfs.clone();
            std::thread::spawn(move || dfs.exists("/d/x").unwrap())
        };
        let t1 = look(&dfs);
        let t2 = look(&dfs);
        assert!(first.wait_entered(LIMIT));
        assert!(second.wait_entered(LIMIT));
        // Both missed the cache. The first inserts and its caller drops
        // its handle.
        let (inserter, replacer, t_ins, t_rep) = if first.thread() == Some(t1.thread().id()) {
            (first, second, t1, t2)
        } else {
            (first, second, t2, t1)
        };
        inserter.release();
        assert!(!t_ins.join().unwrap());
        // The second replaces it; the release of the replaced handle stops
        // inside dfs_release.
        let release = mem.pause_next("dfs_release");
        replacer.release();
        assert!(release.wait_entered(LIMIT));
        let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
        let d = dfs.clone();
        let other = std::thread::spawn(move || done_tx.send(d.exists("/z/x").unwrap()).unwrap());
        let found = done_rx
            .recv_timeout(LIMIT)
            .expect("the cache lock was held");
        assert!(!found);
        other.join().unwrap();
        release.release();
        assert!(!t_rep.join().unwrap());
    }

    #[test]
    fn winner_alone_removes_its_list_entry() {
        if rerun_alone("dfs::mount_tests::winner_alone_removes_its_list_entry") {
            return;
        }
        // The container close of a mount whose last user is gone.
        let f = fixture_plain();
        let dfs = f.mount();
        let m = core(&dfs);
        drop(dfs);
        f.cont.close(T1).unwrap();
        assert!(listed(f.conn()).is_empty());
        assert_eq!(Arc::strong_count(&m), 1);

        // The winner of a close is stopped after it stored the end.
        let f = fixture();
        let dfs = f.mount();
        let m = core(&dfs);
        let (at_tx, at_rx) = signal();
        let (go_tx, go_rx) = signal();
        let winner = std::thread::spawn(move || {
            testing::set("AfterUnmountedStore", None, move |_| {
                at_tx.send(()).unwrap();
                wait(&go_rx);
            });
            dfs.close(T1)
        });
        wait(&at_rx);
        let cont = f.cont.clone();
        std::thread::spawn(move || cont.close(T1))
            .join()
            .unwrap()
            .unwrap();
        assert_eq!(f.calls("daos_cont_close"), 1);
        let still = listed(f.conn());
        assert_eq!(still.len(), 1);
        assert!(Arc::ptr_eq(&still[0], &m));
        drop(still);
        go_tx.send(()).unwrap();
        winner.join().unwrap().unwrap();
        assert!(listed(f.conn()).is_empty());

        // The mount holds the last container reference and the release
        // finds the process unconfirmed.
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        let r = with_pid_fault_at("cont_release", || dfs.close(T1));
        assert!(matches!(r, Err(Error::Forked { .. })), "{r:?}");

        // The removal keeps the order of the others.
        let f = fixture();
        let mut cores = Vec::new();
        for _ in 0..4 {
            let d = f.mount();
            cores.push(core(&d));
            d.close(T1).unwrap();
        }
        *f.conn().mounts.lock().unwrap() = cores.clone();
        let gen = f.conn().mounts_gen.load(Ordering::SeqCst);
        let removed = remove_listed(f.conn(), &cores[1]).unwrap();
        assert!(Arc::ptr_eq(&removed, &cores[1]));
        let left = listed(f.conn());
        let expected = [&cores[0], &cores[2], &cores[3]];
        assert_eq!(left.len(), 3);
        for (l, e) in left.iter().zip(expected) {
            assert!(Arc::ptr_eq(l, e));
        }
        assert_eq!(f.conn().mounts_gen.load(Ordering::SeqCst), gen + 1);
        f.conn().mounts.lock().unwrap().clear();
    }

    #[test]
    fn standing_connection_reuses_a_live_mount_and_makes_no_new_one() {
        let shared = |f: &Fixture, b: &Dfs| {
            let mounts = f.calls("dfs_mount");
            let x = f.cont.mount_dfs().unwrap();
            let y = Dfs::connect_mock(f.mem.clone()).unwrap();
            assert!(Arc::ptr_eq(&x.mount, &b.mount));
            assert!(Arc::ptr_eq(&y.mount, &b.mount));
            assert_eq!(f.calls("dfs_mount"), mounts);
        };
        let refused = |f: &Fixture, check: &dyn Fn(&Result<Dfs>)| {
            let mounts = f.calls("dfs_mount");
            check(&f.cont.mount_dfs());
            check(&Dfs::connect_mock(f.mem.clone()));
            assert_eq!(f.calls("dfs_mount"), mounts);
        };
        let eio = |r: &Result<Dfs>| assert_eq!(umount_errno(r), libc::EIO);
        let tx_fault = |r: &Result<Dfs>| match r {
            Err(Error::Daos {
                op: "daos_tx_close",
                ..
            }) => {}
            other => panic!("{other:?}"),
        };
        let fail_tx = |f: &Fixture| {
            let tx = f.cont.tx(TxMode::ReadWrite).unwrap();
            f.mem.fail_next("daos_tx_close", -1012);
            assert!(tx.close().is_err());
        };

        // A failed mount and a live one.
        let f = fixture();
        let parked = f.park_failing_drop(f.mount(), libc::EIO);
        let b = f.mount();
        parked.finish();
        shared(&f, &b);
        drop(b);
        refused(&f, &eio);

        // A transaction fault and a live mount.
        let f = fixture();
        let b = f.mount();
        fail_tx(&f);
        shared(&f, &b);
        drop(b);
        refused(&f, &tx_fault);

        // A transaction fault only.
        let f = fixture();
        fail_tx(&f);
        refused(&f, &tx_fault);

        // A mount admitted before the error appeared retries on ENOENT.
        let f = fixture();
        let parked = f.park_failing_drop(f.mount(), libc::EIO);
        let mounts = f.calls("dfs_mount");
        let pause = f.mem.pause_failing("dfs_mount", libc::ENOENT);
        let cont = f.cont.clone();
        let t = std::thread::spawn(move || cont.mount_dfs());
        assert!(pause.wait_entered(LIMIT));
        parked.finish();
        pause.release();
        let made = t.join().unwrap().unwrap();
        assert_eq!(f.calls("dfs_mount"), mounts + 2);
        drop(made);

        // A mount read as being unmounted fails, and then a transaction
        // close fails: the unmount error came first at every instant.
        let f = fixture();
        let parked = RefCell::new(Some(f.park_failing_drop(f.mount(), libc::EIO)));
        let (open_tx, open_rx) = signal();
        let (close_tx, close_rx) = signal();
        let (closed_tx, closed_rx) = signal();
        let cont = f.cont.clone();
        let worker = std::thread::spawn(move || {
            let tx = cont.tx(TxMode::ReadWrite).unwrap();
            open_tx.send(()).unwrap();
            wait(&close_rx);
            assert!(tx.close().is_err());
            closed_tx.send(()).unwrap();
        });
        wait(&open_rx);
        let mem = f.mem.clone();
        testing::set("AfterStateRead", Some(0), move |_| {
            parked.borrow_mut().take().unwrap().finish();
            mem.fail_next("daos_tx_close", -1012);
            close_tx.send(()).unwrap();
            wait(&closed_rx);
        });
        let mounts = f.calls("dfs_mount");
        let r = f.cont.mount_dfs();
        testing::clear();
        assert_eq!(umount_errno(&r), libc::EIO);
        assert_eq!(f.calls("dfs_mount"), mounts);
        worker.join().unwrap();
        refused(&f, &eio);
    }

    #[test]
    fn closing_connection_gets_no_mount_of_a_newer_one() {
        let f = fixture();
        let pause = f.mem.pause_next("daos_cont_close");
        let a = f.cont.clone();
        let closer = std::thread::spawn(move || a.close(T1));
        assert!(pause.wait_entered(LIMIT));
        // The pool lease of the closing connection is still held.
        assert!(f.conn().pool().is_ok());
        let options = ContainerOptions::new("mock", "mock");
        let b = Container::open_mock(f.mem.clone(), &options).unwrap();
        assert!(!Arc::ptr_eq(&b.conn, f.conn()));
        let newer = b.mount_dfs().unwrap();
        let mounts = f.calls("dfs_mount");
        let r = f.cont.mount_dfs();
        assert!(matches!(r, Err(Error::Closed)), "{r:?}");
        assert_eq!(f.calls("dfs_mount"), mounts);
        pause.release();
        closer.join().unwrap().unwrap();
        // The newer connection keeps its mount.
        assert!(Arc::ptr_eq(&b.mount_dfs().unwrap().mount, &newer.mount));
    }

    #[test]
    fn cached_directory_dropped_by_a_container_close_enters_no_gate() {
        let f = fixture();
        let b = f.mount();
        b.create_dir("/d").unwrap();
        // Caches /d; the cache holds the only reference of its handle.
        assert!(!b.exists("/d/x").unwrap());
        let m = core(&b);
        // Another close holds the closed mount gate exclusively while the
        // container close drops the cached handles.
        let (take_tx, take_rx) = signal();
        let (held_tx, held_rx) = signal();
        let (free_tx, free_rx) = signal();
        let holder = std::thread::spawn(move || {
            wait(&take_rx);
            let guard = m.gate().hold();
            held_tx.send(()).unwrap();
            free_rx.recv().unwrap();
            drop(guard);
        });
        let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
        let cont = f.cont.clone();
        let closer = std::thread::spawn(move || {
            testing::set("BeforeCachedDrop", None, move |_| {
                take_tx.send(()).unwrap();
                wait(&held_rx);
            });
            done_tx.send(cont.close(T1)).unwrap();
        });
        let r = done_rx.recv_timeout(LIMIT);
        let _ = free_tx.send(());
        holder.join().unwrap();
        closer.join().unwrap();
        r.expect("the cached handle waited for the mount gate")
            .unwrap();
        assert_eq!(f.calls("dfs_umount"), 1);
        assert_eq!(f.calls("daos_cont_close"), 1);
        assert_eq!(f.mem.open_objects(), 0);
        assert!(matches!(b.metadata("/d"), Err(Error::Closed)));
    }

    /// What the thread of an explicit release saw.
    #[derive(Debug)]
    enum Seen {
        /// It reached the mount gate.
        AtGate,
        /// The release returned, with the `dfs_release` calls made by then
        /// and whether the teardown had finished its unmount by then.
        Returned(Result<()>, u64, bool),
    }

    /// `Dfs::close` stops after it closed the mount gate and before its
    /// teardown released any object, and `release` (made by `open` on the
    /// mount) runs in a thread: the release waits at the gate and returns
    /// only after the teardown released the object.
    fn explicit_release_waits_for_the_teardown(
        open: impl FnOnce(&Dfs) -> Box<dyn FnOnce() -> Result<()> + Send>,
    ) {
        let f = fixture();
        let b = f.mount();
        let release = open(&b);
        let before = f.calls("dfs_release");
        let (at_tx, at_rx) = signal();
        let (go_tx, go_rx) = signal();
        // Set once the teardown stored its end, after every object of the
        // mount was released and the mount unmounted.
        let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let closer = {
            let finished = finished.clone();
            std::thread::spawn(move || {
                testing::set("MountGateClosed", None, move |_| {
                    at_tx.send(()).unwrap();
                    go_rx.recv().unwrap();
                });
                testing::set("AfterUnmountedStore", None, move |_| {
                    finished.store(true, Ordering::SeqCst);
                });
                b.close(T1)
            })
        };
        wait(&at_rx);
        let (seen_tx, seen_rx) = std::sync::mpsc::channel();
        let mem = f.mem.clone();
        let releaser = std::thread::spawn(move || {
            let at_gate = seen_tx.clone();
            testing::set("BeforeSharedLock", None, move |_| {
                at_gate.send(Seen::AtGate).unwrap();
            });
            let r = release();
            let done = finished.load(Ordering::SeqCst);
            seen_tx
                .send(Seen::Returned(r, mem.calls("dfs_release"), done))
                .unwrap();
        });
        let first = seen_rx.recv_timeout(LIMIT);
        go_tx.send(()).unwrap();
        let last = match first {
            Ok(Seen::AtGate) => seen_rx.recv_timeout(LIMIT),
            other => other,
        };
        releaser.join().unwrap();
        closer.join().unwrap().unwrap();
        match last {
            Ok(Seen::Returned(r, releases, done)) => {
                r.unwrap();
                assert!(
                    releases > before,
                    "the release returned before the teardown released the object"
                );
                assert!(
                    done,
                    "the release returned before the teardown had finished"
                );
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(f.mem.open_objects(), 0);
    }

    #[test]
    fn file_close_returns_after_the_teardown_of_a_closing_mount() {
        explicit_release_waits_for_the_teardown(|b| {
            let file = b.create("/f").unwrap();
            Box::new(move || file.close())
        });
    }

    #[test]
    fn writer_finish_returns_after_the_teardown_of_a_closing_mount() {
        explicit_release_waits_for_the_teardown(|b| {
            let mut w = b.writer("/w").unwrap();
            w.write_all(b"x").unwrap();
            Box::new(move || w.finish().map(|_| ()))
        });
    }

    #[test]
    fn dtx_variable_values() {
        for flag in [false, true] {
            assert_eq!(apply_bool_variable(flag, None), flag);
            for off in [
                "0", " 0", "+0", "-0", "00", "\t\n 0", "-000", "\x0b0", " +00",
            ] {
                assert!(!apply_bool_variable(flag, Some(off.as_bytes())), "{off:?}");
            }
            let huge = "9".repeat(30);
            for on in [
                "", " ", "0 ", "false", "0x0", "1", "-1", "+", "0.0", "0\0", "0off", &huge,
            ] {
                assert!(apply_bool_variable(flag, Some(on.as_bytes())), "{on:?}");
            }
        }
    }

    /// One mount of container "c" (created balanced or relaxed) with
    /// `DFS_USE_DTX` as given: the result, and the flags of every
    /// `dfs_mount` call.
    fn mount_once(
        created_balanced: bool,
        request: Consistency,
        variable: Option<&str>,
        prepare: impl FnOnce(&MemDfs),
    ) -> (Result<Dfs>, Vec<i32>) {
        let mem = Arc::new(MemDfs::new());
        if created_balanced {
            mem.add_balanced_container("c");
        }
        mem.set_variable("DFS_USE_DTX", variable.map(str::as_bytes));
        let cont = Container::open_mock(mem.clone(), &ContainerOptions::new("p", "c")).unwrap();
        prepare(&mem);
        let r = cont.mount_dfs_with(&MountOptions::new().consistency(request));
        (r, mem.mount_flags())
    }

    #[test]
    fn mount_flags_and_effective_mode() {
        use Consistency::{Auto, Balanced, Relaxed};
        use EffectiveConsistency::{Dtx, NoDtx};
        const RW: i32 = libc::O_RDWR;
        const BAL: i32 = RW | sys::DFS_BALANCED;
        let (rw, bal) = (RW, BAL);
        // Created balanced, request, DFS_USE_DTX, flags of the calls, result.
        type Row = (
            bool,
            Consistency,
            Option<&'static str>,
            &'static [i32],
            EffectiveConsistency,
        );
        let ok: &[Row] = &[
            (false, Auto, None, &[RW], NoDtx),
            (false, Relaxed, None, &[RW], NoDtx),
            (false, Balanced, None, &[BAL], Dtx),
            (true, Auto, None, &[RW, BAL], Dtx),
            (true, Balanced, None, &[BAL], Dtx),
            (false, Balanced, Some("0"), &[BAL], NoDtx),
            (false, Auto, Some("1"), &[RW], Dtx),
            (false, Relaxed, Some("yes"), &[RW], Dtx),
            (true, Auto, Some("0"), &[RW, BAL], Dtx),
        ];
        for (created, request, variable, flags, effective) in ok {
            let (r, seen) = mount_once(*created, *request, *variable, |_| {});
            let dfs = r.unwrap_or_else(|e| panic!("{created} {request:?} {variable:?}: {e}"));
            assert_eq!(&seen, flags, "{created} {request:?} {variable:?}");
            assert_eq!(dfs.requested_consistency(), *request);
            assert_eq!(
                dfs.effective_consistency(),
                *effective,
                "{created} {request:?} {variable:?}"
            );
            // Both answers stay after the unmount.
            dfs.close(T1).unwrap();
            assert_eq!(dfs.requested_consistency(), *request);
            assert_eq!(dfs.effective_consistency(), *effective);
        }

        let errno = |r: &Result<Dfs>| match r {
            Err(Error::Dfs {
                op: "dfs_mount",
                errno,
                ..
            }) => *errno,
            other => panic!("{other:?}"),
        };
        // A relaxed request never adds the flag.
        let (r, seen) = mount_once(true, Relaxed, None, |_| {});
        assert_eq!(errno(&r), libc::EPERM);
        assert_eq!(seen, [rw]);
        // ENOENT is retried with the same flags; the retry count belongs to
        // the first flags only.
        let (r, seen) = mount_once(false, Balanced, None, |m| {
            m.fail_nth("dfs_mount", 0, libc::ENOENT, 2)
        });
        assert_eq!(r.unwrap().effective_consistency(), Dtx);
        assert_eq!(seen, [bal, bal, bal]);
        let (r, seen) = mount_once(true, Auto, None, |m| {
            m.fail_nth("dfs_mount", 0, libc::ENOENT, 2)
        });
        assert_eq!(r.unwrap().effective_consistency(), Dtx);
        assert_eq!(seen, [rw, rw, rw, bal]);
        // Any other errno is returned at once.
        let (r, seen) = mount_once(false, Auto, None, |m| m.fail_next("dfs_mount", libc::EIO));
        assert_eq!(errno(&r), libc::EIO);
        assert_eq!(seen, [rw]);
        // The call with the flag added is made once; its errno is the
        // result.
        let (r, seen) = mount_once(true, Auto, None, |m| {
            m.fail_nth("dfs_mount", 1, libc::ENOENT, 1)
        });
        assert_eq!(errno(&r), libc::ENOENT);
        assert_eq!(seen, [rw, bal]);

        // Without an answer from dfs_query, where it is needed, the mount
        // works and its mode is not known.
        let off = Some("0");
        let (r, _) = mount_once(false, Balanced, off, |m| m.set_absent("dfs_query", true));
        let dfs = r.unwrap();
        assert_eq!(dfs.effective_consistency(), EffectiveConsistency::Unknown);
        dfs.write("/f", b"x").unwrap();
        let (r, _) = mount_once(true, Auto, off, |m| m.fail_next("dfs_query", libc::EIO));
        let dfs = r.unwrap();
        assert_eq!(dfs.effective_consistency(), EffectiveConsistency::Unknown);
        assert_eq!(
            dfs.read("/f").unwrap_err().raw_os_error(),
            Some(libc::ENOENT)
        );
    }

    /// `dfs_query` of DAOS 2.8 can end the process while the pool misses
    /// targets: a mount calls it only when its mode depends on the answer.
    #[test]
    fn mount_queries_only_when_the_mode_depends_on_it() {
        use Consistency::{Auto, Balanced, Relaxed};
        for created in [false, true] {
            for request in [Auto, Relaxed, Balanced] {
                if created && request == Relaxed {
                    continue; // libdfs refuses this mount
                }
                for variable in [None, Some("1"), Some("yes"), Some("0")] {
                    let mem = Arc::new(MemDfs::new());
                    if created {
                        mem.add_balanced_container("c");
                    }
                    mem.set_variable("DFS_USE_DTX", variable.map(str::as_bytes));
                    let options = ContainerOptions::new("p", "c");
                    let cont = Container::open_mock(mem.clone(), &options).unwrap();
                    let dfs = cont
                        .mount_dfs_with(&MountOptions::new().consistency(request))
                        .unwrap();
                    let flag = created || request == Balanced;
                    let needed = flag && variable == Some("0");
                    let case = format!("{created} {request:?} {variable:?}");
                    assert_eq!(mem.calls("dfs_query"), u64::from(needed), "{case}");
                    // The answer is the one a query gives.
                    let mode = match dfs.attributes().unwrap().consistency {
                        Balanced => sys::DFS_BALANCED as u32,
                        _ => 0,
                    };
                    let flags = *mem.mount_flags().last().unwrap();
                    assert_eq!(
                        dfs.effective_consistency(),
                        effective_mode(mode, flags, variable.map(str::as_bytes)),
                        "{case}"
                    );
                }
            }
        }
    }

    #[test]
    fn mounts_are_shared_per_requested_mode() {
        let mem = Arc::new(MemDfs::new());
        let auto = ConnectOptions::new("mock", "mock");
        let balanced = auto.clone().consistency(Consistency::Balanced);
        let a = Dfs::connect_mock_with(mem.clone(), &auto).unwrap();
        let cont = a.container_handle().unwrap();
        // The same mode gives the same mount through both constructors.
        let a2 = cont.mount_dfs().unwrap();
        assert!(Arc::ptr_eq(&a.mount, &a2.mount));
        let b = Dfs::connect_mock_with(mem.clone(), &balanced).unwrap();
        let b2 = cont
            .mount_dfs_with(&MountOptions::new().consistency(Consistency::Balanced))
            .unwrap();
        assert!(Arc::ptr_eq(&b.mount, &b2.mount));
        // Another mode is another mount on the same container handle.
        assert!(!Arc::ptr_eq(&a.mount, &b.mount));
        assert_eq!(mem.calls("dfs_mount"), 2);
        assert_eq!(mem.calls("daos_cont_open2"), 1);
        assert_ne!(a.generation(), b.generation());
        assert_eq!(a.requested_consistency(), Consistency::Auto);
        assert_eq!(a.effective_consistency(), EffectiveConsistency::NoDtx);
        assert_eq!(b.requested_consistency(), Consistency::Balanced);
        assert_eq!(b.effective_consistency(), EffectiveConsistency::Dtx);
        assert_eq!(listed(&cont.conn).len(), 2);
        assert_eq!(mem.stats().open.mounts, 2);
        // A cache hit returns the mount with the modes it was made with.
        let relaxed = auto.clone().consistency(Consistency::Relaxed);
        let c = Dfs::connect_mock_with(mem.clone(), &relaxed).unwrap();
        assert_eq!(mem.calls("dfs_mount"), 3);
        assert_eq!(c.requested_consistency(), Consistency::Relaxed);
        drop(c);
        assert_eq!(mem.calls("dfs_umount"), 1);

        // Both mounts keep the container from being destroyed.
        let pool = a.pool_handle().unwrap();
        assert!(matches!(
            pool.destroy_container("mock", true),
            Err(Error::Busy { .. })
        ));
        // One container close unmounts both.
        cont.close(T1).unwrap();
        assert_eq!(mem.calls("dfs_umount"), 3);
        assert!(a.is_closed() && b.is_closed());
        assert_eq!(mem.stats().open.mounts, 0);
        assert_eq!(b.effective_consistency(), EffectiveConsistency::Dtx);
        // A destroy holds off the mounts of every mode.
        let registry = crate::sys::api::Raw::registry(&*mem);
        let guard = registry.reserve_destroy("mock", "mock").unwrap();
        for mode in [
            Consistency::Auto,
            Consistency::Relaxed,
            Consistency::Balanced,
        ] {
            for access in [Access::ReadOnly, Access::ReadWrite] {
                let key = Key::Mount("mock".into(), "mock".into(), access, mode);
                assert!(registry.lock().pending.contains(&key), "{key:?}");
            }
        }
        drop(guard);
        assert!(registry.lock().pending.is_empty());
    }

    #[test]
    fn file_type_of_each_entry_kind() {
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        dfs.write("/d/file", b"12345").unwrap();
        dfs.create_dir("/d/dir").unwrap();
        mem.symlink(&dfs, "/d/dangling", "nowhere");
        mem.symlink(&dfs, "/d/to_file", "file");
        mem.symlink(&dfs, "/top", "/d");
        let before = (mem.objects_created(), mem.open_objects());
        let sizes = mem.calls("dfs_get_size") + mem.calls("dfs_stat") + mem.calls("dfs_ostat");
        // The creating calls above have looked up names too.
        let looked_up = mem.rel_lookups().len();

        // The root needs no call, only a live mount.
        assert_eq!(dfs.file_type("/").unwrap(), FileType::Dir);
        assert_eq!(dfs.file_type("//./").unwrap(), FileType::Dir);
        assert_eq!(mem.rel_lookups().len(), looked_up);
        for (path, want) in [
            ("/d/file", FileType::File),
            ("/d/dir", FileType::Dir),
            ("/d", FileType::Dir),
            // A link is not followed: its own type, whatever it names.
            ("/d/dangling", FileType::Symlink),
            ("/d/to_file", FileType::Symlink),
            ("/top", FileType::Symlink),
        ] {
            assert_eq!(dfs.file_type(path).unwrap(), want, "{path}");
            assert_eq!(dfs.try_file_type(path).unwrap(), Some(want), "{path}");
        }
        // Every call passed the no-follow flag and no stat buffer.
        let seen = mem.rel_lookups().split_off(looked_up);
        assert_eq!(seen.len(), 12);
        for (name, flags, no_stat) in &seen {
            assert_eq!(*flags, libc::O_RDONLY | libc::O_NOFOLLOW, "{name:?}");
            assert!(no_stat, "{name:?}");
        }
        assert_eq!(seen[0].0, b"file");
        // No size was asked for, and every handle was released.
        assert_eq!(
            mem.calls("dfs_get_size") + mem.calls("dfs_stat") + mem.calls("dfs_ostat"),
            sizes
        );
        assert_eq!(mem.open_objects(), before.1);
        assert!(mem.objects_created() > before.0);

        let errno = |r: Result<FileType>| r.unwrap_err().raw_os_error();
        // A missing leaf, a missing parent, a file used as a parent.
        assert_eq!(errno(dfs.file_type("/d/missing")), Some(libc::ENOENT));
        assert_eq!(errno(dfs.file_type("/nodir/x")), Some(libc::ENOENT));
        assert_eq!(errno(dfs.file_type("/d/file/x")), Some(libc::ENOTDIR));
        for path in ["/d/missing", "/nodir/x", "/d/file/x", "/nodir/a/b"] {
            assert_eq!(dfs.try_file_type(path).unwrap(), None, "{path}");
        }
        // Any other error is returned by both forms.
        mem.fail_next("dfs_lookup_rel", libc::EIO);
        assert_eq!(errno(dfs.file_type("/d/file")), Some(libc::EIO));
        mem.fail_next("dfs_lookup_rel", libc::EIO);
        assert!(dfs.try_file_type("/d/file").is_err());
        // A failed release is reported, with the lookup already done.
        let lookups = mem.calls("dfs_lookup_rel");
        mem.fail_next("dfs_release", libc::EIO);
        match dfs.file_type("/d/file") {
            Err(Error::Dfs {
                op: "dfs_release",
                errno: libc::EIO,
                ..
            }) => {}
            other => panic!("{other:?}"),
        }
        assert_eq!(mem.calls("dfs_lookup_rel"), lookups + 1);
        // A library without the function says which one is missing.
        mem.set_absent("dfs_lookup_rel", true);
        match dfs.file_type("/d/file") {
            Err(Error::MissingSymbol { name, .. }) => assert_eq!(name, "dfs_lookup_rel"),
            other => panic!("{other:?}"),
        }
        assert!(matches!(
            dfs.try_file_type("/d/file"),
            Err(Error::MissingSymbol { .. })
        ));
        assert_eq!(dfs.file_type("/").unwrap(), FileType::Dir);
        mem.set_absent("dfs_lookup_rel", false);
        dfs.close(T1).unwrap();
        assert!(matches!(dfs.file_type("/"), Err(Error::Closed)));
    }

    #[test]
    fn listing_entry_type_uses_the_entry_bytes() {
        use std::os::unix::ffi::OsStrExt;
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        dfs.write("/l/file", b"1").unwrap();
        dfs.create_dir("/l/dir").unwrap();
        mem.symlink(&dfs, "/l/link", "/l/file");
        // A name that is not UTF-8, made through the backend.
        {
            let raw = dfs.mount.cookie() as *mut dfs_t;
            let name = c"n\xff\xfe";
            let mut parent: *mut dfs_obj_t = std::ptr::null_mut();
            // SAFETY: a live mount of this backend, NUL-terminated strings,
            // out-pointers to locals.
            unsafe {
                assert_eq!(
                    mem.dfs_lookup(
                        raw,
                        c"/l".as_ptr(),
                        libc::O_RDWR,
                        &mut parent,
                        std::ptr::null_mut(),
                        std::ptr::null_mut(),
                    ),
                    0
                );
                assert_eq!(mem.dfs_mkdir(raw, parent, name.as_ptr(), 0o755, 0), 0);
                assert_eq!(mem.dfs_release(parent), 0);
            }
        }
        let listing = dfs.read_dir("/l").unwrap();
        let mut second = dfs.read_dir("/l").unwrap();
        let foreign = second.next().unwrap().unwrap();
        let mut listing = listing;
        let entries: Vec<DirEntry> = listing.by_ref().map(|e| e.unwrap()).collect();
        assert_eq!(entries.len(), 4);
        let mut kinds = Vec::new();
        for e in &entries {
            // A clone is the same entry of the same listing.
            let t = listing.file_type_of(&e.clone()).unwrap();
            kinds.push((e.file_name().as_bytes().to_vec(), t));
        }
        kinds.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            kinds,
            [
                (b"dir".to_vec(), FileType::Dir),
                (b"file".to_vec(), FileType::File),
                (b"link".to_vec(), FileType::Symlink),
                (b"n\xff\xfe".to_vec(), FileType::Dir),
            ]
        );
        // The lookups used the bytes of the names, not their lossy text.
        assert!(mem
            .rel_lookups()
            .iter()
            .any(|(name, _, _)| name == b"n\xff\xfe"));
        // An entry of another listing of the same directory is refused
        // before any call.
        let calls = mem.calls("dfs_lookup_rel");
        assert!(matches!(
            listing.file_type_of(&foreign),
            Err(Error::InvalidArgument(_))
        ));
        assert_eq!(mem.calls("dfs_lookup_rel"), calls);
        assert_eq!(
            second.file_type_of(&foreign).unwrap(),
            kinds_of(&foreign, &kinds)
        );
        // An entry removed after it was listed is not found.
        dfs.remove_file("/l/file").unwrap();
        let gone = entries.iter().find(|e| e.file_name() == "file").unwrap();
        assert_eq!(
            listing.file_type_of(gone).unwrap_err().raw_os_error(),
            Some(libc::ENOENT)
        );
        // The root directory lists through a handle of its own.
        let mut root = dfs.read_dir("/").unwrap();
        let first = root.next().unwrap().unwrap();
        assert_eq!(root.file_type_of(&first).unwrap(), FileType::Dir);
    }

    /// The type recorded for the name of `entry` in `kinds`.
    fn kinds_of(entry: &DirEntry, kinds: &[(Vec<u8>, FileType)]) -> FileType {
        use std::os::unix::ffi::OsStrExt;
        kinds
            .iter()
            .find(|(name, _)| name == entry.file_name().as_bytes())
            .unwrap()
            .1
    }

    #[test]
    fn removed_objects_are_given_back() {
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        dfs.create_dir("/d").unwrap();
        let empty = mem.stored();
        // Written, closed and removed again and again under one name.
        for _ in 0..20 {
            dfs.write("/d/f", &[7u8; 1 << 16]).unwrap();
            dfs.remove_file("/d/f").unwrap();
        }
        dfs.create_dir_all("/d/a/b").unwrap();
        dfs.write("/d/a/b/g", &[7u8; 1 << 16]).unwrap();
        dfs.remove_dir_all("/d/a").unwrap();
        assert_eq!(mem.stored(), empty);
        // An object without a name stays for a handle that is open on it,
        // without its content, and goes with the handle.
        dfs.write("/d/f", &[7u8; 1 << 16]).unwrap();
        let open = dfs.open("/d/f").unwrap();
        dfs.remove_file("/d/f").unwrap();
        assert_eq!(mem.stored(), (empty.0 + 1, 0));
        assert_eq!(open.size().unwrap(), 0);
        open.close().unwrap();
        assert_eq!(mem.stored(), empty);
    }

    #[test]
    fn handle_types_keep_their_auto_traits() {
        fn send_sync<T: Send + Sync>() {}
        send_sync::<Dfs>();
        send_sync::<File>();
        send_sync::<ReadDir>();
        send_sync::<Writer>();
    }
}

/// Paths that lead through a symbolic link which another client points
/// elsewhere while this mount goes on using the path.
#[cfg(all(test, feature = "mock"))]
mod link_tests {
    use super::*;
    use crate::mock::MemDfs;
    use crate::DerCode;

    const LIMIT: Duration = Duration::from_secs(10);

    /// The mount under test and the one of another client.
    fn clients(options: &ConnectOptions) -> (Arc<MemDfs>, Dfs, Dfs) {
        clients_on(sys::Line::V28, options)
    }

    /// [`clients`] with the libraries of `line`.
    fn clients_on(line: sys::Line, options: &ConnectOptions) -> (Arc<MemDfs>, Dfs, Dfs) {
        let mem = Arc::new(MemDfs::new());
        mem.set_line(line);
        let ours = Dfs::connect_mock_with(mem.clone(), options).unwrap();
        let other = Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("other", "c"));
        (mem, ours, other.unwrap())
    }

    /// `/v1` and `/v2` with the same names. Every file has its own path as
    /// its content.
    fn two_versions(dfs: &Dfs) {
        for v in ["v1", "v2"] {
            for name in ["x", "y", "sub/x", "sub/y", "tree/a/b"] {
                let path = format!("/{v}/{name}");
                dfs.write(&path, path.as_bytes()).unwrap();
            }
            dfs.create_dir(&format!("/{v}/empty")).unwrap();
            dfs.write(&format!("/{v}/only-{v}"), b"").unwrap();
        }
        dfs.create_dir("/links").unwrap();
    }

    type State = Vec<(String, Option<Vec<u8>>)>;

    /// The paths of `state` with `to` in place of the directory `from`.
    fn moved(state: State, from: &str, to: &str) -> State {
        let mut moved: State = state
            .into_iter()
            .map(|(path, data)| match path.strip_prefix(from) {
                Some(rest) if rest.is_empty() || rest.starts_with('/') => {
                    (format!("{to}{rest}"), data)
                }
                _ => (path, data),
            })
            .collect();
        moved.sort();
        moved
    }

    /// Every file and directory below `root` with the content.
    fn state(dfs: &Dfs, root: &str) -> State {
        let mut found = Vec::new();
        let mut dirs = vec![root.to_string()];
        while let Some(dir) = dirs.pop() {
            for entry in dfs.read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                if dfs.file_type(&path).unwrap() == FileType::Dir {
                    dirs.push(path.clone());
                    found.push((path, None));
                } else {
                    let data = dfs.read(&path).unwrap();
                    found.push((path, Some(data)));
                }
            }
        }
        found.sort();
        found
    }

    /// Links to `/v1` that are replaced by ones to `/v2`: the path to use, the
    /// link that is replaced, and its two values.
    const LINKS: [(&str, &str, [&str; 2]); 6] = [
        ("/current", "/current", ["v1", "v2"]),
        ("/current", "/current", ["/v1", "/v2"]),
        ("/links/current", "/links/current", ["../v1", "../v2"]),
        // `dfs_lookup` refuses these two.
        ("/links/current", "/links/current", ["/v1", "/v2"]),
        ("/links/up", "/links/up", ["../v1/sub/..", "../v2/sub/.."]),
        // One link behind another.
        ("/outer", "/inner", ["v1", "v2"]),
    ];

    type Change = (&'static str, fn(&Dfs, &str) -> Result<()>);

    /// Calls that change something below the directory they are given.
    const CHANGES: [Change; 12] = [
        ("remove_file", |d, p| d.remove_file(&format!("{p}/y"))),
        ("remove_all of a file", |d, p| {
            d.remove_all(&format!("{p}/sub/y"))
        }),
        ("remove_dir", |d, p| d.remove_dir(&format!("{p}/empty"))),
        ("remove_dir_all", |d, p| {
            d.remove_dir_all(&format!("{p}/tree"))
        }),
        ("write", |d, p| d.write(&format!("{p}/y"), b"new")),
        ("create", |d, p| d.create(&format!("{p}/y"))?.close()),
        ("create of a new file", |d, p| {
            d.create(&format!("{p}/new"))?.close()
        }),
        ("create_new", |d, p| {
            let mut o = OpenOptions::new();
            o.write(true).create_new(true);
            d.open_with(&format!("{p}/new"), &o)?.close()
        }),
        ("open for writing", |d, p| {
            let f = d.open_with(&format!("{p}/y"), OpenOptions::new().write(true))?;
            f.write_all_at(b"V", 0)?;
            f.close()
        }),
        ("create_dir", |d, p| d.create_dir(&format!("{p}/new"))),
        ("create_dir_all", |d, p| {
            d.create_dir_all(&format!("{p}/new/deep/er"))
        }),
        ("rename", |d, p| {
            d.rename(&format!("{p}/y"), &format!("{p}/sub/moved"))
        }),
    ];

    /// The first `few` of `all` under Miri, which is slow.
    fn some<T>(all: &[T], few: usize) -> &[T] {
        &all[..if cfg!(miri) { few } else { all.len() }]
    }

    /// Use `path` and the directories below it, so that a cache has them.
    fn use_all(dfs: &Dfs, path: &str) {
        for name in ["x", "sub/x", "tree/a/b"] {
            let data = dfs.read(&format!("{path}/{name}")).unwrap();
            assert_eq!(data, format!("/v1/{name}").as_bytes());
        }
        assert!(dfs.read_dir(path).unwrap().count() > 0);
    }

    /// What is below `/v2` after `change` alone.
    fn changed(options: &ConnectOptions, change: fn(&Dfs, &str) -> Result<()>) -> State {
        let (_mem, _ours, other) = clients(options);
        two_versions(&other);
        change(&other, "/v2").unwrap();
        state(&other, "/v2")
    }

    /// A mount in the place of one of another process, without a cache.
    fn elsewhere(mem: &Arc<MemDfs>) -> Dfs {
        let options = ConnectOptions::new("elsewhere", "c")
            .consistency(Consistency::Balanced)
            .dir_cache_capacity(0);
        Dfs::connect_mock_with(mem.clone(), &options).unwrap()
    }

    /// Move a directory as another process does it: no mount of this one
    /// hears of it.
    fn move_unnoticed(dfs: &Dfs, from: &str, to: &str) {
        let epoch = &dfs.mount.backend.registry().dir_epoch;
        let before = epoch.load(Ordering::SeqCst);
        dfs.rename_dir(from, to).unwrap();
        epoch.store(before, Ordering::SeqCst);
    }

    #[test]
    fn a_change_goes_where_the_link_leads_now() {
        for &consistency in some(&[Consistency::Relaxed, Consistency::Balanced], 1) {
            for &(path, link, [first, second]) in some(&LINKS, 1) {
                for (name, change) in CHANGES {
                    let what = format!("{name} below {path} -> {first}, {consistency:?}");
                    let options = ConnectOptions::new("p", "c").consistency(consistency);
                    let (mem, ours, other) = clients(&options);
                    two_versions(&other);
                    mem.symlink(&other, link, first);
                    if path != link {
                        mem.symlink(&other, path, link);
                    }
                    use_all(&ours, path);
                    other.remove_file(link).unwrap();
                    mem.symlink(&other, link, second);

                    let before = state(&other, "/v1");
                    change(&ours, path).unwrap_or_else(|e| panic!("{what}: {e}"));
                    assert_eq!(state(&other, "/v1"), before, "{what}");
                    let expected = changed(&options, change);
                    assert_eq!(state(&other, "/v2"), expected, "{what}");
                }
            }
        }
    }

    /// `/a/b/p` leads up to `/a/q`, on to `/a/r` and up again to `/v2`.
    /// `dfs_lookup` ends in `/a/v2`.
    #[test]
    fn links_that_lead_up_twice() {
        for &cached in some(&[1024, 0], 1) {
            for (name, change) in CHANGES {
                let what = format!("{name}, room for {cached}");
                let options = ConnectOptions::new("p", "c").dir_cache_capacity(cached);
                let (mem, ours, other) = clients(&options);
                two_versions(&other);
                other.create_dir_all("/a/b").unwrap();
                elsewhere(&mem).rename_dir("/v1", "/a/v2").unwrap();
                mem.symlink(&other, "/a/b/p", "../q");
                mem.symlink(&other, "/a/q", "r");
                mem.symlink(&other, "/a/r", "../v2");
                let id = |path: &str| other.layout(path).unwrap().object_id;
                assert_eq!(native(&mem, &ours, "/a/b/p", 0), Ok(id("/a/v2")));

                assert_eq!(id("/a/b/p"), id("/v2"));
                assert_eq!(ours.read("/a/b/p/x").unwrap(), b"/v2/x");
                assert!(ours.exists("/a/b/p/only-v2").unwrap());
                assert!(!ours.exists("/a/b/p/only-v1").unwrap());
                assert!(ours.metadata("/a/b/p/only-v2").unwrap().is_file());
                let names = |dir: &str| -> Vec<_> {
                    let list = ours.read_dir(dir).unwrap();
                    list.map(|e| e.unwrap().file_name().to_owned()).collect()
                };
                assert_eq!(names("/a/b/p"), names("/v2"));
                let wrong = state(&other, "/a/v2");
                change(&ours, "/a/b/p").unwrap_or_else(|e| panic!("{what}: {e}"));
                assert_eq!(state(&other, "/a/v2"), wrong, "{what}");
                let expected = changed(&options, change);
                assert_eq!(state(&other, "/v2"), expected, "{what}");
            }
        }
    }

    /// `link/y` fails as `file/y` does when `link` leads to `file`. `dfs_lookup`
    /// can corrupt the memory there.
    #[test]
    fn a_link_to_a_file_is_no_directory() {
        for cached in [0, 1024] {
            let options = ConnectOptions::new("p", "c").dir_cache_capacity(cached);
            let (mem, dfs, _other) = clients(&options);
            dfs.write("/d/file", b"content").unwrap();
            mem.symlink(&dfs, "/d/link", "file");
            for below in ["y", "y/z", "y/z/more"] {
                let answers = |name: &str| {
                    let path = format!("/d/{name}/{below}");
                    assert!(!dfs.exists(&path).unwrap());
                    [
                        dfs.metadata(&path).map(drop),
                        dfs.read(&path).map(drop),
                        dfs.read_dir(&path).map(drop),
                        dfs.layout(&path).map(drop),
                        dfs.write(&path, b"new"),
                        dfs.create_dir(&path),
                        dfs.create_dir_all(&path),
                        dfs.remove_file(&path),
                        dfs.remove_dir_all(&path),
                        dfs.rename("/d/file", &path),
                        dfs.rename(&path, "/d/new"),
                    ]
                    .map(|answer| answer.unwrap_err().raw_os_error())
                };
                assert_eq!(answers("link"), answers("file"), "{below}");
            }
            // The walk stops at `file` and does not look for `y`.
            let calls = || (mem.calls("dfs_lookup_rel"), mem.calls("dfs_stat"));
            let (looks, before) = (mem.rel_lookups().len(), calls());
            match dfs.layout("/d/link/y").unwrap_err() {
                Error::Dfs { op, errno, .. } => {
                    assert_eq!((op, errno), ("layout", libc::ENOTDIR))
                }
                e => panic!("{e}"),
            }
            let looks = mem.rel_lookups().split_off(looks);
            let names: Vec<_> = looks.iter().map(|l| l.0.as_slice()).collect();
            assert_eq!(names, [&b"d"[..], b"link", b"file"]);
            assert_eq!(calls(), (before.0 + 3, before.1));
            assert_eq!(dfs.read_dir("/d").unwrap().count(), 2);
            assert_eq!(dfs.read("/d/file").unwrap(), b"content");
        }
    }

    /// DAOS 2.6.0, 2.6.4, 2.6.5 and 2.8.0 gave these answers to the same calls.
    #[test]
    fn the_mock_follows_links_as_libdfs() {
        let (mem, dfs, _other) = clients(&ConnectOptions::new("p", "c"));
        for dir in ["/a/b", "/a/z", "/z"] {
            dfs.create_dir_all(dir).unwrap();
        }
        dfs.write("/a/z/x", b"").unwrap();
        dfs.write("/z/x", b"").unwrap();
        for (link, value) in [
            ("/a/b/p", "../q"),
            ("/a/q", "../z"),
            ("/a/b/p3", "../q3"),
            ("/a/q3", "r3"),
            ("/a/r3", "../z"),
            ("/one", "two"),
            ("/two", "z"),
            ("/f", "z/x"),
            ("/a/empty", ""),
        ] {
            mem.symlink(&dfs, link, value);
        }
        let id = |path: &str| Ok(dfs.layout(path).unwrap().object_id);
        for (path, answer) in [
            ("/a/q", id("/z")),
            ("/a/b/p", Err(libc::ENOTSUP)),
            ("/a/b/p/x", Err(libc::ENOTSUP)),
            ("/a/b/p3", id("/a/z")),
            ("/a/b/p3/x", id("/a/z/x")),
            ("/one", id("/z")),
            ("/one/x", id("/z/x")),
            ("/a/empty", Err(libc::EIO)),
            ("/a/empty/z", Err(libc::EIO)),
            ("/z/.", Err(libc::ENOTSUP)),
            ("/a/./b", Err(libc::ENOTSUP)),
            ("/z/x/.", Err(libc::ENOENT)),
            ("/z/x/..", Err(libc::ENOENT)),
            ("/z/x/y", Err(libc::ENOENT)),
            ("/f", id("/z/x")),
            ("/f/.", Err(libc::ENOTSUP)),
            ("/f/..", Err(libc::ENOTSUP)),
            ("/f/../z", Err(libc::ENOENT)),
            ("/f/../x", id("/z/x")),
            (&"/".repeat(4095), id("/")),
            (&"/".repeat(4096), Err(libc::EINVAL)),
        ] {
            assert_eq!(native(&mem, &dfs, path, 0), answer, "{path}");
        }
        for (path, answer) in [
            ("/one/x", Err(libc::EINVAL)),
            ("/one/.", Err(libc::ENOTSUP)),
            ("/one/..", Err(libc::EINVAL)),
            ("/two/x", id("/z/x")),
            ("/a/empty", Err(libc::EIO)),
        ] {
            let got = native(&mem, &dfs, path, libc::O_NOFOLLOW);
            assert_eq!(got, answer, "{path}, O_NOFOLLOW");
        }
        // `dfs_lookup_rel`, which the crate uses.
        match dfs.layout("/a/empty").unwrap_err() {
            Error::Dfs { op, errno, .. } => {
                assert_eq!((op, errno), ("dfs_lookup_rel", libc::EIO))
            }
            e => panic!("{e}"),
        }
        // Names and link values that libdfs refuses.
        {
            use crate::sys::api::Raw as _;
            let op = dfs.mount.enter().unwrap();
            let null = std::ptr::null_mut();
            let mut obj: *mut dfs_obj_t = std::ptr::null_mut();
            let mode = sys::S_IFLNK | 0o777;
            let new = libc::O_RDWR | libc::O_CREAT | libc::O_EXCL;
            // SAFETY: a live mount under the gate; NUL-terminated strings; an
            // out-pointer to a local. The one handle is released once.
            unsafe {
                let found = mem.dfs_lookup_rel(
                    op.dfs(),
                    std::ptr::null_mut(),
                    c".".as_ptr(),
                    libc::O_RDONLY,
                    &mut obj,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                );
                assert_eq!(found, Some(libc::ENOTSUP));
                for (length, rc) in [(4096, libc::EINVAL), (4095, 0)] {
                    let value = cstring(&"y".repeat(length)).unwrap();
                    let (name, value) = (c"long".as_ptr(), value.as_ptr());
                    let made = mem.dfs_open(op.dfs(), null, name, mode, new, 0, 0, value, &mut obj);
                    assert_eq!(made, rc, "a link to {length} bytes");
                }
                assert_eq!(mem.dfs_release(obj), 0);
            }
        }
        // The crate comes to the right directory by both paths.
        assert_eq!(id("/a/b/p/x"), id("/z/x"));
        assert_eq!(id("/a/b/p3/x"), id("/z/x"));
    }

    /// The object that `dfs_lookup` finds under `path`, or its error.
    fn native(
        mem: &MemDfs,
        dfs: &Dfs,
        path: &str,
        flags: i32,
    ) -> std::result::Result<ObjectId, i32> {
        use crate::sys::api::Raw as _;
        let op = dfs.mount.enter().unwrap();
        let path = cstring(path).unwrap();
        let mut obj: *mut dfs_obj_t = std::ptr::null_mut();
        let null = std::ptr::null_mut();
        // SAFETY: a live mount under the gate; NUL-terminated path; out-pointer
        // to a local. The handle is released once.
        unsafe {
            let rc = mem.dfs_lookup(op.dfs(), path.as_ptr(), flags, &mut obj, null, null.cast());
            if rc != 0 {
                return Err(rc);
            }
            let id = walk::object_id(&op, ObjPtr(obj), "").unwrap();
            assert_eq!(mem.dfs_release(obj), 0);
            Ok(id)
        }
    }

    /// Another process has moved the directory away and put another one in
    /// its place. The handles in the cache still work, and lead to the old
    /// one.
    #[test]
    fn a_change_goes_to_the_directory_that_has_the_name_now() {
        for &consistency in some(&[Consistency::Relaxed, Consistency::Balanced], 1) {
            for (name, change) in CHANGES {
                for &above in some(&["/above", ""], 1) {
                    let what = format!("{name}, {consistency:?}, in {above:?}");
                    let options = ConnectOptions::new("p", "c").consistency(consistency);
                    let (mem, ours, _) = clients(&options);
                    let other = elsewhere(&mem);
                    two_versions(&other);
                    let mut path = "/v1".to_string();
                    let mut new = "/v2".to_string();
                    if !above.is_empty() {
                        for (dir, v) in [("/above", "/v1"), ("/new", "/v2")] {
                            other.create_dir(dir).unwrap();
                            other.rename_dir(v, &format!("{dir}/v")).unwrap();
                        }
                        (path, new) = ("/above/v".to_string(), "/new/v".to_string());
                    }
                    use_all(&ours, &path);
                    let before = state(&other, &path);
                    let top = |p: &str| format!("/{}", p.split('/').nth(1).unwrap());
                    move_unnoticed(&other, &top(&path), "/old");
                    move_unnoticed(&other, &top(&new), &top(&path));
                    let old = path.replacen(&top(&path), "/old", 1);

                    change(&ours, &path).unwrap_or_else(|e| panic!("{what}: {e}"));
                    assert_eq!(state(&other, &old), moved(before, &path, &old), "{what}");
                    let expected = moved(changed(&options, change), "/v2", &path);
                    assert_eq!(state(&other, &path), expected, "{what}");
                }
            }
        }
    }

    /// A directory that has lost its name can still get entries, from a call
    /// that began before. A cached handle of it then finds an entry of the
    /// name.
    #[test]
    fn a_change_does_not_use_a_directory_without_a_name() {
        type Call = fn(&Dfs, &str) -> Result<()>;
        let calls: [(&str, Call); 4] = [
            ("remove_all", Dfs::remove_all),
            ("remove_dir", Dfs::remove_dir),
            ("remove_dir_all", Dfs::remove_dir_all),
            ("create_dir_all", Dfs::create_dir_all),
        ];
        for (name, call) in calls {
            each_mount(|mem, ours, other, what| {
                let what = format!("{name}, {what}");
                let creates = name == "create_dir_all";
                other.write("/p/f", b"f").unwrap();
                ours.metadata("/p/f").unwrap();
                other.remove_file("/p/f").unwrap();
                let slow = mem.pause_next("dfs_mkdir");
                std::thread::scope(|s| {
                    let made = s.spawn(|| other.create_dir("/p/x"));
                    assert!(slow.wait_entered(LIMIT), "{what}");
                    let third = elsewhere(mem);
                    third.remove_dir("/p").unwrap();
                    third.create_dir("/p").unwrap();
                    if !creates {
                        third.create_dir("/p/x").unwrap();
                    }
                    drop(slow);
                    made.join().unwrap().unwrap();
                });
                call(ours, "/p/x").unwrap();
                let there = elsewhere(mem).exists("/p/x").unwrap();
                assert_eq!(there, creates, "{what}");
            });
        }
    }

    #[test]
    fn a_look_goes_where_the_link_leads_now() {
        for (path, link, [first, second]) in LINKS {
            let (mem, ours, other) = clients(&ConnectOptions::new("p", "c"));
            two_versions(&other);
            mem.symlink(&other, link, first);
            if path != link {
                mem.symlink(&other, path, link);
            }
            use_all(&ours, path);
            other.remove_file(link).unwrap();
            mem.symlink(&other, link, second);

            let at = |name: &str| format!("{path}/{name}");
            assert_eq!(ours.read(&at("x")).unwrap(), b"/v2/x", "{path}");
            assert_eq!(ours.read(&at("sub/x")).unwrap(), b"/v2/sub/x", "{path}");
            assert!(ours.exists(&at("only-v2")).unwrap(), "{path}");
            assert!(!ours.exists(&at("only-v1")).unwrap(), "{path}");
            assert!(ours.try_file_type(&at("only-v1")).unwrap().is_none());
            let names: Vec<_> = ours
                .read_dir(path)
                .unwrap()
                .map(|e| e.unwrap().path())
                .collect();
            assert!(names.contains(&at("only-v2")), "{names:?}");
        }
    }

    /// A writable mount with each kind of consistency, on each line, with and
    /// without a cache. The closure gets what tells them apart.
    fn each_mount(run: impl Fn(&Arc<MemDfs>, &Dfs, &Dfs, &str)) {
        for line in [sys::Line::V26, sys::Line::V28] {
            for consistency in [Consistency::Relaxed, Consistency::Balanced] {
                for cached in [0, 1024] {
                    // Under Miri only 2.6 without DTX and 2.8 with it.
                    let relaxed = consistency == Consistency::Relaxed;
                    if cfg!(miri) && (cached == 0 || relaxed != (line == sys::Line::V26)) {
                        continue;
                    }
                    let options = ConnectOptions::new("p", "c")
                        .consistency(consistency)
                        .dir_cache_capacity(cached);
                    let (mem, ours, other) = clients_on(line, &options);
                    let what = format!("{line:?}, {consistency:?}, room for {cached}");
                    run(&mem, &ours, &other, &what);
                }
            }
        }
    }

    /// Whether `remove_all` sends `dfs_remove` without a look at the entry.
    fn is_without_a_look(dfs: &Dfs) -> bool {
        dfs.effective_consistency() == EffectiveConsistency::Dtx
            && dfs.mount.backend.line() == sys::Line::V28
    }

    /// The directory that the call began with is the one it changes to the
    /// end.
    #[test]
    fn a_removal_does_not_change_over_to_another_tree() {
        each_mount(|mem, ours, other, what| {
            for removal in [Dfs::remove_dir_all, Dfs::remove_all] {
                one_tree_is_removed(mem, ours, other, what, removal);
                other.remove_all("/current").unwrap();
                other.remove_all("/links").unwrap();
                other.remove_all("/v1").unwrap();
                other.remove_all("/v2").unwrap();
            }
        });
    }

    fn one_tree_is_removed(
        mem: &Arc<MemDfs>,
        ours: &Dfs,
        other: &Dfs,
        what: &str,
        remove: fn(&Dfs, &str) -> Result<()>,
    ) {
        two_versions(other);
        mem.symlink(other, "/current", "v1");
        use_all(ours, "/current");
        let kept = state(other, "/v2");
        let paused = mem.pause_next("dfs_remove");
        std::thread::scope(|s| {
            let removal = s.spawn(|| remove(ours, "/current/tree"));
            assert!(paused.wait_entered(LIMIT), "{what}");
            other.remove_file("/current").unwrap();
            mem.symlink(other, "/current", "v2");
            drop(paused);
            removal.join().unwrap().unwrap();
        });
        assert_eq!(state(other, "/v2"), kept, "{what}");
        assert!(!other.exists("/v1/tree").unwrap(), "{what}");
    }

    /// The parent is replaced by a link after the call has looked it up. The
    /// answer of the removal, that the file is gone, does not send the call to
    /// the directory behind the link.
    #[test]
    fn a_removal_does_not_begin_again_with_another_entry() {
        type Call = fn(&Dfs, &str) -> Result<()>;
        let calls: [(&str, Call); 2] = [
            ("remove_all", Dfs::remove_all),
            ("remove_file", Dfs::remove_file),
        ];
        for (name, call) in calls {
            each_mount(|mem, ours, other, what| {
                other.write("/p/x", b"gone").unwrap();
                other.write("/safe/x/keep", b"kept").unwrap();
                ours.metadata("/p/x").unwrap();
                let kept = state(other, "/safe");
                let paused = mem.pause_next("dfs_remove");
                let removed = std::thread::scope(|s| {
                    let removal = s.spawn(|| call(ours, "/p/x"));
                    assert!(paused.wait_entered(LIMIT), "{name}, {what}");
                    other.remove_file("/p/x").unwrap();
                    other.remove_dir("/p").unwrap();
                    mem.symlink(other, "/p", "/safe");
                    drop(paused);
                    removal.join().unwrap()
                });
                assert_eq!(state(other, "/safe"), kept, "{name}, {what}");
                assert!(removed.unwrap_err().is_not_found(), "{name}, {what}");
            });
        }
    }

    /// The parent in the cache was outdated before the call.
    #[test]
    fn a_removal_finds_a_parent_that_was_made_again() {
        type Call = fn(&Dfs, &str) -> Result<()>;
        let calls: [(&str, &str, Call); 5] = [
            ("/file", "/file/x", Dfs::remove_file),
            ("/dir", "/dir/x", Dfs::remove_dir),
            ("/tree", "/tree/x", Dfs::remove_dir_all),
            ("/all", "/all/x", Dfs::remove_all),
            ("/all-tree", "/all-tree/x", Dfs::remove_all),
        ];
        each_mount(|mem, ours, other, what| {
            for (parent, path, _) in calls {
                other.write(&format!("{parent}/used"), b"old").unwrap();
                ours.metadata(&format!("{parent}/used")).unwrap();
                other.remove_dir_all(parent).unwrap();
                match parent {
                    "/file" | "/all" => other.write(path, b"new").unwrap(),
                    "/dir" => other.create_dir_all(path).unwrap(),
                    _ => other.write(&format!("{path}/f"), b"new").unwrap(),
                }
            }
            let open = mem.open_objects();
            for (parent, path, call) in calls {
                call(ours, path).unwrap_or_else(|e| panic!("{path}, {what}: {e}"));
                assert_eq!(state(other, parent), [], "{path}, {what}");
            }
            assert!(mem.open_objects() <= open + calls.len(), "{what}");
        });
    }

    /// A removal that is refused before it changes anything leaves the cache
    /// as it is.
    #[test]
    fn a_refused_removal_keeps_the_cache() {
        let (mem, ours, _other) = clients(&ConnectOptions::new("p", "c"));
        ours.write("/d/sub/f", b"f").unwrap();
        ours.metadata("/d/sub/f").unwrap();
        ours.remove_file("/d").unwrap_err();
        let lookups = || mem.calls("dfs_lookup") + mem.calls("dfs_lookup_rel");
        let before = lookups();
        ours.metadata("/d/sub/f").unwrap();
        assert_eq!(lookups(), before);

        let options = ConnectOptions::new("p", "c").read_only(true);
        let reader = Dfs::connect_mock_with(mem.clone(), &options).unwrap();
        reader.metadata("/d/sub/f").unwrap();
        for remove in [Dfs::remove_all, Dfs::remove_dir_all] {
            let error = remove(&reader, "/d").unwrap_err();
            assert_eq!(error.raw_os_error(), Some(libc::EPERM), "{error}");
        }
        let before = lookups();
        reader.metadata("/d/sub/f").unwrap();
        assert_eq!(lookups(), before);
    }

    /// A move whose two paths begin with one link, which is replaced between
    /// the walks along them.
    #[test]
    fn a_move_stays_behind_one_link() {
        type Call = fn(&Dfs, &str, &str) -> Result<()>;
        let calls: [(Call, &str, &str, bool); 6] = [
            // With DTX the second name is replaced.
            (Dfs::rename, "x", "y", true),
            (Dfs::rename, "x", "sub/y", true),
            (Dfs::rename, "x", "new", false),
            (Dfs::rename, "sub/x", "sub/x", false),
            (Dfs::rename_dir, "tree", "empty", true),
            (Dfs::rename_dir, "tree", "tree", false),
        ];
        for (call, from, to, dtx) in calls {
            each_mount(|mem, ours, other, what| {
                if dtx && ours.effective_consistency() != EffectiveConsistency::Dtx {
                    return;
                }
                let what = format!("{from} to {to}, {what}");
                two_versions(other);
                mem.symlink(other, "/current", "v1");
                let (first, mut second) = (state(other, "/v1"), state(other, "/v2"));
                let walks = [mem.pause_next("dfs_lookup"), mem.pause_also("dfs_lookup")];
                let [one, two] = walks;
                std::thread::scope(|s| {
                    let (from, to) = (format!("/current/{from}"), format!("/current/{to}"));
                    let call = s.spawn(move || call(ours, &from, &to));
                    assert!(one.wait_entered(LIMIT), "{what}");
                    drop(one);
                    assert!(two.wait_entered(LIMIT), "{what}");
                    other.remove_file("/current").unwrap();
                    mem.symlink(other, "/current", "v2");
                    drop(two);
                    call.join().unwrap().unwrap();
                });
                assert_eq!(state(other, "/v1"), first, "{what}");
                if from != to {
                    let (from, to) = (format!("/v2/{from}"), format!("/v2/{to}"));
                    second.retain(|(p, _)| *p != to);
                    second = moved(second, &from, &to);
                }
                assert_eq!(state(other, "/v2"), second, "{what}");
            });
        }
    }

    /// One path is the beginning of the other, and what it names is replaced
    /// between the walks.
    #[test]
    fn a_move_does_not_mix_a_directory_with_its_successor() {
        type Call = fn(&Dfs, &str, &str) -> Result<()>;
        type Replace = fn(&Dfs);
        let by_dir: Replace = |d| {
            d.rename_dir("/p", "/old").unwrap();
            d.write("/p/x", b"later").unwrap();
        };
        let by_empty: Replace = |d| {
            d.rename_dir("/p", "/old").unwrap();
            d.create_dir("/p").unwrap();
        };
        let by_file: Replace = |d| {
            d.rename_dir("/p", "/old").unwrap();
            d.write("/p", b"later").unwrap();
        };
        let calls: [(Call, &str, &str, Replace, &str, i32); 5] = [
            (
                Dfs::rename_dir,
                "/p",
                "/p/new",
                by_dir,
                "rename",
                libc::EINVAL,
            ),
            (
                Dfs::rename_dir,
                "/p",
                "/p/new",
                by_empty,
                "rename",
                libc::EINVAL,
            ),
            (
                Dfs::rename_dir,
                "/p/d",
                "/p",
                by_empty,
                "rename",
                libc::ENOENT,
            ),
            (Dfs::rename, "/p/x", "/p", by_file, "rename", libc::ENOTDIR),
            (Dfs::rename, "/p/x", "/p", by_empty, "rename", libc::ENOENT),
        ];
        for (call, from, to, replace, op, errno) in calls {
            for cached in [0, 1024] {
                let options = ConnectOptions::new("p", "c")
                    .consistency(Consistency::Balanced)
                    .dir_cache_capacity(cached);
                let mem = Arc::new(MemDfs::new());
                let ours = Dfs::connect_mock_with(mem.clone(), &options).unwrap();
                let options = ConnectOptions::new("other", "c").consistency(Consistency::Balanced);
                let other = Dfs::connect_mock_with(mem.clone(), &options).unwrap();
                other.write("/p/x", b"first").unwrap();
                other.create_dir("/p/d").unwrap();
                let [one, two] = [mem.pause_next("dfs_lookup"), mem.pause_also("dfs_lookup")];
                let (error, before) = std::thread::scope(|s| {
                    let moved = s.spawn(|| call(&ours, from, to));
                    assert!(one.wait_entered(LIMIT));
                    drop(one);
                    assert!(two.wait_entered(LIMIT));
                    replace(&other);
                    let before = state(&other, "/");
                    drop(two);
                    (moved.join().unwrap().unwrap_err(), before)
                });
                let what = format!("{from} to {to}: {error}");
                assert_eq!(state(&other, "/"), before, "{what}");
                match &error {
                    Error::Dfs {
                        op: o, errno: e, ..
                    } => {
                        assert_eq!((*o, *e), (op, errno), "{what}")
                    }
                    _ => panic!("{what}"),
                }
            }
        }
    }

    /// The two paths go through one link, but do not begin alike.
    #[test]
    fn a_move_stays_behind_a_link_with_two_paths_to_it() {
        // The paths, and what the second one names below the link; `None`
        // when both name one entry.
        let calls = [
            ("/L/x", "/alias/x", None),
            ("/alias/x", "/L/x", None),
            ("/L/x", "/alias/y", Some("/v2/y")),
            ("/links/L/x", "/dir/L/sub/y", Some("/v2/sub/y")),
        ];
        for (from, to, replaced) in calls {
            let options = ConnectOptions::new("p", "c").consistency(Consistency::Balanced);
            let (mem, ours, other) = clients(&options);
            two_versions(&other);
            mem.symlink(&other, "/alias", "/L");
            mem.symlink(&other, "/dir", "links");
            let link = if from.starts_with("/links") {
                "/links/L"
            } else {
                "/L"
            };
            mem.symlink(&other, link, "/v1");
            let (first, mut second) = (state(&other, "/v1"), state(&other, "/v2"));
            let [one, two] = [mem.pause_next("dfs_lookup"), mem.pause_also("dfs_lookup")];
            std::thread::scope(|s| {
                let call = s.spawn(|| ours.rename(from, to));
                assert!(one.wait_entered(LIMIT));
                drop(one);
                assert!(two.wait_entered(LIMIT));
                other.remove_file(link).unwrap();
                mem.symlink(&other, link, "/v2");
                drop(two);
                call.join().unwrap().unwrap();
            });
            assert_eq!(state(&other, "/v1"), first, "{from} to {to}");
            if let Some(to) = replaced {
                second.retain(|(p, _)| p != to);
                second = moved(second, "/v2/x", to);
            }
            assert_eq!(state(&other, "/v2"), second, "{from} to {to}");
        }
    }

    /// Two directories get the name `/live` in turn, so that every walk finds the
    /// other one than the walk before it, and the two rounds find the same.
    #[test]
    fn a_move_notices_two_answers_for_one_name() {
        for (to, moved_one) in [("/live/x", false), ("/live/y", true)] {
            for link in [false, true] {
                let options = ConnectOptions::new("p", "c").consistency(Consistency::Balanced);
                let (mem, ours, _) = clients(&options);
                let other = elsewhere(&mem);
                two_versions(&other);
                let before = ["/v1", "/v2"].map(|v| state(&other, v));
                if link {
                    mem.symlink(&other, "/live", "v1");
                } else {
                    move_unnoticed(&other, "/v1", "/live");
                }
                let mut walk = mem.pause_next("dfs_lookup");
                std::thread::scope(|s| {
                    let call = s.spawn(|| ours.rename("/live/x", to));
                    for lookup in 0..4 {
                        assert!(walk.wait_entered(LIMIT));
                        let (old, new) = [("/v2", "/v1"), ("/v1", "/v2")][lookup % 2];
                        if link {
                            mem.retarget("/live", &new[1..]);
                        } else if lookup > 0 {
                            move_unnoticed(&other, "/live", old);
                            move_unnoticed(&other, new, "/live");
                        }
                        // The next attempt finds everything in its place.
                        if lookup < 3 {
                            walk = mem.pause_next("dfs_lookup");
                        }
                    }
                    drop(walk);
                    call.join().unwrap().unwrap();
                });
                if !link {
                    move_unnoticed(&other, "/live", "/v2");
                }
                assert_eq!(state(&other, "/v1"), before[0], "{to}, {link}");
                let mut second = before[1].clone();
                if moved_one {
                    second.retain(|(p, _)| p != "/v2/y");
                    second = moved(second, "/v2/x", "/v2/y");
                }
                assert_eq!(state(&other, "/v2"), second, "{to}, {link}");
            }
        }
    }

    /// The value alone changes, and leads to the same directory.
    #[test]
    fn a_move_begins_again_when_the_value_of_a_link_changes() {
        let options = ConnectOptions::new("p", "c").consistency(Consistency::Balanced);
        for (value, walks) in [("v1", 4), ("/v1", 8)] {
            let (mem, ours, other) = clients(&options);
            two_versions(&other);
            mem.symlink(&other, "/current", "v1");
            let before = mem.calls("dfs_lookup");
            let [one, two] = [mem.pause_next("dfs_lookup"), mem.pause_also("dfs_lookup")];
            let third = mem.pause_also("dfs_lookup");
            std::thread::scope(|s| {
                let call = s.spawn(|| ours.rename("/current/x", "/current/y"));
                for walk in [one, two] {
                    assert!(walk.wait_entered(LIMIT));
                }
                assert!(third.wait_entered(LIMIT));
                mem.retarget("/current", value);
                drop(third);
                call.join().unwrap().unwrap();
            });
            assert_eq!(mem.calls("dfs_lookup") - before, walks, "{value}");
            assert_eq!(other.read("/v1/y").unwrap(), b"/v1/x");
        }
    }

    /// libdfs asks for the object id of a link and for its value in two
    /// requests, so that one handle can have the id of the old link and the
    /// value of the new.
    #[test]
    fn a_move_compares_the_values_of_a_link() {
        let options = ConnectOptions::new("p", "c").consistency(Consistency::Balanced);
        let (mem, ours, other) = clients(&options);
        two_versions(&other);
        mem.symlink(&other, "/current", "v1");
        let first = state(&other, "/v1");
        let [one, two] = [mem.pause_next("dfs_lookup"), mem.pause_also("dfs_lookup")];
        std::thread::scope(|s| {
            let call = s.spawn(|| ours.rename("/current/x", "/current/y"));
            assert!(one.wait_entered(LIMIT));
            drop(one);
            assert!(two.wait_entered(LIMIT));
            mem.retarget("/current", "v2");
            drop(two);
            call.join().unwrap().unwrap();
        });
        assert_eq!(state(&other, "/v1"), first);
        assert_eq!(other.read("/v2/y").unwrap(), b"/v2/x");
        assert!(!other.exists("/v2/x").unwrap());
    }

    /// A link to the same directory takes the place of the directory.
    #[test]
    fn a_move_notices_a_link_in_place_of_a_directory() {
        let options = ConnectOptions::new("p", "c").consistency(Consistency::Balanced);
        let (mem, ours, other) = clients(&options);
        other.write("/d/f", b"f").unwrap();
        mem.symlink(&other, "/d/up", "/");
        let [one, two] = [mem.pause_next("dfs_lookup"), mem.pause_also("dfs_lookup")];
        let error = std::thread::scope(|s| {
            let call = s.spawn(|| ours.rename_dir("/d", "/d/up/new"));
            assert!(one.wait_entered(LIMIT));
            drop(one);
            assert!(two.wait_entered(LIMIT));
            elsewhere(&mem).rename_dir("/d", "/old").unwrap();
            mem.symlink(&other, "/d", "/old");
            drop(two);
            call.join().unwrap().unwrap_err()
        });
        assert!(matches!(error, Error::Unsupported { .. }), "{error}");
        assert_eq!(mem.calls("dfs_move"), 1);
        assert_eq!(other.read("/old/f").unwrap(), b"f");
        assert_eq!(other.file_type("/d").unwrap(), FileType::Symlink);
    }

    /// One walk comes to the same name twice and finds two things. The other
    /// one does not come to this name.
    #[test]
    fn a_move_notices_a_change_during_one_walk() {
        let options = ConnectOptions::new("p", "c").consistency(Consistency::Balanced);
        let (mem, ours, other) = clients(&options);
        mem.symlink(&other, "/x", "/");
        let link = mem.pause_next("dfs_lookup_rel");
        let error = std::thread::scope(|s| {
            let call = s.spawn(|| ours.rename("/x/x", "/out"));
            assert!(link.wait_entered(LIMIT));
            let last = mem.pause_next("dfs_lookup_rel");
            drop(link);
            assert!(last.wait_entered(LIMIT));
            other.remove_file("/x").unwrap();
            other.write("/x", b"file").unwrap();
            let next = mem.pause_next("dfs_lookup");
            drop(last);
            assert!(next.wait_entered(LIMIT));
            other.remove_file("/x").unwrap();
            mem.symlink(&other, "/x", "/");
            drop(next);
            call.join().unwrap().unwrap_err()
        });
        assert!(matches!(error, Error::Unsupported { .. }), "{error}");
        assert_eq!(mem.calls("dfs_move"), 0);
    }

    /// A slower thread puts an old directory into the cache while a call finds
    /// the new one. The call does not take the old one.
    #[test]
    fn an_outdated_directory_does_not_come_back() {
        type Call = fn(&Dfs) -> Result<()>;
        let calls: [(&str, Call); 4] = [
            ("write", |d| d.write("/p/q/new", b"data")),
            ("create_dir", |d| d.create_dir("/p/q/new")),
            ("remove_file", |d| d.remove_file("/p/q/f")),
            ("read_dir", |d| {
                let names: Vec<_> = d.read_dir("/p/q")?.map(|e| e.unwrap().path()).collect();
                assert_eq!(names, ["/p/q/f"]);
                Ok(())
            }),
        ];
        for (name, call) in calls {
            let (mem, ours, other) = clients(&ConnectOptions::new("p", "c"));
            other.write("/p/q/f", b"old").unwrap();
            std::thread::scope(|s| {
                // Has the handle of `q` and gives back the one of `p`.
                let slow = mem.pause_next("dfs_release");
                let first = s.spawn(|| ours.metadata("/p/q/f").map(|_| ()));
                assert!(slow.wait_entered(LIMIT), "{name}");
                ours.metadata("/p/q/f").unwrap();
                other.remove_dir_all("/p/q").unwrap();
                other.write("/p/q/f", b"new").unwrap();
                // `read_dir` gives back the old `q`, which it has taken out of
                // the cache. The others have the new `q` and give back `p`.
                let next = mem.pause_next("dfs_release");
                let second = s.spawn(|| call(&ours));
                assert!(next.wait_entered(LIMIT), "{name}");
                drop(slow);
                // Its directory went away during the call.
                let _ = first.join().unwrap();
                drop(next);
                second.join().unwrap().unwrap();
            });
            let there = |path: &str| other.exists(path).unwrap();
            match name {
                "remove_file" => assert!(!there("/p/q/f")),
                "read_dir" => {}
                _ => assert!(there("/p/q/new"), "{name}"),
            }
        }
    }

    /// A lookup that began before a directory was moved away ends after a call
    /// that has found the name missing.
    #[test]
    fn a_slow_lookup_does_not_bring_back_what_has_left_the_cache() {
        let (mem, ours, _) = clients(&ConnectOptions::new("p", "c"));
        let other = elsewhere(&mem);
        other.write("/p/q/f", b"old").unwrap();
        std::thread::scope(|s| {
            // Has the handle of `q` and gives back the one of `p`.
            let slow = mem.pause_next("dfs_release");
            let first = s.spawn(|| ours.metadata("/p/q/f").map(|_| ()));
            assert!(slow.wait_entered(LIMIT));
            move_unnoticed(&other, "/p/q", "/p/old");
            assert!(!ours.exists("/p/q/f").unwrap());
            other.write("/p/q/f", b"new").unwrap();
            drop(slow);
            first.join().unwrap().unwrap();
        });
        assert_eq!(ours.read("/p/q/f").unwrap(), b"new");
    }

    /// The new directory has left the cache again when a slower lookup ends that
    /// has found the old one: for want of room, or after a move by this process.
    #[test]
    fn a_slow_lookup_does_not_come_into_an_emptied_cache() {
        for full in [true, false] {
            let options = ConnectOptions::new("p", "c")
                .consistency(Consistency::Balanced)
                .dir_cache_capacity(if full { 1 } else { 1024 });
            let (mem, ours, _) = clients(&options);
            let other = elsewhere(&mem);
            other.write("/p/q/f", b"old").unwrap();
            other.create_dir_all("/some/dir").unwrap();
            if !full {
                ours.rename_dir("/some/dir", "/some/other").unwrap();
            }
            std::thread::scope(|s| {
                // Has the handle of `q` and gives back the one of `p`.
                let slow = mem.pause_next("dfs_release");
                let first = s.spawn(|| ours.write("/p/q/slow", b"slow"));
                assert!(slow.wait_entered(LIMIT));
                move_unnoticed(&other, "/p/q", "/p/old");
                other.write("/p/q/f", b"new").unwrap();
                ours.write("/p/q/new", b"new").unwrap();
                drop(ours.read_dir("/some").unwrap());
                drop(slow);
                first.join().unwrap().unwrap();
            });
            assert_eq!(ours.read("/p/q/f").unwrap(), b"new", "{full}");
        }
    }

    /// What a call finds changed on its way leaves the cache, together with
    /// everything below it.
    #[test]
    fn what_is_found_changed_on_the_way_leaves_the_cache() {
        type Change = fn(&MemDfs, &Dfs);
        let changes: [(&str, Change, &str, Option<&[u8]>); 5] = [
            (
                "link",
                |mem, dfs| mem.symlink(dfs, "/a/b", "../n"),
                "/a/b/x/f",
                Some(b"new"),
            ),
            ("nothing", |_, _| {}, "/a/b/x/f", None),
            (
                "file",
                |_, dfs| dfs.write("/a/b", b"file").unwrap(),
                "/a/b/x/f",
                None,
            ),
            (
                "directory",
                |_, dfs| dfs.write("/a/b/c/f", b"new").unwrap(),
                "/a/b/x/f",
                Some(b"new"),
            ),
            // The last component, asked for in the cached parent.
            ("nothing at the end", |_, _| {}, "/a/b", None),
        ];
        for (name, change, asked, expected) in changes {
            let (mem, ours, _) = clients(&ConnectOptions::new("p", "c"));
            let other = elsewhere(&mem);
            other.write("/a/b/c/f", b"old").unwrap();
            other.write("/n/c/f", b"new").unwrap();
            for cached in ["/a/b", "/a/b/c", "/a/b/c/f"] {
                assert!(ours.exists(cached).unwrap(), "{name}");
            }
            move_unnoticed(&other, "/a/b", "/moved");
            change(&mem, &other);
            assert!(!ours.exists(asked).unwrap(), "{name}");
            match (ours.read("/a/b/c/f"), expected) {
                (Ok(found), Some(expected)) => assert_eq!(found, expected, "{name}"),
                (Err(e), None) => assert_eq!(e.raw_os_error(), Some(libc::ENOENT), "{name}"),
                (found, _) => panic!("{name}: {found:?}"),
            }
        }
    }

    /// The directory of the source gets the name of the one of the destination
    /// between the walks. The two paths were never there together.
    #[test]
    fn a_move_notices_that_its_directory_was_moved() {
        for to in ["/new/g", "/new/f"] {
            for consistency in [Consistency::Relaxed, Consistency::Balanced] {
                let options = ConnectOptions::new("p", "c").consistency(consistency);
                let (mem, ours, _) = clients(&options);
                let other = elsewhere(&mem);
                other.write("/old/f", b"f").unwrap();
                other.write("/old/g", b"g").unwrap();
                let [one, two] = [mem.pause_next("dfs_lookup"), mem.pause_also("dfs_lookup")];
                let error = std::thread::scope(|s| {
                    let call = s.spawn(|| ours.rename("/old/f", to));
                    assert!(one.wait_entered(LIMIT));
                    drop(one);
                    assert!(two.wait_entered(LIMIT));
                    other.rename_dir("/old", "/new").unwrap();
                    drop(two);
                    call.join().unwrap().unwrap_err()
                });
                assert_eq!(error.raw_os_error(), Some(libc::ENOENT), "{to}: {error}");
                assert_eq!(other.read("/new/f").unwrap(), b"f", "{to}");
                assert_eq!(other.read("/new/g").unwrap(), b"g", "{to}");
            }
        }
    }

    /// Each path goes through a link of its own, and both links are replaced
    /// between the walks.
    #[test]
    fn a_move_does_not_mix_the_states_of_two_links() {
        let options = ConnectOptions::new("p", "c").consistency(Consistency::Balanced);
        let (mem, ours, other) = clients(&options);
        two_versions(&other);
        let point_to = |version: &str| {
            for link in ["/from", "/to"] {
                if other.exists(link).unwrap() {
                    other.remove_file(link).unwrap();
                }
                mem.symlink(&other, link, version);
            }
        };
        point_to("v1");
        let before = state(&other, "/v1");
        let [one, two] = [mem.pause_next("dfs_lookup"), mem.pause_also("dfs_lookup")];
        std::thread::scope(|s| {
            let call = s.spawn(|| ours.rename("/from/x", "/to/y"));
            assert!(one.wait_entered(LIMIT));
            drop(one);
            assert!(two.wait_entered(LIMIT));
            point_to("v2");
            drop(two);
            call.join().unwrap().unwrap();
        });
        assert_eq!(state(&other, "/v1"), before);
        assert!(!other.exists("/v2/x").unwrap());
        assert_eq!(other.read("/v2/y").unwrap(), b"/v2/x");
    }

    /// One walk comes to a link twice and finds two values: the directory it
    /// ends at never had the path.
    #[test]
    fn directory_defaults_do_not_mix_the_states_of_a_link() {
        let options = ConnectOptions::new("p", "c").consistency(Consistency::Balanced);
        let (mem, ours, other) = clients(&options);
        other.create_dir_all("/v2/d").unwrap();
        mem.symlink(&other, "/l", "/");
        let defaults = DirDefaults {
            chunk_size: Some(1 << 20),
            ..DirDefaults::default()
        };
        let set = |path: &str| ours.set_dir_defaults(path, &defaults);
        let point_to = |value: &str| {
            other.remove_file("/l").unwrap();
            mem.symlink(&other, "/l", value);
        };
        let pause = || mem.pause_next("dfs_lookup_rel");
        let error = std::thread::scope(|s| {
            let one = pause();
            let call = s.spawn(|| set("/l/l/d"));
            assert!(one.wait_entered(LIMIT));
            let two = pause();
            drop(one);
            assert!(two.wait_entered(LIMIT));
            point_to("/v2");
            drop(two);
            call.join().unwrap().unwrap_err()
        });
        assert_eq!(error.raw_os_error(), Some(libc::ENOENT), "{error}");
        // The path is resolved twice in each attempt, and the link changes in
        // between.
        let open = mem.open_objects();
        let mut walk = mem.pause_next("dfs_lookup");
        let error = std::thread::scope(|s| {
            let call = s.spawn(|| set("/l/d"));
            for lookup in 0..8 {
                assert!(walk.wait_entered(LIMIT));
                if lookup % 2 == 1 {
                    point_to("/v2");
                }
                if lookup < 7 {
                    walk = mem.pause_next("dfs_lookup");
                }
            }
            drop(walk);
            call.join().unwrap().unwrap_err()
        });
        assert_eq!(error.raw_os_error(), Some(libc::EAGAIN), "{error}");
        assert_eq!(mem.open_objects(), open);
        assert_eq!(mem.calls("dfs_obj_set_chunk_size"), 0);
        set("/l/d").unwrap();
        assert_eq!(mem.calls("dfs_obj_set_chunk_size"), 1);
    }

    /// The servers can answer that there is no space for a directory that
    /// another client has just made.
    #[test]
    fn a_directory_made_with_the_last_space_is_found() {
        let (mem, ours, other) = clients(&ConnectOptions::new("p", "c"));
        let full = mem.pause_failing("dfs_mkdir", libc::ENOSPC);
        std::thread::scope(|s| {
            let call = s.spawn(|| ours.create_dir_all("/a/b"));
            assert!(full.wait_entered(LIMIT));
            other.create_dir_all("/a/b").unwrap();
            drop(full);
            call.join().unwrap().unwrap();
        });
        // Nothing is there, or a file.
        for file in [false, true] {
            let full = mem.pause_failing("dfs_mkdir", libc::ENOSPC);
            let error = std::thread::scope(|s| {
                let call = s.spawn(|| ours.create_dir_all("/a/f"));
                assert!(full.wait_entered(LIMIT));
                if file {
                    other.write("/a/f", b"file").unwrap();
                }
                drop(full);
                call.join().unwrap().unwrap_err()
            });
            assert_eq!(error.raw_os_error(), Some(libc::ENOSPC), "{file}");
        }
        // The look for space, after a file was found in the place.
        for dir in [true, false] {
            // -DER_NOSPACE
            let full = mem.pause_failing("daos_obj_update", -1007);
            let made = std::thread::scope(|s| {
                let call = s.spawn(|| ours.create_dir_all("/a/f"));
                assert!(full.wait_entered(LIMIT));
                other.remove_file("/a/f").unwrap();
                if dir {
                    other.create_dir("/a/f").unwrap();
                }
                drop(full);
                call.join().unwrap()
            });
            if dir {
                made.unwrap();
                other.remove_dir("/a/f").unwrap();
                other.write("/a/f", b"file").unwrap();
            } else {
                assert_eq!(made.unwrap_err().raw_os_error(), Some(libc::ENOSPC));
            }
        }
    }

    /// What failed before the directory was found is reported, although another
    /// client has made the directory.
    #[test]
    fn a_failure_before_the_directory_is_found_is_reported() {
        let (mem, ours, other) = clients(&ConnectOptions::new("p", "c"));
        let full = -DerCode::NOSPACE.0;
        for (update, op, passed, rc, expected) in [
            // The handle of the file that was there first.
            (full, "dfs_release", 1, libc::EIO, libc::EIO),
            (full, "daos_obj_close", 0, -DerCode::IO.0, libc::EIO),
            // This is not about space.
            (-DerCode::TIMEDOUT.0, "", 0, 0, libc::ETIMEDOUT),
        ] {
            other.write("/a/f", b"file").unwrap();
            if !op.is_empty() {
                mem.fail_nth(op, passed, rc, 1);
            }
            let update = mem.pause_failing("daos_obj_update", update);
            let made = std::thread::scope(|s| {
                let call = s.spawn(|| ours.create_dir_all("/a/f"));
                assert!(update.wait_entered(LIMIT));
                other.remove_file("/a/f").unwrap();
                other.create_dir("/a/f").unwrap();
                drop(update);
                call.join().unwrap()
            });
            assert_eq!(made.unwrap_err().raw_os_error(), Some(expected), "{op}");
            mem.clear_faults();
            other.remove_dir("/a/f").unwrap();
        }
        // The first error counts, also for the handle of the root directory.
        other.write("/f", b"file").unwrap();
        mem.fail_next("dfs_obj2id", libc::EACCES);
        mem.fail_nth("dfs_release", 2, libc::EIO, 1);
        let e = ours.create_dir_all("/f").unwrap_err();
        assert_eq!(e.raw_os_error(), Some(libc::EACCES), "{e}");
        let released = mem.log_of("dfs_release");
        assert_eq!(released.last().unwrap().returned, Some(libc::EIO));
    }

    /// The link changes in every attempt.
    #[test]
    fn a_move_gives_up_when_the_link_never_stays() {
        // As documented.
        const ATTEMPTS: usize = 4;
        let options = ConnectOptions::new("p", "c").consistency(Consistency::Balanced);
        let (mem, ours, other) = clients(&options);
        two_versions(&other);
        mem.symlink(&other, "/current", "v1");
        let both = || (state(&other, "/v1"), state(&other, "/v2"));
        let before = both();
        let open = mem.open_objects();
        let mut walk = mem.pause_next("dfs_lookup");
        let error = std::thread::scope(|s| {
            let moved = s.spawn(|| ours.rename("/current/x", "/current/y"));
            // Both paths are resolved twice in each attempt. The link changes
            // in between.
            for lookup in 0..4 * ATTEMPTS {
                assert!(walk.wait_entered(LIMIT));
                if lookup % 4 == 2 {
                    other.remove_file("/current").unwrap();
                    mem.symlink(&other, "/current", ["v2", "v1"][lookup / 4 % 2]);
                }
                if lookup + 1 < 4 * ATTEMPTS {
                    walk = mem.pause_next("dfs_lookup");
                }
            }
            drop(walk);
            moved.join().unwrap().unwrap_err()
        });
        assert!(error.is_transient(), "{error}");
        assert_eq!(error.raw_os_error(), Some(libc::EAGAIN), "{error}");
        assert_eq!(mem.calls("dfs_move"), 0);
        assert_eq!(mem.open_objects(), open);
        assert_eq!(both(), before);
    }

    /// The directory and the one above it go away between the look at the entry
    /// and the opening of the tree. A link has the name of the upper one then.
    #[test]
    fn a_tree_that_went_away_is_not_looked_for_behind_a_link() {
        for call in [Dfs::remove_dir_all, Dfs::remove_all] {
            for (line, consistency) in [
                (sys::Line::V26, Consistency::Balanced),
                (sys::Line::V28, Consistency::Relaxed),
            ] {
                let options = ConnectOptions::new("p", "c").consistency(consistency);
                let (mem, ours, other) = clients_on(line, &options);
                other.create_dir_all("/p/x").unwrap();
                other.write("/safe/x/keep", b"kept").unwrap();
                // For `/p`, for the look at `x` and to open it.
                let mut lookup = mem.pause_next("dfs_lookup_rel");
                let error = std::thread::scope(|s| {
                    let removal = s.spawn(|| call(&ours, "/p/x"));
                    for _ in 0..2 {
                        assert!(lookup.wait_entered(LIMIT));
                        lookup = mem.pause_next("dfs_lookup_rel");
                    }
                    assert!(lookup.wait_entered(LIMIT));
                    other.remove_dir("/p/x").unwrap();
                    other.remove_dir("/p").unwrap();
                    mem.symlink(&other, "/p", "safe");
                    drop(lookup);
                    removal.join().unwrap().unwrap_err()
                });
                assert_eq!(error.raw_os_error(), Some(libc::ENOENT), "{error}");
                assert_eq!(other.read("/safe/x/keep").unwrap(), b"kept");
            }
        }
    }

    /// The link changes after the look at the entry has begun. What has the
    /// name in the new directory stays, whether it is of the same kind or not.
    #[test]
    fn a_removal_removes_the_entry_it_has_looked_at() {
        type Make = fn(&Dfs, &str);
        let file: Make = |d, p| d.write(p, b"kept").unwrap();
        let empty: Make = |d, p| d.create_dir(p).unwrap();
        let tree: Make = |d, p| d.write(&format!("{p}/a/b"), b"kept").unwrap();
        type Call = fn(&Dfs, &str) -> Result<()>;
        let calls: [(&str, Call, Make, Make); 10] = [
            ("remove_file", Dfs::remove_file, file, empty),
            ("remove_file", Dfs::remove_file, file, file),
            ("remove_dir", Dfs::remove_dir, empty, file),
            ("remove_dir", Dfs::remove_dir, empty, empty),
            ("remove_dir_all", Dfs::remove_dir_all, tree, file),
            ("remove_dir_all", Dfs::remove_dir_all, tree, tree),
            ("remove_all", Dfs::remove_all, file, file),
            ("remove_all", Dfs::remove_all, file, tree),
            ("remove_all", Dfs::remove_all, tree, file),
            ("remove_all", Dfs::remove_all, tree, tree),
        ];
        for (name, call, first, second) in calls {
            each_mount(|mem, ours, other, what| {
                if name == "remove_all" && is_without_a_look(ours) {
                    return;
                }
                other.create_dir("/v1").unwrap();
                other.create_dir("/v2").unwrap();
                first(other, "/v1/x");
                second(other, "/v2/x");
                mem.symlink(other, "/current", "v1");
                let kept = state(other, "/v2");
                let parent = mem.pause_next("dfs_lookup");
                std::thread::scope(|s| {
                    let removal = s.spawn(|| call(ours, "/current/x"));
                    assert!(parent.wait_entered(LIMIT), "{name}, {what}");
                    // The link and `v1` are looked up before the entry.
                    let on_the_way = [
                        mem.pause_next("dfs_lookup_rel"),
                        mem.pause_also("dfs_lookup_rel"),
                    ];
                    let entry = mem.pause_also("dfs_lookup_rel");
                    drop(parent);
                    drop(on_the_way);
                    assert!(entry.wait_entered(LIMIT), "{name}, {what}");
                    other.remove_file("/current").unwrap();
                    mem.symlink(other, "/current", "v2");
                    drop(entry);
                    removal.join().unwrap().unwrap();
                });
                assert_eq!(state(other, "/v2"), kept, "{name}, {what}");
                assert_eq!(state(other, "/v1"), [], "{name}, {what}");
            });
        }
    }

    /// What a call that changes something has found on a path is also what the
    /// calls that only read find afterwards.
    #[test]
    fn a_read_finds_what_was_written_through_a_new_link() {
        let (mem, ours, other) = clients(&ConnectOptions::new("p", "c"));
        other.write("/p/x", b"old").unwrap();
        other.create_dir("/new").unwrap();
        assert_eq!(ours.read("/p/x").unwrap(), b"old");
        move_unnoticed(&elsewhere(&mem), "/p", "/old");
        mem.symlink(&other, "/p", "/new");
        ours.write("/p/x", b"new").unwrap();
        assert_eq!(ours.read("/p/x").unwrap(), b"new");
        assert_eq!(other.read("/old/x").unwrap(), b"old");
        // The same when the call fails because the path is gone.
        ours.write("/q/x", b"q").unwrap();
        ours.metadata("/q/x").unwrap();
        move_unnoticed(&elsewhere(&mem), "/q", "/gone");
        assert!(ours.remove_file("/q/x").unwrap_err().is_not_found());
        assert!(!ours.exists("/q/x").unwrap());
    }

    /// A file on the path ends the lookup of the parent, with the same answer
    /// as from `dfs_lookup`.
    #[test]
    fn a_file_on_the_path_is_no_directory() {
        for cached in [0, 1024] {
            let options = ConnectOptions::new("p", "c").dir_cache_capacity(cached);
            let (mem, ours, _other) = clients(&options);
            ours.write("/d/f", b"file").unwrap();
            let open = mem.open_objects();
            for (path, errno) in [("/d/f/x", libc::ENOTDIR), ("/d/f/g/x", libc::ENOENT)] {
                match ours.remove_file(path).unwrap_err() {
                    Error::Dfs { op, errno: e, .. } => {
                        assert_eq!((op, e), ("dfs_lookup", errno), "{path}, room for {cached}")
                    }
                    e => panic!("{path}: {e}"),
                }
                let error = ours.write(path, b"below").unwrap_err();
                assert_eq!(error.raw_os_error(), Some(libc::ENOTDIR), "{path}: {error}");
            }
            assert_eq!(mem.open_objects(), open);
        }
    }

    /// A handle on the way that cannot be released is an error, but not in
    /// place of an earlier one.
    #[test]
    fn a_failed_release_on_the_way_is_reported() {
        let (mem, ours, _other) = clients(&ConnectOptions::new("p", "c"));
        ours.write("/a/b/f", b"f").unwrap();
        for (path, passed, op, errno) in [
            ("/a/b/f", 0, "dfs_release", libc::EIO),
            ("/a/none/f", 0, "dfs_lookup", libc::ENOENT),
            // After `f` was found, which is no directory.
            ("/a/b/f/g", 1, "dfs_release", libc::EIO),
        ] {
            mem.fail_nth("dfs_release", passed, libc::EIO, 1);
            match ours.remove_file(path).unwrap_err() {
                Error::Dfs {
                    op: o, errno: e, ..
                } => assert_eq!((o, e), (op, errno), "{path}"),
                e => panic!("{path}: {e}"),
            }
        }
        mem.fail_nth("dfs_lookup_rel", 1, libc::EACCES, 1);
        mem.fail_next("dfs_release", libc::EIO);
        let error = ours.remove_file("/a/b/f").unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EACCES), "{error}");
        assert_eq!(ours.read("/a/b/f").unwrap(), b"f");
        // Without the object id the directory is looked up in the other way.
        let whole = mem.calls("dfs_lookup");
        ours.write("/a/b/f", b"usual").unwrap();
        let usual = mem.calls("dfs_lookup") - whole;
        mem.fail_next("dfs_obj2id", libc::EACCES);
        ours.write("/a/b/f", b"new").unwrap();
        assert_eq!(mem.calls("dfs_lookup") - whole, 2 * usual + 1);
        assert_eq!(ours.read("/a/b/f").unwrap(), b"new");
        mem.fail_next("dfs_obj2id", libc::EACCES);
        mem.fail_next("dfs_release", libc::EIO);
        let error = ours.write("/a/b/f", b"newer").unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EACCES), "{error}");
        assert_eq!(ours.read("/a/b/f").unwrap(), b"new");
    }

    /// The same on a path that is resolved as a whole.
    #[test]
    fn a_failed_release_behind_a_link_is_reported() {
        let options = ConnectOptions::new("p", "c").dir_cache_capacity(0);
        let (mem, ours, _other) = clients(&options);
        ours.write("/a/b/f", b"f").unwrap();
        mem.symlink(&ours, "/l", "a");
        // The link, `a` and the root.
        for passed in 0..3 {
            mem.fail_nth("dfs_release", passed, libc::EIO, 1);
            match ours.remove_file("/l/b/f").unwrap_err() {
                // Only the release of `f` itself reports a path.
                Error::Dfs {
                    op, errno, path, ..
                } => {
                    let expected = ("dfs_release", libc::EIO, None);
                    assert_eq!((op, errno, path), expected, "{passed}")
                }
                e => panic!("{passed}: {e}"),
            }
            assert_eq!(ours.read("/l/b/f").unwrap(), b"f", "{passed}");
        }
        // The read of the length or of the value fails, and then the release of
        // the link. The first error counts.
        for passed in 0..2 {
            mem.fail_nth("dfs_get_symlink_value", passed, libc::EACCES, 1);
            mem.fail_next("dfs_release", libc::EIO);
            let (before, created) = (mem.log().len(), mem.objects_created());
            match ours.remove_file("/l/b/f").unwrap_err() {
                Error::Dfs { op, errno, .. } => {
                    let expected = ("dfs_get_symlink_value", libc::EACCES);
                    assert_eq!((op, errno), expected, "{passed}")
                }
                e => panic!("{passed}: {e}"),
            }
            // There are two handles: the link and the root.
            assert_eq!(mem.objects_created() - created, 2, "{passed}");
            let calls = mem.log().split_off(before);
            let ended: Vec<_> = calls
                .iter()
                .filter(|c| ["dfs_get_symlink_value", "dfs_release"].contains(&c.op))
                .filter_map(|c| Some((c.op, c.cookie, c.returned?)))
                .collect();
            let (link, root) = (ended[0].1, ended[ended.len() - 1].1);
            assert_ne!(link, root, "{passed}");
            let mut expected = vec![("dfs_get_symlink_value", link, 0); passed as usize];
            expected.extend([
                ("dfs_get_symlink_value", link, libc::EACCES),
                ("dfs_release", link, libc::EIO),
                ("dfs_release", root, 0),
            ]);
            assert_eq!(ended, expected);
        }
        // This finds neither of the two errors again.
        ours.remove_file("/l/b/f").unwrap();
    }

    /// Only a parent that is missing makes a call create directories, not an
    /// entry that goes missing meanwhile.
    #[test]
    fn a_missing_entry_is_not_taken_for_a_missing_parent() {
        for cached in [0, 1024] {
            let options = ConnectOptions::new("p", "c").dir_cache_capacity(cached);
            let (mem, ours, _other) = clients(&options);
            ours.create_dir_all("/p/d").unwrap();
            let made = mem.calls("dfs_mkdir");
            // The file of the name was removed while libdfs opened it.
            // Its parent is a link, in whose place no directory can be made.
            mem.symlink(&ours, "/l", "p");
            mem.fail_next("dfs_open", libc::ENOENT);
            ours.write("/l/x", b"new").unwrap();
            assert_eq!(ours.read("/p/x").unwrap(), b"new");
            // The directory was there at the first look and not at the second.
            // `/p` is looked up before them.
            mem.fail_nth("dfs_lookup_rel", 2, libc::ENOENT, 1);
            let error = ours.create_dir_all("/p/d").unwrap_err();
            assert!(error.is_not_found(), "{error}");
            assert_eq!(mem.calls("dfs_mkdir"), made);
        }
    }

    #[test]
    fn the_root_directory_is_cached() {
        let (mem, ours, _other) = clients(&ConnectOptions::new("p", "c"));
        let lookups = || mem.calls("dfs_lookup") + mem.calls("dfs_lookup_rel");
        let before = lookups();
        drop(ours.read_dir("/").unwrap());
        assert_eq!(lookups(), before + 1);
        drop(ours.read_dir("").unwrap());
        assert_eq!(lookups(), before + 1);
    }

    /// Two listings through one handle begin at the start each, also after a
    /// move that empties the cache.
    #[test]
    fn the_root_is_listed_anew_every_time() {
        let options = ConnectOptions::new("p", "c").consistency(Consistency::Balanced);
        let (_mem, ours, _other) = clients(&options);
        let names = || {
            let list = ours.read_dir("/").unwrap();
            let mut names: Vec<_> = list.map(|e| e.unwrap().path()).collect();
            names.sort();
            names
        };
        ours.create_dir("/a").unwrap();
        ours.create_dir("/b").unwrap();
        assert_eq!(names(), ["/a", "/b"]);
        assert_eq!(names(), ["/a", "/b"]);
        ours.rename_dir("/a", "/c").unwrap();
        assert_eq!(names(), ["/b", "/c"]);
        assert_eq!(names(), ["/b", "/c"]);
    }

    #[test]
    fn only_a_path_without_links_is_cached() {
        let (mem, ours, other) = clients(&ConnectOptions::new("p", "c"));
        two_versions(&other);
        mem.symlink(&other, "/current", "v1");
        let lookups = || mem.calls("dfs_lookup") + mem.calls("dfs_lookup_rel");
        let cost = |path: &str| {
            let before = lookups();
            ours.metadata(path).unwrap();
            lookups() - before
        };
        // One request for each directory of the path, and none from then on.
        assert_eq!(cost("/v1/tree/a/b"), 3);
        assert_eq!(cost("/v1/tree/a/b"), 0);
        // One finds the link. Then the path is resolved from the root, with the
        // link and three directories, every time.
        assert_eq!(cost("/current/tree/a/b"), 6);
        assert_eq!(cost("/current/tree/a/b"), 6);
        let open = mem.open_objects();
        assert_eq!(cost("/current/tree/a/b"), 6);
        assert_eq!(mem.open_objects(), open);

        // A missing directory is not looked for twice.
        let before = lookups();
        assert!(ours.metadata("/v1/tree/none/x").unwrap_err().is_not_found());
        assert_eq!(lookups(), before + 3);

        // What does not lead to a directory fails as `dfs_lookup` does.
        for (path, errno) in [("/none/x", libc::ENOENT), ("/v1/x/y", libc::ENOTDIR)] {
            match ours.metadata(path) {
                Err(Error::Dfs {
                    op: "dfs_lookup",
                    errno: got,
                    ..
                }) => assert_eq!(got, errno, "{path}"),
                other => panic!("{path}: {other:?}"),
            }
        }
        assert_eq!(mem.open_objects(), open);

        // A handle on the way that cannot be released is reported, and the
        // others are.
        mem.fail_next("dfs_release", libc::EIO);
        let error = ours.metadata("/v2/tree/a/b").unwrap_err();
        assert!(
            matches!(
                &error,
                Error::Dfs {
                    op: "dfs_release",
                    ..
                }
            ),
            "{error}"
        );
        assert!(mem.open_objects() <= open + 1);

        // Without the function that shows links the path is not left to libdfs.
        mem.set_absent("dfs_lookup_rel", true);
        match ours.metadata("/v2/tree/a/b") {
            Err(Error::MissingSymbol { name, .. }) => assert_eq!(name, "dfs_lookup_rel"),
            other => panic!("{other:?}"),
        }
    }
}
