// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Containers: [`Container`], creation ([`ContainerCreate`]), properties and
//! snapshots.

mod create;
mod prop;

pub use create::{ContainerCreate, Layout, RedundancyLevel};
pub use prop::Properties;

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use crate::conn::{require, Access, ContConn, Health};
use crate::dfs::{Dfs, MountOptions};
use crate::error::{Error, Result};
use crate::pool::Pool;
use crate::sys::api::{Group, Raw};
use crate::sys::{self, daos_anchor_t, daos_handle_t};
use crate::uuid::Uuid;

/// Options of [`Container::open_with`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ContainerOptions {
    /// Pool label or UUID string.
    pub pool: String,
    /// Container label or UUID string.
    pub container: String,
    /// DAOS system name; `None` = the default system.
    pub sys_name: Option<String>,
    /// Access mode of the container and of its pool connection; default
    /// read-write.
    pub access: Access,
}

impl ContainerOptions {
    /// Options for `pool` and `container`: read-write, default system.
    pub fn new(pool: impl Into<String>, container: impl Into<String>) -> Self {
        ContainerOptions {
            pool: pool.into(),
            container: container.into(),
            sys_name: None,
            access: Access::ReadWrite,
        }
    }

    /// Set the DAOS system name.
    pub fn sys_name(mut self, name: impl Into<String>) -> Self {
        self.sys_name = Some(name.into());
        self
    }

    /// Set the access mode.
    pub fn access(mut self, access: Access) -> Self {
        self.access = access;
        self
    }
}

/// A container connection (`daos_cont_open`). Cheap to clone.
///
/// All clones, a [`Dfs`] mount of the same container and access mode, and every object,
/// key-value and array handle opened through it share one container handle. A
/// container given once by its label and once by its UUID counts as two.
///
/// A connection is bound to the container that was opened, not to its label:
/// if another process renames the container, or destroys it and creates a
/// new one under the same label, this connection still refers to the one it
/// opened.
///
/// Objects created through a `Container` in a POSIX container are invisible
/// to DFS, and a DFS consistency check may report or remove them. Use a
/// separate container for object data unless you know what you are doing.
///
/// ```no_run
/// # fn main() -> Result<(), daos::Error> {
/// unsafe { daos::init(&daos::InitOptions::default())? };
/// let cont = daos::Container::open("tank", "data")?;
/// let info = cont.query()?;
/// println!("{} has {} open handles", cont.uuid(), info.open_handles);
/// cont.close(std::time::Duration::from_secs(10))?;
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct Container {
    pub(crate) conn: Arc<ContConn>,
}

impl fmt::Debug for Container {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Container")
            .field("pool", &self.conn.pool_name)
            .field("name", &self.conn.name)
            .field("uuid", &self.conn.uuid)
            .field("access", &self.conn.access)
            .finish()
    }
}

/// Result of [`Container::query`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ContainerInfo {
    /// Container UUID.
    pub uuid: Uuid,
    /// Epoch of the latest snapshot (0 when there is none).
    pub latest_snapshot: u64,
    /// Open handles of the container, over all clients.
    pub open_handles: u32,
    /// Number of snapshots.
    pub snapshots: u32,
    /// Hybrid logical clock time of the last metadata open.
    pub metadata_open_time: u64,
    /// Hybrid logical clock time of the last metadata change.
    pub metadata_modify_time: u64,
}

/// A container snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub struct Snapshot {
    /// Epoch of the snapshot.
    pub epoch: u64,
}

impl Container {
    pub(crate) fn from_conn(conn: Arc<ContConn>) -> Container {
        Container { conn }
    }

    /// Open (or share) a container read-write on the default system.
    /// Requires a completed [`init`](crate::init). The container must exist.
    pub fn open(pool: &str, container: &str) -> Result<Container> {
        // Before the options allocate, as in `Dfs::connect`.
        crate::runtime::runtime()?;
        Self::open_with(&ContainerOptions::new(pool, container))
    }

    /// Open with options. A live connection with the same pool string,
    /// container string and access mode is shared, also with a [`Dfs`] mount
    /// of that key.
    pub fn open_with(options: &ContainerOptions) -> Result<Container> {
        let rt = crate::runtime::runtime()?;
        Self::open_on(&rt.backend, options)
    }

    /// Open on an in-memory backend (feature `mock`).
    #[cfg(feature = "mock")]
    pub fn open_mock(
        backend: Arc<crate::mock::MemDfs>,
        options: &ContainerOptions,
    ) -> Result<Container> {
        let backend = backend.of_this_process()?;
        backend.ensure_init()?;
        let raw: Arc<dyn Raw> = backend;
        Self::open_on(&raw, options)
    }

    fn open_on(backend: &Arc<dyn Raw>, options: &ContainerOptions) -> Result<Container> {
        let has_nul = |s: &str| s.as_bytes().contains(&0);
        if has_nul(&options.pool)
            || has_nul(&options.container)
            || options.sys_name.as_deref().is_some_and(has_nul)
        {
            return Err(Error::InvalidArgument(
                "pool, container and system names must not contain NUL",
            ));
        }
        let conn = backend.registry().container(
            backend,
            &options.pool,
            &options.container,
            options.sys_name.as_deref(),
            options.access,
        )?;
        Ok(Container { conn })
    }

    /// The pool connection this container was opened on.
    pub fn pool(&self) -> Result<Pool> {
        self.conn.stamp.check()?;
        Ok(Pool::from_conn(self.conn.pool()?))
    }

    /// The string given at open (label or UUID string).
    pub fn name(&self) -> &str {
        &self.conn.name
    }

    /// Container UUID (the stable identity).
    pub fn uuid(&self) -> Uuid {
        self.conn.uuid
    }

    /// Access mode of this connection.
    pub fn access(&self) -> Access {
        self.conn.access
    }

    /// The container handle cookie, for diagnostics and logs. It is valid
    /// only while this connection is open and must not be closed by the
    /// caller.
    pub fn as_raw(&self) -> u64 {
        self.conn.coh.cookie
    }

    pub(crate) fn backend(&self) -> &dyn Raw {
        self.conn.backend.as_ref()
    }

    pub(crate) fn coh(&self) -> daos_handle_t {
        self.conn.coh
    }

    /// Container information (`daos_cont_query`).
    pub fn query(&self) -> Result<ContainerInfo> {
        require(self.backend(), Group::PoolCont)?;
        let _pass = self.conn.enter()?;
        let mut info = sys::daos_cont_info_t::default();
        // SAFETY: live handle (gate held); info is a local; prop NULL; ev NULL.
        let rc = unsafe {
            self.backend().daos_cont_query(
                self.coh(),
                &mut info,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
        if rc != 0 {
            return Err(self
                .conn
                .noted(Error::daos_at("daos_cont_query", rc, self.conn.target())));
        }
        Ok(ContainerInfo {
            uuid: Uuid::from_bytes(info.ci_uuid),
            latest_snapshot: info.ci_lsnapshot,
            open_handles: info.ci_nhandles,
            snapshots: info.ci_nsnapshots,
            metadata_open_time: info.ci_md_otime,
            metadata_modify_time: info.ci_md_mtime,
        })
    }

    /// Container properties (`daos_cont_query` with a property list
    /// allocated by libdaos; copied out and freed before returning).
    pub fn properties(&self) -> Result<Properties> {
        require(self.backend(), Group::PoolCont)?;
        let _pass = self.conn.enter()?;
        prop::query(self.backend(), self.coh(), &self.conn.target()).map_err(|e| self.conn.noted(e))
    }

    /// Create an unnamed snapshot of the current state
    /// (`daos_cont_create_snap`). Named snapshots are not offered: the DAOS
    /// client returns `DER_NOSYS` for them.
    pub fn create_snapshot(&self) -> Result<Snapshot> {
        require(self.backend(), Group::PoolCont)?;
        let _pass = self.conn.enter()?;
        let mut epoch: u64 = 0;
        // SAFETY: live handle; out-pointer to a local; name NULL; ev NULL.
        let rc = unsafe {
            self.backend().daos_cont_create_snap(
                self.coh(),
                &mut epoch,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
        if rc != 0 {
            return Err(self.conn.noted(Error::daos_at(
                "daos_cont_create_snap",
                rc,
                self.conn.target(),
            )));
        }
        Ok(Snapshot { epoch })
    }

    /// Epochs of the container's snapshots (`daos_cont_list_snap`).
    pub fn list_snapshots(&self) -> Result<Vec<Snapshot>> {
        require(self.backend(), Group::PoolCont)?;
        let _pass = self.conn.enter()?;
        let mut cap: usize = 16;
        for _ in 0..8 {
            let mut epochs = vec![0u64; cap];
            let mut nr = cap as i32;
            let mut anchor = daos_anchor_t::new();
            // SAFETY: live handle; `epochs` holds `nr` entries; names NULL;
            // the anchor is a local; ev NULL.
            let rc = unsafe {
                self.backend().daos_cont_list_snap(
                    self.coh(),
                    &mut nr,
                    epochs.as_mut_ptr(),
                    std::ptr::null_mut(),
                    &mut anchor,
                    std::ptr::null_mut(),
                )
            };
            if rc != 0 {
                return Err(self.conn.noted(Error::daos_at(
                    "daos_cont_list_snap",
                    rc,
                    self.conn.target(),
                )));
            }
            let n = usize::try_from(nr).unwrap_or(0);
            if n > cap {
                // More snapshots than room: retry with the reported count.
                cap = n;
                continue;
            }
            epochs.truncate(n);
            let mut v: Vec<Snapshot> = epochs.into_iter().map(|epoch| Snapshot { epoch }).collect();
            v.sort();
            return Ok(v);
        }
        Err(Error::daos_at(
            "daos_cont_list_snap",
            -(crate::DerCode::TRUNC.value()),
            self.conn.target(),
        ))
    }

    /// Destroy the snapshot at `epoch` (`daos_cont_destroy_snap`).
    pub fn destroy_snapshot(&self, epoch: u64) -> Result<()> {
        require(self.backend(), Group::PoolCont)?;
        let _pass = self.conn.enter()?;
        let epr = sys::daos_epoch_range_t {
            epr_lo: epoch,
            epr_hi: epoch,
        };
        // SAFETY: live handle; epr by value; ev NULL.
        let rc = unsafe {
            self.backend()
                .daos_cont_destroy_snap(self.coh(), epr, std::ptr::null_mut())
        };
        if rc != 0 {
            return Err(self.conn.noted(Error::daos_at(
                "daos_cont_destroy_snap",
                rc,
                self.conn.target(),
            )));
        }
        Ok(())
    }

    /// Mount DFS on this container (a POSIX container) with default options,
    /// so with [`Consistency::Auto`](crate::Consistency::Auto).
    ///
    /// The live mount of the connection for the same consistency request is
    /// returned if there is one. A request for another mode, made with
    /// [`Container::mount_dfs_with`], is a mount of its own on the same
    /// container handle.
    ///
    /// Without a live mount, on a connection that is kept open for good (see
    /// [`Container::close`]), the error that keeps it open is returned and
    /// no mount is made. That check is made once, before `dfs_mount`; its
    /// retries on `ENOENT` are part of the same attempt. A live mount that
    /// another connection under the same strings made is never returned:
    /// this connection is then closing or closed, and the call returns
    /// [`Error::Closed`].
    pub fn mount_dfs(&self) -> Result<Dfs> {
        self.mount_dfs_with(&MountOptions::default())
    }

    /// The generation of this container connection: a number given to
    /// every mount, pool connection and container connection when it is
    /// made, never reused in the process. Clones share it; an open that
    /// returns the shared connection returns it too.
    pub fn generation(&self) -> u64 {
        self.conn.native.generation
    }

    /// True when this container connection or its pool connection was
    /// retired (see [`Container::retire`]).
    pub fn is_retired(&self) -> bool {
        self.conn.native.chain_retired()
    }

    /// Stop sharing this container connection: later opens of the same key
    /// make a new connection (a higher
    /// [`generation`](Container::generation)) instead of returning this one,
    /// and its DFS mounts read retired as well. This connection keeps
    /// working as long as its handle does, and is closed as before
    /// ([`Container::close`], or the drop of its last reference). It gets no
    /// new DFS mount: [`Container::mount_dfs`] returns [`Error::Closed`].
    /// Retiring is never undone; a second call does nothing, and so does a
    /// call in a fork child. The pool connection is not retired.
    ///
    /// This is also the way out of a connection kept open for good (see
    /// [`Container::close`]): a new open of the key gets a new connection,
    /// while the old one stays open and keeps its error.
    pub fn retire(&self) {
        ContConn::retire(&self.conn);
    }

    /// Ask the servers whether they still know this container handle and,
    /// when needed, its pool handle.
    ///
    /// `daos_cont_query` runs on the container handle. When it succeeds,
    /// the result is [`Health::Ok`] and the mark that a failed call left on
    /// this connection is cleared (a mark made while the query ran stays);
    /// when the pool connection is marked too, `daos_pool_query` runs as
    /// well. Such a mark is left by a libdaos call that returned
    /// `DER_NO_HDL`; a DFS call leaves none. When the container query returns
    /// `DER_NO_HDL`, `daos_pool_query` runs: a pool
    /// handle that the servers forgot gives [`Health::PoolHandleGone`] and
    /// retires the pool connection (see [`Pool::retire`]); otherwise the
    /// result is [`Health::ContainerHandleGone`] and this container
    /// connection is retired. Any other failure of a query is returned as
    /// it is and retires nothing.
    ///
    /// Threads that probe the same connection at the same time share one
    /// query and its result. [`Error::Closed`] after the connection was
    /// closed, without a query; [`Error::Forked`] in a fork child.
    ///
    /// The crate also probes by itself, at most once per connection and
    /// request, before it hands a marked connection to a new user or opens
    /// a container or mount on it; ordinary calls never probe.
    pub fn probe(&self) -> Result<Health> {
        ContConn::probe(&self.conn)
    }

    /// Mount DFS with options. A live mount with the same
    /// [`MountOptions::consistency`] is returned as it is; the other options
    /// apply only when a new mount is made. Check
    /// [`Dfs::effective_consistency`] before relying on a mode.
    pub fn mount_dfs_with(&self, options: &MountOptions) -> Result<Dfs> {
        self.conn.stamp.check()?;
        // Before the pool lease is read: after a shutdown it is gone, and
        // the caller is told about the shutdown.
        let req = self.conn.backend.registry().request()?;
        let sys = self.conn.pool()?.sys_name.clone();
        let mount = crate::dfs::mount_on_for(&req, &self.conn, sys, options)?;
        Ok(Dfs { mount })
    }

    /// Close this container connection for every view. A successful close
    /// unmounts the DFS mount of this container and access mode, closes every
    /// object, key-value and array handle opened through it, then runs
    /// `daos_cont_close` and gives up the pool lease. Later calls that need
    /// one of these handles return [`Error::Closed`]; a key iterator may first
    /// hand out keys it had already read. Idempotent. Dropping every view
    /// without `close` closes quietly.
    ///
    /// The timeout bounds the waiting only: for running calls, for open
    /// transactions and for unmounts that other threads run. An unmount this
    /// call started runs to its end, also past the deadline.
    ///
    /// While the close waits, new calls on the container are refused with
    /// [`Error::Closed`]. New calls on its DFS mount are refused from when
    /// the close installs its hold, after its first successful process check
    /// of the mount, until it drops that hold on return; calls already
    /// running and releases of handles go on. After an error each of them
    /// accepts calls again when it is still open and its last waiting close
    /// has returned (for the mount, a waiting [`Dfs::close`] counts too).
    ///
    /// The result is the first that applies:
    ///
    /// - [`Error::Forked`] from the process check at entry; nothing is
    ///   touched.
    /// - An error that keeps the connection open for the rest of the
    ///   process, with its pool connection, returned at once and before any
    ///   `Busy`: the `dfs_umount` error of the oldest mount that could not
    ///   be unmounted; else [`Error::Forked`] (`current_pid` 0) of the
    ///   oldest mount whose last user was dropped while the process could
    ///   not be confirmed; else the error of the first transaction that was
    ///   not closed (the `daos_tx_close` error, or [`Error::Forked`]). When
    ///   the error existed before this call, nothing is touched. This call
    ///   can also make one: when its own unmount of the mount in use fails,
    ///   that mount is closed for its users and its files are released;
    ///   only the container stays open.
    /// - [`Error::Forked`] from the process check of the mount in use, when
    ///   the call was about to unmount it. That mount, its files and the
    ///   container stay as they were.
    /// - [`Error::Busy`] at the deadline, the same whether or not calls held
    ///   the container: open transactions (`transactions`); else DFS mounts
    ///   of the container that another thread is unmounting
    ///   (`open_connections`); else calls on the container, or on its DFS
    ///   mount (`in_flight`). The container, its objects and the mount in
    ///   use stay open, and another close of that mount may still hold it.
    ///   When nothing stands in the way any more at the deadline, the close
    ///   is tried once more instead.
    /// - After the container was closed, the first error of the cleanup:
    ///   the `daos_cont_close` error, the error of the pool release (a
    ///   failed process check, see below, or a `daos_pool_disconnect`
    ///   error), an error closing an object handle, a `dfs_release` error of
    ///   a mount this call unmounted.
    ///
    /// A mount that another thread closed meanwhile is not an error. A
    /// mount whose last [`Dfs`] was already gone, and whose own drop had not
    /// started its unmount yet, may be unmounted by this call on the way; it
    /// stays unmounted also when the call ends with `Busy` or `Forked`, and
    /// a `dfs_release` error of that unmount is reported only when this call
    /// closes the container.
    ///
    /// With more than one DFS mount in use: when the close returns `Busy`, or
    /// `Forked` from the check of a mount, this call has unmounted none of the
    /// mounts that have users. Once it has begun to unmount them and an unmount
    /// fails, the mounts unmounted before it stay unmounted, and this call does not
    /// try the later ones.
    ///
    /// When the mounts cannot be examined by the deadline (the list is held
    /// by another thread, one that examines it included, or mounts are still
    /// being added or removed), the result is an error of the second kind
    /// already seen by this call, else a `Busy` with only `in_flight`, or
    /// with no count; the order above is not promised then.
    ///
    /// On an inherited handle `close` returns [`Error::Forked`] before any
    /// DAOS call when the process check at entry fails. It also returns that
    /// error when, during cleanup, the container held the last reference of
    /// its pool connection and this process cannot be confirmed as the one
    /// that connected it: the disconnect is skipped, and the container close
    /// already done is not undone.
    ///
    /// A connection whose close by [`close_all`](crate::close_all) panicked
    /// is kept open for good: `close` returns [`Error::Busy`] with all counts
    /// 0 at once and touches nothing. Such a connection does not close on a
    /// retry, although [`Error::is_transient`] is true for every `Busy`.
    pub fn close(&self, timeout: Duration) -> Result<()> {
        self.conn.close(timeout)
    }

    /// True after a successful [`Container::close`], and in a fork child.
    pub fn is_closed(&self) -> bool {
        !self.conn.is_usable()
    }
}
