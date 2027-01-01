// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Pool and container connections owned by the crate, and the process-wide
//! registry that shares them.
//!
//! A [`PoolConn`] is one `daos_pool_connect` handle, a [`ContConn`] one
//! `daos_cont_open` handle on top of a pool connection, and a DFS mount
//! (`crate::dfs::Mount`) one `dfs_mount` on top of a container connection.
//! Each layer holds an `Arc` of the layer below (a lease). When the last
//! lease of a connection goes, the connection is closed: the container
//! before its pool, which is the order libdaos requires (`daos_cont_close`
//! returns `-DER_BUSY` while objects of the container are open,
//! `daos_pool_disconnect` while containers of the pool are open).
//!
//! Each connection also has a close gate (see `crate::gate`): every call that
//! passes its handle to libdaos holds the gate shared, and an explicit
//! `close` takes it exclusively. After an explicit close the handle is gone
//! for every view, and later calls return [`Error::Closed`].
//!
//! # Container connections and their mounts
//!
//! A container connection lists every DFS mount of it that is not
//! unmounted, oldest first, and holds each listed mount strongly; a listed
//! mount holds a lease of the connection. The cycle is cut when `dfs_umount`
//! of the mount succeeds: only then does the thread that ran it take the
//! mount out of the list and give up the lease. A mount whose unmount
//! failed, or that was dropped
//! while the process could not be confirmed, stays listed with its lease for
//! the rest of the process. So does the connection of a transaction that
//! was not closed: it keeps one reference of the connection for good.
//!
//! Each mount has one atomic state (`state`): mounted, unmounting (one
//! thread is inside its teardown), unmounted, failed (with the errno of
//! `dfs_umount`) or orphaned (with the recorded process id). Mounted leaves
//! by one exchange, so one thread runs the teardown: the drop of the last
//! user of the mount, or an explicit close (of the mount or of the
//! container) that holds the mount gate exclusively. The connection's
//! native handle has a state of its own (`life`): open, closing, closed, or
//! kept open for the rest of the process.
//!
//! Users rule: a call into libdfs for a mount is made by a thread that holds
//! a user handle of it (`crate::dfs::MountRef`), with two exceptions that
//! rest on the exchange instead: the teardown run by the drop of the last
//! user, and the teardown started by a container close. So when no user is
//! left, no call of the mount runs or can start, and the one teardown has
//! the mount to itself.
//!
//! Lease rule: a container connection whose last reference goes has no
//! listed mount and no transaction left open, so its drop or release never
//! closes the native handle under a mount or a transaction. Holding a mount
//! never starts or delays its unmount.
//!
//! A container close takes its gate exclusively and decides from the mount
//! states, the open transactions and the transaction fault, read so that
//! the verdict drawn from them held at one instant: an error that keeps the
//! connection open is
//! returned at once; open transactions or mounts being unmounted make it
//! wait; otherwise it unmounts the mounts that are still mounted, and closes
//! the handle when every mount is unmounted. A mount without a user (the
//! strong count of its users' handle reads 0, which is final) is unmounted
//! first, oldest first. With one mount in use, its gate is tried once. With
//! several, every mount gate is tried once, in list order, and every users'
//! handle is taken before the first unmount; then they are unmounted in
//! order, and the first failed `dfs_umount` ends the call.
//!
//! Lock order, outermost first: the container gate, the mount gates (tried,
//! never blocked on, in list order, under the container gate), the mount
//! list of the connection (tried by a close), then the leaf mutexes (the
//! container lease of a mount, its handle table and directory cache, the
//! pool lease of a connection, the probe slot of a connection, the result of
//! a probe round, the helper's queue, the state of a `close_all` call), none
//! of which is held across another lock, a DAOS call or the drop of a
//! handle. The registry lock stands apart: it is never held across a gate, a
//! list lock, a DAOS call, a probe, a wait for a probe round, the drop of a
//! connection or a wait for the helper thread.
//!
//! # Admission
//!
//! A public connect, open or mount takes the admission epoch once, at its
//! first check, and every lookup it causes (nested ones included) checks
//! that admission is still open with that epoch: at the first look, after a
//! wait for a reserved key, after a probe, after a failed creation and
//! before the publication. `close_all` closes admission and raises the
//! epoch, so a request that began before it gets [`Error::ShuttingDown`];
//! a value it had created is recorded, then closed again while its key is
//! still reserved. Outermost creations are counted, so that `close_all` can
//! wait for them.
//!
//! The registry keys pools by `(pool string, access mode)` and containers and
//! mounts by `(pool string, container string, access mode)`. A request for a
//! key with a live entry returns that entry. Label and UUID strings of the
//! same pool or container are different keys. The registry lock is never held
//! during a DAOS call: a connect in progress reserves its key, and a second
//! request for the same key waits for it. A connection upgraded from the
//! registry under the lock is dropped only after the lock is released, since
//! dropping the last reference closes it.
//!
//! One DAOS system per process: the first successful connect fixes it.
//!
//! # Records, generations and retirement
//!
//! Every pool and container connection has a record (`Native`) that outlives
//! it: its generation, its parent's record, the state of the native handle,
//! and for a container the number of DFS mounts not unmounted and of
//! unmounts that succeeded. The registry keeps the record of every native
//! handle that was opened, next to a weak pointer of its connection, until
//! the handle reads closed; a handle kept open for good stays listed.
//! Mounts, containers and pools get a generation number at creation, never
//! reused.
//!
//! A retired connection or mount is not handed to new users. It keeps
//! working as long as its native handle does, and it is closed as before.
//! Retired is read up the chain: a mount reads retired when it, its
//! container or its pool was retired. Retiring removes from the reuse maps
//! only the entry that points at that very value, so a late retire of an
//! old generation cannot touch its successor. A child made while its parent
//! was retired is recorded and returned, but not shared; a retired parent
//! given by the caller gets no new child ([`Error::Closed`]).

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::ffi::CString;
use std::mem::ManuallyDrop;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, TryLockError, Weak};
use std::time::Duration;

use crate::dfs::{BeginUnmount, CloseHold, Mount, MountRef, Unmount};
use crate::error::{Error, Result};
use crate::fork::Stamp;
use crate::gate::{Check, Deadline, Final, Gate, Gated, Last, Pass};
use crate::helper::Helper;
use crate::layouts::Layouts;
use crate::stats::Gauges;
use crate::sys::api::{Group, Raw};
use crate::sys::{self, daos_handle_t};
use crate::uuid::Uuid;

/// Name DAOS uses when no system name is given (`DAOS_DEFAULT_SYS_NAME`,
/// `src/include/daos/mgmt.h`). `None` and this name are the same system.
pub(crate) const DEFAULT_SYSTEM_NAME: &str = "daos_server";

/// Access mode of a pool or container connection.
///
/// A read-only container connection always sits on a read-only pool
/// connection and a read-write one on a read-write pool connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Access {
    /// Read-only (`DAOS_PC_RO`, `DAOS_COO_RO`, `O_RDONLY`).
    ReadOnly,
    /// Read-write (`DAOS_PC_RW`, `DAOS_COO_RW`, `O_RDWR`).
    #[default]
    ReadWrite,
}

impl Access {
    pub(crate) fn pool_flags(self) -> u32 {
        match self {
            Access::ReadOnly => sys::DAOS_PC_RO,
            Access::ReadWrite => sys::DAOS_PC_RW,
        }
    }

    pub(crate) fn cont_flags(self) -> u32 {
        match self {
            Access::ReadOnly => sys::DAOS_COO_RO,
            Access::ReadWrite => sys::DAOS_COO_RW,
        }
    }

    pub(crate) fn open_flags(self) -> i32 {
        match self {
            Access::ReadOnly => libc::O_RDONLY,
            Access::ReadWrite => libc::O_RDWR,
        }
    }
}

pub(crate) fn cstring(s: &str, what: &'static str) -> Result<CString> {
    CString::new(s).map_err(|_| Error::InvalidArgument(what))
}

/// Check that a symbol group is available on `backend`.
pub(crate) fn require(backend: &dyn Raw, group: Group) -> Result<()> {
    match backend.missing(group) {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

// ---------------------------------------------------------------------------
// Records

/// The next generation number. Every pool and container connection and
/// every mount gets one at creation; numbers are never reused.
static NEXT_GENERATION: AtomicU64 = AtomicU64::new(1);

/// A new generation number.
pub(crate) fn next_generation() -> u64 {
    NEXT_GENERATION.fetch_add(1, Ordering::SeqCst)
}

/// What is known about one native pool or container handle. Outlives the
/// connection; shared by it and by the registry.
#[cfg_attr(not(all(test, feature = "mock")), allow(dead_code))]
pub(crate) struct Native {
    /// The generation of the connection.
    pub(crate) generation: u64,
    /// Pool string of the key.
    #[cfg_attr(not(all(test, feature = "mock")), allow(dead_code))]
    pub(crate) pool: String,
    /// Container string of the key; `None` for a pool.
    #[cfg_attr(not(all(test, feature = "mock")), allow(dead_code))]
    pub(crate) cont: Option<String>,
    /// The record of a container's pool.
    pub(crate) parent: Option<Arc<Native>>,
    /// Whether the native handle is open, closing, closed, or kept open for
    /// good (see [`life`]).
    pub(crate) life: Arc<AtomicU8>,
    /// Containers: DFS mounts of this handle that are not unmounted.
    pub(crate) mounts: AtomicUsize,
    /// Containers: unmounts of this handle that succeeded, ever.
    pub(crate) unmounted: AtomicU64,
    /// Set once: the connection is no longer shared.
    retired: AtomicBool,
    /// Raised by every call with this handle that returned `-DER_NO_HDL`.
    suspect_seq: AtomicU64,
    /// The highest `suspect_seq` a probe found healthy.
    cleared_seq: AtomicU64,
    /// Who cleans this generation up (see [`cleanup`]).
    pub(crate) cleanup: AtomicU8,
}

impl Native {
    fn new(pool: &str, cont: Option<&str>, parent: Option<Arc<Native>>) -> Native {
        Native {
            generation: next_generation(),
            pool: pool.to_string(),
            cont: cont.map(str::to_string),
            parent,
            life: Arc::new(AtomicU8::new(life::OPEN)),
            mounts: AtomicUsize::new(0),
            unmounted: AtomicU64::new(0),
            retired: AtomicBool::new(false),
            suspect_seq: AtomicU64::new(0),
            cleared_seq: AtomicU64::new(0),
            cleanup: AtomicU8::new(cleanup::NORMAL),
        }
    }

    /// The cleanup state of this record or of its parent is not normal: a
    /// `close_all` item holds it, or a close of it panicked.
    pub(crate) fn chain_leaving(&self) -> bool {
        self.cleanup.load(Ordering::SeqCst) != cleanup::NORMAL
            || self.parent.as_ref().is_some_and(|p| p.chain_leaving())
    }

    /// Retired or leaving, own or the parent's: not to be shared, and no
    /// child is made on it.
    pub(crate) fn excluded(&self) -> bool {
        self.chain_retired() || self.chain_leaving()
    }

    /// A close of this generation panicked.
    pub(crate) fn unknown(&self) -> bool {
        self.cleanup.load(Ordering::SeqCst) == cleanup::UNKNOWN
    }

    /// Note that a call with this handle returned `-DER_NO_HDL`.
    pub(crate) fn mark(&self) {
        self.suspect_seq.fetch_add(1, Ordering::SeqCst);
    }

    /// A call with this handle returned `-DER_NO_HDL` after the last probe
    /// that found it healthy began.
    pub(crate) fn own_suspect(&self) -> bool {
        self.suspect_seq.load(Ordering::SeqCst) > self.cleared_seq.load(Ordering::SeqCst)
    }

    /// The marks up to `seq` are settled: a query that began after they
    /// were made found the handle healthy.
    fn clear_up_to(&self, seq: u64) {
        self.cleared_seq.fetch_max(seq, Ordering::SeqCst);
    }

    /// Set the own retired flag; true the first time.
    pub(crate) fn retire(&self) -> bool {
        !self.retired.swap(true, Ordering::SeqCst)
    }

    /// The own retired flag or the parent's.
    pub(crate) fn chain_retired(&self) -> bool {
        self.retired.load(Ordering::SeqCst)
            || self.parent.as_ref().is_some_and(|p| p.chain_retired())
    }

    /// The native handle is closed.
    #[cfg_attr(not(all(test, feature = "mock")), allow(dead_code))]
    pub(crate) fn is_closed(&self) -> bool {
        self.life.load(Ordering::SeqCst) == life::CLOSED
    }
}

// ---------------------------------------------------------------------------
// Probes

/// What a probe found (see [`Container::probe`](crate::Container::probe)).
///
/// The servers can forget a pool or container handle that this process still
/// holds, for example after `dmg pool evict` or a long network partition.
/// Calls with it then fail with `DER_NO_HDL`, and DFS calls with `EINVAL`,
/// which has other causes too
/// ([`Error::may_be_stale_handle`](crate::Error::may_be_stale_handle)). The
/// crate never reopens a handle behind the caller's back: a probe retires what
/// is gone, and the next connect or open of the same key makes a new
/// connection.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Health {
    /// The servers know the handles that were asked about. A mark from a
    /// failed call is cleared.
    Ok,
    /// The servers no longer know the container handle while the pool
    /// handle is fine. The container connection was retired.
    ContainerHandleGone,
    /// The servers no longer know the pool handle. The pool connection was
    /// retired, and with it every container and mount on it.
    PoolHandleGone,
}

/// What the container query of a container round answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ContAnswer {
    /// It returned 0.
    Known,
    /// It returned `-DER_NO_HDL`.
    HandleGone,
}

/// Where a round stands.
enum Phase {
    /// The first state of every round. A pool round asks the pool in this
    /// state until it is done; a container round leaves it for
    /// `PoolPending` when its leader goes to ask the pool itself.
    Asking,
    /// A container round whose leader is asking the pool itself: the
    /// generation of that pool and what the container query answered.
    PoolPending(u64, ContAnswer),
    /// Finished. Never left again.
    Done(Result<Health>),
}

struct RoundState {
    phase: Phase,
    /// A container round: what a request that joined had found about the
    /// pool (its generation and the result) before it joined. The leader
    /// uses it in place of a pool query of its own.
    offered: Option<(u64, Result<Health>)>,
    /// A container round: the generation of the pool whose handle this
    /// round asked about as well, and what was found.
    pool: Option<(u64, Result<Health>)>,
}

/// One probe of one connection. It is completed exactly once, by the thread
/// that leads it. A thread that joined it gets its result, except a thread
/// that already holds a result for the pool the leader is asking: that one
/// concludes from what it holds and does not wait for the pool query.
struct Round {
    state: Mutex<RoundState>,
    done: Condvar,
}

/// How a thread left [`run_round`].
enum Outcome {
    /// The result of the round.
    Finished(Result<Health>),
    /// The thread joined while the leader was asking the pool and holds a
    /// result for that pool itself: the answer of the container query and
    /// that result.
    Concluded(ContAnswer, Result<Health>),
}

impl Round {
    fn new() -> Round {
        Round {
            state: Mutex::new(RoundState {
                phase: Phase::Asking,
                offered: None,
                pool: None,
            }),
            done: Condvar::new(),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, RoundState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Wait until this round is finished, and return a copy of its result.
    fn wait(&self) -> Result<Health> {
        let g = self.state();
        let g = self
            .done
            .wait_while(g, |s| !matches!(s.phase, Phase::Done(_)))
            .unwrap_or_else(|e| e.into_inner());
        drop(g);
        #[cfg(all(test, feature = "mock"))]
        crate::gate::testing::run("ProbeWaiterWoke", 0, &());
        match &self.state().phase {
            Phase::Done(r) => r.clone(),
            _ => unreachable!("a finished round stays finished"),
        }
    }

    /// What the round found about the pool, if it asked.
    fn pool(&self) -> Option<(u64, Result<Health>)> {
        self.state().pool.clone()
    }
}

/// The result of a container probe from the answer of its container query
/// and what is known about the pool, and whether the container has to be
/// retired.
fn conclude(answer: ContAnswer, pool: Result<Health>) -> (Result<Health>, bool) {
    match (answer, pool) {
        (ContAnswer::Known, found) => (found, false),
        (ContAnswer::HandleGone, Err(e)) => (Err(e), false),
        (ContAnswer::HandleGone, Ok(Health::PoolHandleGone)) => (Ok(Health::PoolHandleGone), false),
        (ContAnswer::HandleGone, Ok(_)) => (Ok(Health::ContainerHandleGone), true),
    }
}

/// The probe round running on a connection, if any.
#[derive(Default)]
pub(crate) struct ProbeSlot {
    running: Mutex<Option<Arc<Round>>>,
}

#[cfg(all(test, feature = "mock"))]
pub(crate) static PROBE_SLOT_DROPS: AtomicUsize = AtomicUsize::new(0);

#[cfg(all(test, feature = "mock"))]
impl Drop for ProbeSlot {
    fn drop(&mut self) {
        PROBE_SLOT_DROPS.fetch_add(1, Ordering::SeqCst);
    }
}

/// Completes the round of the thread that leads it when dropped, also on
/// an unwind: stores the result (`Busy` with all counts 0 when none was
/// set), takes the round out of the slot (when it is still there) and wakes
/// the threads that wait for it. Nothing else finishes a round.
struct Leading<'a> {
    slot: &'a ProbeSlot,
    round: Arc<Round>,
    result: Option<Result<Health>>,
}

impl Drop for Leading<'_> {
    fn drop(&mut self) {
        let result = self.result.take().unwrap_or(Err(Error::busy(0, 0)));
        self.round.state().phase = Phase::Done(result);
        {
            let mut running = self.slot.running.lock().unwrap_or_else(|e| e.into_inner());
            if running
                .as_ref()
                .is_some_and(|r| Arc::ptr_eq(r, &self.round))
            {
                *running = None;
            }
        }
        self.round.done.notify_all();
    }
}

/// Lead a new round of `slot` with `lead`, or join the round that runs.
/// Returns how the thread left, the round, and whether it led it.
///
/// A thread that joins looks at the round once. A finished round gives its
/// result. While the leader is asking the pool of generation `g`, a thread
/// whose `offer` is for `g` leaves at once with the answer of the container
/// query and its own offer. In every other case it waits for the round;
/// while the round is still in `Asking`, the round keeps the first `offer`
/// a joining thread brings, and a later one waits without leaving its own.
/// No lock is held while `lead` runs. A round led is counted in `gauges`.
fn run_round(
    slot: &ProbeSlot,
    gauges: &Gauges,
    offer: Option<(u64, Result<Health>)>,
    lead: impl FnOnce(&Round) -> Result<Health>,
) -> (Outcome, Arc<Round>, bool) {
    let (round, leader) = {
        let mut running = slot.running.lock().unwrap_or_else(|e| e.into_inner());
        match running.as_ref() {
            Some(r) => (Arc::clone(r), false),
            None => {
                let r = Arc::new(Round::new());
                *running = Some(Arc::clone(&r));
                (r, true)
            }
        }
    };
    if !leader {
        #[cfg(all(test, feature = "mock"))]
        crate::gate::testing::run("ProbeRoundHeld", 0, &());
        let early = {
            let mut state = round.state();
            match (&state.phase, offer) {
                (Phase::Done(r), _) => Some(Outcome::Finished(r.clone())),
                (Phase::PoolPending(g, answer), Some((generation, found))) if *g == generation => {
                    Some(Outcome::Concluded(*answer, found))
                }
                (Phase::Asking, Some(offer)) => {
                    state.offered.get_or_insert(offer);
                    None
                }
                _ => None,
            }
        };
        #[cfg(all(test, feature = "mock"))]
        crate::gate::testing::run("ProbeJoined", 0, &());
        let outcome = early.unwrap_or_else(|| Outcome::Finished(round.wait()));
        return (outcome, round, false);
    }
    gauges.probes.fetch_add(1, Ordering::SeqCst);
    let mut leading = Leading {
        slot,
        round: Arc::clone(&round),
        result: None,
    };
    #[cfg(all(test, feature = "mock"))]
    crate::gate::testing::run("ProbeLeading", 0, &());
    let r = lead(&round);
    leading.result = Some(r.clone());
    drop(leading);
    (Outcome::Finished(r), round, true)
}

/// A connection the registry may probe before it shares a value, upgraded
/// under the registry lock and dropped after it.
pub(crate) enum Link {
    /// Probe this pool. The container is only held, to be dropped after
    /// the lock.
    Pool(Arc<PoolConn>, #[allow(dead_code)] Option<Arc<ContConn>>),
    /// Probe this container.
    Cont(Arc<ContConn>),
    /// Nothing to probe; a connection upgraded on the way, held to be
    /// dropped after the lock.
    Hold(#[allow(dead_code)] Arc<ContConn>),
}

impl Link {
    /// The lowest suspect level of the chain that starts at container `c`.
    /// Called under the registry lock.
    pub(crate) fn below_cont(c: &Arc<ContConn>) -> Option<Link> {
        if c.native.own_suspect() {
            return Some(Link::Cont(Arc::clone(c)));
        }
        let pool_suspect = c.native.parent.as_ref().is_some_and(|p| p.own_suspect());
        if pool_suspect {
            return c.made_on.upgrade().map(|p| Link::Pool(p, None));
        }
        None
    }

    /// The lowest suspect level of the chain that starts at a mount on
    /// container connection `c` (its `made_on`, already upgraded). Called
    /// under the registry lock.
    pub(crate) fn below_mount(c: Arc<ContConn>) -> Link {
        if c.native.own_suspect() {
            return Link::Cont(c);
        }
        let pool_suspect = c.native.parent.as_ref().is_some_and(|p| p.own_suspect());
        if pool_suspect {
            if let Some(p) = c.made_on.upgrade() {
                return Link::Pool(p, Some(c));
            }
        }
        Link::Hold(c)
    }

    /// The pool `p` itself when it is suspect. Called under the registry
    /// lock.
    pub(crate) fn below_pool(p: &Arc<PoolConn>) -> Option<Link> {
        p.native
            .own_suspect()
            .then(|| Link::Pool(Arc::clone(p), None))
    }

    /// The generation of the connection to probe, if any.
    fn generation(&self) -> Option<u64> {
        match self {
            Link::Pool(p, _) => Some(p.native.generation),
            Link::Cont(c) => Some(c.native.generation),
            Link::Hold(_) => None,
        }
    }

    /// Probe the connection for `req`, which keeps the result; the state
    /// is read again from the records.
    fn probe(&self, req: &Request) {
        match self {
            Link::Pool(p, _) => req.keep(p.native.generation, PoolConn::probe(p)),
            Link::Cont(c) => req.keep(c.native.generation, ContConn::probe_for(c, Some(req))),
            Link::Hold(_) => {}
        }
    }

    /// True when `l` names a connection that `req` has not probed yet.
    fn due(l: &Option<Link>, req: &Request) -> bool {
        l.as_ref()
            .and_then(Link::generation)
            .is_some_and(|g| req.probed(g).is_none())
    }
}

/// One public request (a connect, an open or a mount): it is handed to
/// every lookup it causes, nested ones included.
pub(crate) struct Request {
    /// Admission when the request began; used for every check it makes.
    admit: Admit,
    /// The connections this request has probed, by generation, each with
    /// what was found: none is probed twice by it, also when its mark
    /// stayed after an error.
    probed: RefCell<Vec<(u64, Result<Health>)>>,
}

impl Request {
    pub(crate) fn new(admit: Admit) -> Request {
        Request {
            admit,
            probed: RefCell::new(Vec::new()),
        }
    }

    /// What this request found when it probed `generation`, if it did.
    fn probed(&self, generation: u64) -> Option<Result<Health>> {
        let probed = self.probed.borrow();
        let found = probed.iter().find(|(g, _)| *g == generation);
        found.map(|(_, r)| r.clone())
    }

    /// Keep the result of a probe of `generation`; the first one stays.
    fn keep(&self, generation: u64, result: Result<Health>) {
        let mut probed = self.probed.borrow_mut();
        if !probed.iter().any(|(g, _)| *g == generation) {
            probed.push((generation, result));
        }
    }
}

/// A parent connection given by the caller of a lookup.
pub(crate) enum Parent<'a> {
    Pool(&'a Arc<PoolConn>),
    Cont(&'a Arc<ContConn>),
}

impl Parent<'_> {
    fn excluded(&self) -> bool {
        match self {
            Parent::Pool(p) => p.native.excluded(),
            Parent::Cont(c) => c.native.excluded(),
        }
    }

    fn suspect(&self) -> Option<Link> {
        match self {
            Parent::Pool(p) => Link::below_pool(p),
            Parent::Cont(c) => Link::below_cont(c),
        }
    }
}

// ---------------------------------------------------------------------------
// Pool connection

/// One pool handle. Disconnected when the last `Arc` goes (quietly), or by
/// an explicit close or release (with an error report).
pub(crate) struct PoolConn {
    pub(crate) backend: Arc<dyn Raw>,
    pub(crate) poh: daos_handle_t,
    pub(crate) name: String,
    pub(crate) sys_name: Option<String>,
    pub(crate) access: Access,
    pub(crate) uuid: Uuid,
    pub(crate) stamp: Stamp,
    pub(crate) gate: Gate,
    /// Container connections open on this pool.
    pub(crate) conts: AtomicUsize,
    /// Set once the handle was disconnected (or must not be touched).
    done: AtomicBool,
    /// The record of the native handle.
    pub(crate) native: Arc<Native>,
    /// Whether the native handle is open, closing, closed, or kept open for
    /// good: the same value as `native.life`.
    pub(crate) life: Arc<AtomicU8>,
    /// The probe round of this connection. Dropped only in the process
    /// that made the connection.
    slot: ManuallyDrop<ProbeSlot>,
    /// The counters of the registry that made this connection.
    pub(crate) gauges: Arc<Gauges>,
}

impl PoolConn {
    fn connect(
        backend: Arc<dyn Raw>,
        name: &str,
        sys_name: Option<&str>,
        access: Access,
        stamp: Stamp,
        gauges: Arc<Gauges>,
    ) -> Result<PoolConn> {
        let c_name = cstring(name, "pool names must not contain NUL")?;
        let c_sys = sys_name
            .map(|s| cstring(s, "system names must not contain NUL"))
            .transpose()?;
        let mut poh = daos_handle_t::default();
        // pi_bits 0: no space or rebuild query, only the identity.
        let mut info = sys::daos_pool_info_t::default();
        // SAFETY: NUL-terminated strings that outlive the call; sys may be
        // NULL (default system); info points to a local of the header's
        // layout; ev NULL (blocking); out-pointers to locals.
        let rc = unsafe {
            backend.daos_pool_connect2(
                c_name.as_ptr(),
                c_sys.as_ref().map_or(std::ptr::null(), |s| s.as_ptr()),
                access.pool_flags(),
                &mut poh,
                (&mut info as *mut sys::daos_pool_info_t).cast(),
                std::ptr::null_mut(),
            )
        };
        if rc != 0 {
            return Err(Error::daos_at("daos_pool_connect", rc, name));
        }
        let native = Arc::new(Native::new(name, None, None));
        Gauges::up(&gauges.open_pools);
        Ok(PoolConn {
            life: Arc::clone(&native.life),
            native,
            slot: ManuallyDrop::new(ProbeSlot::default()),
            gauges,
            backend,
            poh,
            name: name.to_string(),
            sys_name: sys_name.map(str::to_string),
            access,
            uuid: Uuid::from_bytes(info.pi_uuid),
            stamp,
            gate: Gate::new(),
            conts: AtomicUsize::new(0),
            done: AtomicBool::new(false),
        })
    }

    /// For places without an error to return: a failed process check reads
    /// as "not usable".
    pub(crate) fn is_usable(&self) -> bool {
        !self.done.load(Ordering::SeqCst) && !self.stamp.is_foreign() && !self.gate.is_closed()
    }

    /// Whether this connection can serve a new user. An error when this
    /// process is not, or cannot be shown to be, the one that opened it.
    pub(crate) fn usable(&self) -> Result<bool> {
        self.stamp.check_cold()?;
        Ok(!self.done.load(Ordering::SeqCst) && !self.gate.is_closed())
    }

    /// Enter a pool operation.
    pub(crate) fn enter(&self) -> Result<Pass<'_>> {
        self.stamp.check()?;
        self.gate.enter(false)
    }

    fn disconnect(&self) -> Result<()> {
        if self.done.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        // A handle kept open for good (a close of it panicked) is never
        // touched again.
        if self
            .life
            .compare_exchange(
                life::OPEN,
                life::CLOSING,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_err()
        {
            return Ok(());
        }
        // SAFETY: a handle from daos_pool_connect, disconnected once (guarded
        // by `done`); every container of this pool released its lease first.
        let rc = unsafe {
            self.backend
                .daos_pool_disconnect(self.poh, std::ptr::null_mut())
        };
        if rc != 0 {
            // The handle may still be open in libdaos.
            self.life.store(life::KEPT, Ordering::SeqCst);
            return Err(Error::daos_at("daos_pool_disconnect", rc, &self.name));
        }
        self.life.store(life::CLOSED, Ordering::SeqCst);
        Gauges::down(&self.gauges.open_pools);
        Ok(())
    }

    /// Mark the handle as left open for good, unless it was disconnected.
    fn keep(&self) {
        self.done.store(true, Ordering::SeqCst);
        let _ =
            self.life
                .compare_exchange(life::OPEN, life::KEPT, Ordering::SeqCst, Ordering::SeqCst);
    }

    /// Whether the registry may hand this connection to a new user: usable,
    /// and its record not retired.
    fn reusable(&self) -> Result<bool> {
        Ok(self.usable()? && !self.native.excluded())
    }

    /// `e`, unchanged; a `-DER_NO_HDL` marks this connection suspect.
    pub(crate) fn noted(&self, e: Error) -> Error {
        if e.is_no_handle() {
            self.native.mark();
        }
        e
    }

    /// Ask the servers whether they know the pool handle
    /// (`daos_pool_query`): 0 clears the marks made before the query began,
    /// `-DER_NO_HDL` retires this connection, any other result is returned
    /// and changes nothing. Threads that call this while a probe of this
    /// connection runs get the result of that probe.
    pub(crate) fn probe(this: &Arc<PoolConn>) -> Result<Health> {
        // Before any lock: this may be a fork child.
        this.stamp.check_cold()?;
        let (outcome, _, _) = run_round(&this.slot, &this.gauges, None, |_| {
            require(this.backend.as_ref(), Group::PoolCont)?;
            let (rc, seq) = {
                let _pass = this.enter()?;
                let seq = this.native.suspect_seq.load(Ordering::SeqCst);
                // Identity only: no space or rebuild query.
                let mut info = sys::daos_pool_info_t::default();
                // SAFETY: live handle (gate held); ranks and pool_prop NULL;
                // info is a local of the header's layout; ev NULL.
                let rc = unsafe {
                    this.backend.daos_pool_query(
                        this.poh,
                        std::ptr::null_mut(),
                        &mut info,
                        std::ptr::null_mut(),
                        std::ptr::null_mut(),
                    )
                };
                (rc, seq)
            };
            match rc {
                0 => {
                    this.native.clear_up_to(seq);
                    Ok(Health::Ok)
                }
                rc if Error::daos("daos_pool_query", rc).is_no_handle() => {
                    if PoolConn::retire_first(this) {
                        this.gauges.probes_gone.fetch_add(1, Ordering::SeqCst);
                    }
                    Ok(Health::PoolHandleGone)
                }
                rc => Err(Error::daos_at("daos_pool_query", rc, &this.name)),
            }
        });
        match outcome {
            Outcome::Finished(result) => result,
            // Nothing is offered to a pool round.
            Outcome::Concluded(_, found) => found,
        }
    }

    /// Stop sharing this connection: set its own retired flag and remove
    /// the registry entry that points at this very connection. Nothing is
    /// closed. In a process that cannot be shown to own it, nothing is done.
    pub(crate) fn retire(this: &Arc<PoolConn>) {
        PoolConn::retire_first(this);
    }

    /// [`PoolConn::retire`]; true when this call set the retired flag.
    fn retire_first(this: &Arc<PoolConn>) -> bool {
        if this.stamp.check_cold().is_err() {
            return false;
        }
        let first = this.native.retire();
        if first {
            Gauges::up(&this.gauges.retired_pools);
        }
        let registry = this.backend.registry();
        let mut inner = registry.lock();
        inner
            .pools
            .retain(|_, w| !std::ptr::eq(w.as_ptr(), Arc::as_ptr(this)));
        first
    }

    /// Explicit close: wait up to `timeout` until no operation runs and no
    /// container connection of this pool is open, then disconnect.
    pub(crate) fn close(&self, timeout: Duration) -> Result<()> {
        self.close_until(Deadline::after(timeout))
    }

    /// [`PoolConn::close`] with a deadline. A generation whose close
    /// panicked gets `Busy` with all counts 0 at once.
    pub(crate) fn close_until(&self, deadline: Deadline) -> Result<()> {
        self.stamp.check_cold()?;
        if self.native.unknown() {
            return Err(Error::busy(0, 0));
        }
        let precheck = |_| match self.conts.load(Ordering::SeqCst) {
            0 => Check::Ready,
            n => Check::Wait(Error::busy_open(n)),
        };
        match self.gate.close_by(
            deadline,
            || None,
            precheck,
            |last, _| Final::Error(last.reason()),
            || self.disconnect(),
        )? {
            None => Ok(()),
            Some(r) => r,
        }
    }

    /// Give up one lease and disconnect when it was the last one, reporting
    /// the error of `daos_pool_disconnect`.
    ///
    /// When this process cannot be confirmed as the one that connected, the
    /// handle is marked done (its drop makes no DAOS call) and the error of
    /// the check is returned.
    ///
    /// Of two releases of the last two leases at once, exactly one gets the
    /// connection and reports.
    pub(crate) fn release(this: Arc<PoolConn>) -> Result<()> {
        let Some(p) = Arc::into_inner(this) else {
            return Ok(());
        };
        #[cfg(test)]
        crate::fork::testing::fault_point("pool_release");
        if let Err(e) = p.stamp.check_cold() {
            p.keep();
            return Err(e);
        }
        p.disconnect()
    }
}

impl Gated for PoolConn {
    fn gate(&self) -> &Gate {
        &self.gate
    }
}

impl Drop for PoolConn {
    fn drop(&mut self) {
        if self.stamp.is_foreign() {
            // Fork child, or an owner that cannot be confirmed: leak, never
            // call libdaos, leave the probe slot untouched (its lock may be
            // held by a thread that does not exist here), and record that
            // the handle stays open.
            self.keep();
            return;
        }
        // SAFETY: dropped once, here, and never used again.
        unsafe { ManuallyDrop::drop(&mut self.slot) };
        // A container handle of this pool is still open (its close failed,
        // was skipped or panicked): DAOS would refuse the disconnect, and
        // the handle is kept open for good.
        if self.conts.load(Ordering::SeqCst) > 0 {
            self.keep();
            return;
        }
        let _ = self.disconnect();
    }
}

// ---------------------------------------------------------------------------
// States

/// Values of `Mount::state` and `ContConn::tx_fault`: a tag in the low 8
/// bits, a payload (an errno, a DER code or a process id) in the high 32.
pub(crate) mod state {
    /// The `dfs_t` is usable.
    pub(crate) const MOUNTED: u8 = 0;
    /// One thread is inside the teardown (`dfs_release`, `dfs_umount`).
    pub(crate) const UNMOUNTING: u8 = 1;
    /// `dfs_umount` returned 0.
    pub(crate) const UNMOUNTED: u8 = 2;
    /// `dfs_umount` failed with the errno in the payload.
    pub(crate) const FAILED: u8 = 3;
    /// The last user dropped the mount while the process could not be
    /// confirmed; the payload is the recorded process id.
    pub(crate) const ORPHANED: u8 = 4;

    /// `daos_tx_close` failed with the DER code in the payload.
    pub(crate) const TX_FAILED: u8 = 1;
    /// A transaction close was skipped because the process could not be
    /// confirmed; the payload is the recorded process id.
    pub(crate) const TX_ORPHANED: u8 = 2;

    pub(crate) fn pack(tag: u8, payload: u32) -> u64 {
        u64::from(payload) << 32 | u64::from(tag)
    }

    pub(crate) fn tag(v: u64) -> u8 {
        v as u8
    }

    pub(crate) fn payload(v: u64) -> u32 {
        (v >> 32) as u32
    }
}

/// Values of `Native::cleanup`.
pub(crate) mod cleanup {
    /// Nobody cleans this generation up.
    pub(crate) const NORMAL: u8 = 0;
    /// An item of a `close_all` call holds it.
    pub(crate) const CLEANING: u8 = 1;
    /// A close of it panicked: nothing closes it again.
    pub(crate) const UNKNOWN: u8 = 2;
}

/// Values of `ContConn::life`.
pub(crate) mod life {
    /// The native handle is open and usable.
    pub(crate) const OPEN: u8 = 0;
    /// `daos_cont_close` is running.
    pub(crate) const CLOSING: u8 = 1;
    /// The native handle is closed.
    pub(crate) const CLOSED: u8 = 2;
    /// The native handle stays open for the rest of the process.
    pub(crate) const KEPT: u8 = 3;
}

use state::{FAILED, MOUNTED, ORPHANED, TX_FAILED, UNMOUNTED, UNMOUNTING};

/// What stands in the way of a container close at one instant.
#[derive(Debug)]
pub(crate) enum Verdict {
    /// An error that stays for the life of the process.
    Standing(Error),
    /// A reason to wait.
    Busy(Error),
}

/// The error of a failed `dfs_umount` on `target` ("pool/container").
pub(crate) fn umount_error(target: &str, errno: i32) -> Error {
    Error::Dfs {
        op: "dfs_umount",
        errno,
        path: Some(target.to_string()),
    }
}

/// The holds of a container close, one per mount in use, keyed by the
/// address of the mount.
pub(crate) type Holds = RefCell<Vec<(usize, Option<CloseHold>)>>;

/// The hold slot of `m`, made empty when it is not there yet.
fn hold_slot<'h>(
    holds: &'h mut Vec<(usize, Option<CloseHold>)>,
    m: &Arc<Mount>,
) -> &'h mut Option<CloseHold> {
    let key = Arc::as_ptr(m) as usize;
    let i = match holds.iter().position(|(k, _)| *k == key) {
        Some(i) => i,
        None => {
            holds.push((key, None));
            holds.len() - 1
        }
    };
    &mut holds[i].1
}

/// What one unmount of `m` by a container close means for the close:
/// `Some` ends the check with it, `None` looks at the states again.
fn one_unmount(
    m: &Mount,
    u: Unmount,
    known: &RefCell<Option<Error>>,
    cleanup: &RefCell<Option<Error>>,
) -> Option<Check> {
    match u {
        Unmount::Refused(e) => Some(Check::Fail(e)),
        Unmount::Done(Err(e)) if state::tag(m.state()) == FAILED => {
            // This call's own dfs_umount failed.
            *known.borrow_mut() = Some(e.clone());
            Some(Check::Fail(e))
        }
        Unmount::Done(Err(e)) => {
            cleanup.borrow_mut().get_or_insert(e);
            None
        }
        Unmount::Done(Ok(())) | Unmount::Elsewhere => None,
        Unmount::Busy(e) => {
            if state::tag(m.state()) == MOUNTED {
                return Some(Check::Wait(e));
            }
            // Another close of the mount won: look at the states.
            None
        }
    }
}

/// Unmount several mounts that have users, with the container gate held.
///
/// Every mount gate is tried once, in list order, and every users' handle
/// is upgraded before the first unmount: when the call ends with `Busy`
/// or with a refused process check, it has unmounted none of them. Then
/// the mounts are unmounted in order; when a `dfs_umount` fails, the mounts
/// before it stay unmounted and the later ones are not tried. The users'
/// handles and the directory caches are dropped after the mount gates were
/// released. `None`: look at the states again.
fn unmount_in_use(
    in_use: &[&Arc<Mount>],
    known: &RefCell<Option<Error>>,
    cleanup: &RefCell<Option<Error>>,
    holds: &Holds,
) -> Option<Check> {
    let mut begun = Vec::with_capacity(in_use.len());
    for m in in_use {
        let r = {
            let mut h = holds.borrow_mut();
            Mount::begin_now(m, Some(hold_slot(&mut h, m)))
        };
        match r {
            BeginUnmount::Begun(u) => begun.push(u),
            BeginUnmount::Refused(e) => {
                drop(begun);
                return Some(Check::Fail(e));
            }
            BeginUnmount::Busy(e) => {
                drop(begun);
                if state::tag(m.state()) == MOUNTED {
                    return Some(Check::Wait(e));
                }
                return None;
            }
            BeginUnmount::Elsewhere => {
                drop(begun);
                return None;
            }
        }
    }
    #[cfg(all(test, feature = "mock"))]
    crate::gate::testing::run("AllBegun", 0, &());
    // A user held for every mount: no last user's drop starts an unmount
    // of its own from here on.
    let mut users = Vec::with_capacity(begun.len());
    for u in &begun {
        match u.user() {
            Some(r) => users.push(r),
            None => {
                drop(begun);
                drop(users);
                return None;
            }
        }
    }
    #[cfg(all(test, feature = "mock"))]
    crate::gate::testing::run("BeforeFirstCommit", 0, &());
    let mut out = None;
    let mut rest = begun.into_iter();
    for u in rest.by_ref() {
        let m = Arc::clone(u.mount());
        match u.commit() {
            Unmount::Done(Err(e)) if state::tag(m.state()) == FAILED => {
                *known.borrow_mut() = Some(e.clone());
                out = Some(Check::Fail(e));
                break;
            }
            Unmount::Done(Err(e)) => {
                cleanup.borrow_mut().get_or_insert(e);
            }
            Unmount::Done(Ok(())) | Unmount::Elsewhere => {}
            Unmount::Refused(e) | Unmount::Busy(e) => {
                out = Some(Check::Fail(e));
                break;
            }
        }
    }
    // The gates not committed are given back before the users go.
    drop(rest);
    drop(users);
    out
}

/// The verdict on mount states (oldest first), open transactions and the
/// transaction fault of a container `target`. The first that applies: a
/// failed unmount (oldest), an orphaned mount (oldest), the transaction
/// fault, then open transactions, then mounts being unmounted.
pub(crate) fn verdict(
    target: &str,
    states: &[u64],
    transactions: usize,
    tx_fault: u64,
) -> Option<Verdict> {
    if let Some(s) = states.iter().find(|s| state::tag(**s) == FAILED) {
        let errno = state::payload(*s) as i32;
        return Some(Verdict::Standing(umount_error(target, errno)));
    }
    if let Some(s) = states.iter().find(|s| state::tag(**s) == ORPHANED) {
        return Some(Verdict::Standing(Error::Forked {
            created_pid: state::payload(*s),
            current_pid: 0,
        }));
    }
    if tx_fault != 0 {
        let p = state::payload(tx_fault);
        return Some(Verdict::Standing(if state::tag(tx_fault) == TX_FAILED {
            Error::daos("daos_tx_close", -(p as i32))
        } else {
            Error::Forked {
                created_pid: p,
                current_pid: 0,
            }
        }));
    }
    if transactions > 0 {
        return Some(Verdict::Busy(Error::busy(0, transactions)));
    }
    let departing = states
        .iter()
        .filter(|s| state::tag(**s) == UNMOUNTING)
        .count();
    if departing > 0 {
        return Some(Verdict::Busy(Error::busy_open(departing)));
    }
    None
}

/// The mounts of a container with their states, the open transactions and
/// the transaction fault, read so that the verdict drawn from them was true
/// at one instant.
pub(crate) struct Observed {
    pub(crate) mounts: Vec<Arc<Mount>>,
    pub(crate) states: Vec<u64>,
    pub(crate) transactions: usize,
    pub(crate) tx_fault: u64,
}

#[cfg(all(test, feature = "mock"))]
pub(crate) static CONT_DROPS: AtomicUsize = AtomicUsize::new(0);

// ---------------------------------------------------------------------------
// Container connection

/// One container handle on a pool connection. Closed when the last `Arc`
/// goes (quietly), or by an explicit close or release (with an error report).
pub(crate) struct ContConn {
    /// Dropped first among the fields, after `Drop::drop` returned.
    #[cfg(all(test, feature = "mock"))]
    _dropped: crate::gate::testing::DropPoint,
    pub(crate) backend: Arc<dyn Raw>,
    pub(crate) coh: daos_handle_t,
    pub(crate) name: String,
    pub(crate) uuid: Uuid,
    pub(crate) access: Access,
    pub(crate) stamp: Stamp,
    pub(crate) gate: Gate,
    /// Every DFS mount of this container that is not unmounted, oldest
    /// first. A listed mount holds a lease of this connection, so the list
    /// and the leases form a cycle that a successful `dfs_umount` of each
    /// mount cuts.
    pub(crate) mounts: Mutex<Vec<Arc<Mount>>>,
    /// Raised under the `mounts` lock at every push and every removal.
    pub(crate) mounts_gen: AtomicU64,
    /// Object, KV and array handles open on this container.
    pub(crate) handles: crate::handles::Table,
    /// When these have to read before they write in a transaction.
    pub(crate) layouts: Layouts,
    /// Transactions open on this container.
    pub(crate) transactions: AtomicUsize,
    /// The pool lease; `None` only after a close or release took it.
    pool: Mutex<Option<Arc<PoolConn>>>,
    /// Pool handle, kept for calls (valid while the lease is held).
    pub(crate) poh: daos_handle_t,
    /// Pool string of the lease (for errors and registry keys).
    pub(crate) pool_name: String,
    /// Whether the native handle is open, closing, closed, or left open for
    /// good (see [`life`]). Shared with the registry
    /// (`RegistryInner::open_conts`), so a destroy sees the native handle
    /// also when the connection is gone or being dropped.
    pub(crate) life: Arc<AtomicU8>,
    /// The first native transaction of this container that was not closed
    /// (0: none). Set once.
    pub(crate) tx_fault: AtomicU64,
    /// The record of the native handle; its `life` is the same `Arc` as
    /// `life` above.
    pub(crate) native: Arc<Native>,
    /// The pool connection this container was opened on, compared by
    /// address under the registry lock.
    pub(crate) made_on: Weak<PoolConn>,
    /// The probe round of this connection. Dropped only in the process
    /// that made the connection.
    slot: ManuallyDrop<ProbeSlot>,
    /// The counters of the registry that made this connection.
    pub(crate) gauges: Arc<Gauges>,
}

impl ContConn {
    fn open(pool: Arc<PoolConn>, name: &str, stamp: Stamp) -> Result<ContConn> {
        let c_name = cstring(name, "container names must not contain NUL")?;
        let mut coh = daos_handle_t::default();
        let mut info = sys::daos_cont_info_t::default();
        let backend = pool.backend.clone();
        {
            let _pass = pool.enter()?;
            // SAFETY: live pool handle (gate held); NUL-terminated name; info
            // points to a local of the header's layout; ev NULL (blocking);
            // out-pointers to locals.
            let rc = unsafe {
                backend.daos_cont_open2(
                    pool.poh,
                    c_name.as_ptr(),
                    pool.access.cont_flags(),
                    &mut coh,
                    (&mut info as *mut sys::daos_cont_info_t).cast(),
                    std::ptr::null_mut(),
                )
            };
            if rc != 0 {
                return Err(pool.noted(Error::daos_at(
                    "daos_cont_open",
                    rc,
                    format!("{}/{}", pool.name, name),
                )));
            }
            pool.conts.fetch_add(1, Ordering::SeqCst);
        }
        let native = Arc::new(Native::new(
            &pool.name,
            Some(name),
            Some(Arc::clone(&pool.native)),
        ));
        let gauges = Arc::clone(&pool.gauges);
        Gauges::up(&gauges.open_conts);
        Ok(ContConn {
            gauges,
            #[cfg(all(test, feature = "mock"))]
            _dropped: crate::gate::testing::DropPoint("ContDropReturned"),
            backend,
            coh,
            name: name.to_string(),
            uuid: Uuid::from_bytes(info.ci_uuid),
            access: pool.access,
            stamp,
            gate: Gate::new(),
            mounts: Mutex::new(Vec::new()),
            mounts_gen: AtomicU64::new(0),
            handles: crate::handles::Table::default(),
            layouts: Layouts::default(),
            transactions: AtomicUsize::new(0),
            poh: pool.poh,
            pool_name: pool.name.clone(),
            made_on: Arc::downgrade(&pool),
            pool: Mutex::new(Some(pool)),
            life: Arc::clone(&native.life),
            native,
            tx_fault: AtomicU64::new(0),
            slot: ManuallyDrop::new(ProbeSlot::default()),
        })
    }

    /// The pool connection, or `Closed` after the container was closed.
    pub(crate) fn pool(&self) -> Result<Arc<PoolConn>> {
        self.pool
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or(Error::Closed)
    }

    /// "pool/container" for errors.
    pub(crate) fn target(&self) -> String {
        format!("{}/{}", self.pool_name, self.name)
    }

    fn is_open(&self) -> bool {
        self.life.load(Ordering::SeqCst) == life::OPEN
    }

    /// For places without an error to return: a failed process check reads
    /// as "not usable".
    pub(crate) fn is_usable(&self) -> bool {
        self.is_open() && !self.stamp.is_foreign() && !self.gate.is_closed()
    }

    /// Whether this connection can serve a new user. An error when this
    /// process is not, or cannot be shown to be, the one that opened it.
    pub(crate) fn usable(&self) -> Result<bool> {
        self.stamp.check_cold()?;
        Ok(self.is_open() && !self.gate.is_closed())
    }

    /// Enter a container operation.
    pub(crate) fn enter(&self) -> Result<Pass<'_>> {
        self.stamp.check()?;
        self.gate.enter(false)
    }

    /// Whether the registry may hand this connection to a new user: usable,
    /// and no record of its chain retired or being cleaned up.
    fn reusable(&self) -> Result<bool> {
        Ok(self.usable()? && !self.native.excluded())
    }

    /// The pool handle as bytes, with the pool map that this process has
    /// (`daos_pool_local2global`, which does not ask the servers). The version of the
    /// map is in them and only grows. So when two results are equal, the map has not
    /// changed from the first call to the second. They can differ for other reasons.
    /// `None` when libdaos does not give them.
    ///
    /// The caller is in the gate.
    pub(crate) fn pool_map(&self) -> Option<Vec<u64>> {
        // libdaos writes a structure with 64-bit fields.
        let mut buf = Vec::<u64>::new();
        // The first call gives the length. The map can grow before the next one.
        for _ in 0..4 {
            let mut glob = sys::d_iov_t {
                iov_buf: match buf.is_empty() {
                    true => std::ptr::null_mut(),
                    false => buf.as_mut_ptr().cast(),
                },
                iov_buf_len: buf.len() * 8,
                iov_len: 0,
            };
            // SAFETY: live pool handle (the lease is held while the container is
            // open); `glob` is a local that describes `buf` or asks for the length.
            let rc = unsafe { self.backend.daos_pool_local2global(self.poh, &mut glob) };
            if rc == 0 && !buf.is_empty() {
                return Some(buf);
            }
            if rc != 0 && rc != -crate::DerCode::TRUNC.value() {
                return None;
            }
            buf = vec![0; glob.iov_buf_len.div_ceil(8)];
        }
        None
    }

    /// `e`, unchanged; a `-DER_NO_HDL` marks this connection suspect.
    pub(crate) fn noted(&self, e: Error) -> Error {
        if e.is_no_handle() {
            self.native.mark();
        }
        e
    }

    /// Ask the servers whether they know the container handle
    /// (`daos_cont_query`), and the pool handle when needed.
    ///
    /// The container query returns 0: the marks of this connection made
    /// before it began are cleared; when the pool's record is marked, the
    /// pool is probed too. It returns `-DER_NO_HDL`: the pool is probed;
    /// when the pool handle is gone the pool is retired
    /// ([`Health::PoolHandleGone`]), else the container is retired
    /// ([`Health::ContainerHandleGone`]). Any other result of a query is
    /// returned and retires nothing. Threads that call this while a probe
    /// of this connection runs get the result of that probe.
    pub(crate) fn probe(this: &Arc<ContConn>) -> Result<Health> {
        ContConn::probe_for(this, None)
    }

    /// [`ContConn::probe`] for a request. A pool that the request has
    /// probed is not asked again: what the request found stands for the
    /// pool query, also for the round of another thread that this one
    /// joins, and also when that thread is already asking the pool (this
    /// one then concludes from what it found and does not wait). What the
    /// round found about the pool is kept on the request, for the thread
    /// that led it and for one that waited for it.
    fn probe_for(this: &Arc<ContConn>, req: Option<&Request>) -> Result<Health> {
        // Before any lock: this may be a fork child.
        this.stamp.check_cold()?;
        let offer = req.and_then(|q| {
            let generation = this.native.parent.as_ref()?.generation;
            q.probed(generation).map(|found| (generation, found))
        });
        #[cfg(all(test, feature = "mock"))]
        if offer.is_some() {
            crate::gate::testing::run("ProbeOffering", 0, &());
        }
        let (outcome, round, led) = run_round(&this.slot, &this.gauges, offer, |round| {
            ContConn::lead_probe(this, req, round)
        });
        let result = match outcome {
            Outcome::Finished(result) => {
                if let (Some(req), Some((generation, found))) = (req, round.pool()) {
                    req.keep(generation, found);
                }
                result
            }
            Outcome::Concluded(answer, found) => ContConn::settle(this, answer, found),
        };
        #[cfg(all(test, feature = "mock"))]
        if !led {
            crate::gate::testing::run("ProbeJoinerResult", 0, &result);
        }
        #[cfg(not(all(test, feature = "mock")))]
        let _ = led;
        result
    }

    /// The result of a probe of this container from the answer of its
    /// container query and what is known about the pool. A container whose
    /// handle is gone while the pool is fine is retired here; the probe
    /// that set its retired flag is the one that is counted.
    fn settle(this: &Arc<ContConn>, answer: ContAnswer, pool: Result<Health>) -> Result<Health> {
        let (result, retire) = conclude(answer, pool);
        if retire && ContConn::retire_first(this) {
            this.gauges.probes_gone.fetch_add(1, Ordering::SeqCst);
        }
        result
    }

    fn lead_probe(this: &Arc<ContConn>, req: Option<&Request>, round: &Round) -> Result<Health> {
        require(this.backend.as_ref(), Group::PoolCont)?;
        // The pass is given back before the pool is probed and before
        // anything is retired (retiring takes the registry lock).
        let (rc, seq) = {
            let _pass = this.enter()?;
            let seq = this.native.suspect_seq.load(Ordering::SeqCst);
            let mut info = sys::daos_cont_info_t::default();
            // SAFETY: live handle (gate held); info is a local; prop NULL;
            // ev NULL.
            let rc = unsafe {
                this.backend.daos_cont_query(
                    this.coh,
                    &mut info,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                )
            };
            (rc, seq)
        };
        let pool = || this.made_on.upgrade();
        // What is known about the pool: what the request found, else what a
        // thread that joined left with the round, else a pool query of this
        // thread. Whether an offer is there and the note that this thread
        // asks the pool itself are one step under the lock of the round, so
        // a thread that joins sees one of the two.
        let probe_pool = |p: &Arc<PoolConn>, answer: ContAnswer| {
            let generation = p.native.generation;
            let found = match req.and_then(|q| q.probed(generation)) {
                Some(found) => found,
                None => {
                    let offered = {
                        let mut state = round.state();
                        let offered = state
                            .offered
                            .as_ref()
                            .filter(|(g, _)| *g == generation)
                            .map(|(_, r)| r.clone());
                        if offered.is_none() {
                            state.phase = Phase::PoolPending(generation, answer);
                        }
                        offered
                    };
                    offered.unwrap_or_else(|| PoolConn::probe(p))
                }
            };
            round.state().pool = Some((generation, found.clone()));
            found
        };
        if rc == 0 {
            this.native.clear_up_to(seq);
            let pool_suspect = this.native.parent.as_ref().is_some_and(|p| p.own_suspect());
            if pool_suspect {
                if let Some(p) = pool() {
                    // Also an error of the pool query: the pool was asked
                    // about and is not known to be healthy.
                    return ContConn::settle(
                        this,
                        ContAnswer::Known,
                        probe_pool(&p, ContAnswer::Known),
                    );
                }
            }
            return Ok(Health::Ok);
        }
        let e = Error::daos_at("daos_cont_query", rc, this.target());
        if !e.is_no_handle() {
            return Err(e);
        }
        let found = match pool() {
            Some(p) => probe_pool(&p, ContAnswer::HandleGone),
            None => Ok(Health::Ok),
        };
        ContConn::settle(this, ContAnswer::HandleGone, found)
    }

    /// Stop sharing this connection: set its own retired flag and remove
    /// the registry entry that points at this very connection. Nothing is
    /// closed; the mounts of it read retired through it. In a process that
    /// cannot be shown to own it, nothing is done.
    pub(crate) fn retire(this: &Arc<ContConn>) {
        ContConn::retire_first(this);
    }

    /// [`ContConn::retire`]; true when this call set the retired flag.
    fn retire_first(this: &Arc<ContConn>) -> bool {
        if this.stamp.check_cold().is_err() {
            return false;
        }
        let first = this.native.retire();
        if first {
            Gauges::up(&this.gauges.retired_conts);
        }
        let registry = this.backend.registry();
        let mut inner = registry.lock();
        inner
            .conts
            .retain(|_, w| !std::ptr::eq(w.as_ptr(), Arc::as_ptr(this)));
        first
    }

    /// Record the first native transaction of this connection that was not
    /// closed, and keep this connection alive for good: one strong reference
    /// is never given back. Atomic operations only.
    pub(crate) fn keep_tx(this: &Arc<ContConn>, fault: u64) {
        if this
            .tx_fault
            .compare_exchange(0, fault, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            std::mem::forget(Arc::clone(this));
        }
    }

    /// The error that keeps this connection open for good, if any: a listed
    /// mount whose unmount failed or that was orphaned, or a transaction
    /// fault. The states and the fault are read as in
    /// [`ContConn::observe_again`], so the error returned was the first that
    /// applied at one instant. Takes the list lock to copy the list.
    pub(crate) fn standing_error(&self) -> Option<Error> {
        let mounts: Vec<Arc<Mount>> = self
            .mounts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let (states, _, fault) = self.observe_again(&mounts);
        match verdict(&self.target(), &states, 0, fault) {
            Some(Verdict::Standing(e)) => Some(e),
            _ => None,
        }
    }

    /// Close the handle once and give up the pool lease. Returns the first
    /// error.
    fn finish(&self) -> Result<()> {
        #[cfg(all(test, feature = "mock"))]
        self.backend.test_point("before daos_cont_close");
        if self
            .life
            .compare_exchange(
                life::OPEN,
                life::CLOSING,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_err()
        {
            return Ok(());
        }
        // SAFETY: a handle from daos_cont_open, closed once (guarded by the
        // exchange above); every mount of it that is still listed is
        // unmounted, no transaction of it is open or was left open, and the
        // release of each of its object handles was attempted first.
        let rc = unsafe { self.backend.daos_cont_close(self.coh, std::ptr::null_mut()) };
        let closed = if rc != 0 {
            // The handle may still be open in libdaos.
            self.life.store(life::KEPT, Ordering::SeqCst);
            Err(Error::daos_at("daos_cont_close", rc, self.target()))
        } else {
            self.life.store(life::CLOSED, Ordering::SeqCst);
            Gauges::down(&self.gauges.open_conts);
            Ok(())
        };
        let pool = self.pool.lock().unwrap_or_else(|e| e.into_inner()).take();
        let released = match pool {
            Some(p) => {
                if closed.is_ok() {
                    p.conts.fetch_sub(1, Ordering::SeqCst);
                }
                PoolConn::release(p)
            }
            None => Ok(()),
        };
        closed.and(released)
    }

    /// Explicit close for every view: refuse new operations, wait until the
    /// deadline for running ones, for open transactions and for mounts that
    /// other threads are unmounting; unmount the DFS mounts of this
    /// container, then close object handles, close the handle and give up
    /// the pool lease.
    ///
    /// A standing error (a mount that could not be unmounted or was
    /// orphaned, a transaction that was not closed) is returned at once. A
    /// `Busy` leaves the container, its objects and the mount in use open.
    pub(crate) fn close(&self, timeout: Duration) -> Result<()> {
        // Before any lock: this may be a fork child.
        self.stamp.check_cold()?;
        let deadline = Deadline::after(timeout);
        #[cfg(all(test, feature = "mock"))]
        crate::gate::testing::note(crate::gate::testing::Note::Made("cont", deadline.id));
        self.close_until(deadline)
    }

    /// [`ContConn::close`] with a deadline. A generation whose close
    /// panicked gets `Busy` with all counts 0 at once, and nothing is
    /// touched: such a generation is never closed again.
    pub(crate) fn close_until(&self, deadline: Deadline) -> Result<()> {
        // Before any lock: this may be a fork child.
        self.stamp.check_cold()?;
        if self.native.unknown() {
            return Err(Error::busy(0, 0));
        }
        // A standing error this call has seen or made.
        let known: RefCell<Option<Error>> = RefCell::new(None);
        // An error of a teardown this call ran to an unmounted end.
        let cleanup: RefCell<Option<Error>> = RefCell::new(None);
        // The holds that refuse new calls of the mounts in use.
        let holds: Holds = RefCell::new(Vec::new());
        let done = self.gate.close_by(
            deadline,
            || self.standing(deadline, &known),
            |_| self.check(deadline, &known, &cleanup, &holds),
            |last, last_try| self.at_deadline(deadline, last, last_try, &known),
            || self.close_handle(&cleanup),
        );
        // New calls of the mounts in use are accepted again from here on.
        drop(holds);
        done?.unwrap_or(Ok(()))
    }

    /// The mounts with their states, the open transactions and the
    /// transaction fault, read so that the verdict drawn from them was true
    /// at one instant; `None` when that could not be had by the deadline
    /// (the list lock was held by others, or the list kept changing).
    pub(crate) fn observe(&self, deadline: Deadline) -> Option<Observed> {
        loop {
            let (gen, mounts) = loop {
                let list = match self.mounts.try_lock() {
                    Ok(list) => list,
                    Err(TryLockError::Poisoned(p)) => p.into_inner(),
                    Err(TryLockError::WouldBlock) => {
                        if deadline.expired() {
                            return None;
                        }
                        std::thread::sleep(Duration::from_micros(50));
                        continue;
                    }
                };
                break (self.mounts_gen.load(Ordering::SeqCst), list.clone());
            };
            #[cfg(all(test, feature = "mock"))]
            crate::gate::testing::run("AfterListClone", 0, &());
            let (states, transactions, tx_fault) = self.observe_again(&mounts);
            if self.mounts_gen.load(Ordering::SeqCst) == gen {
                return Some(Observed {
                    mounts,
                    states,
                    transactions,
                    tx_fault,
                });
            }
            if deadline.expired() {
                return None;
            }
        }
    }

    /// The states of `mounts`, the open transactions and the transaction
    /// fault, for mounts already in hand. The states are read before and
    /// after the two counters until both readings agree: every state then
    /// held while the counters were read. A mount changes state at most
    /// twice, so this ends. Takes no lock.
    pub(crate) fn observe_again(&self, mounts: &[Arc<Mount>]) -> (Vec<u64>, usize, u64) {
        loop {
            #[cfg(not(all(test, feature = "mock")))]
            let first: Vec<u64> = mounts.iter().map(|m| m.state()).collect();
            #[cfg(all(test, feature = "mock"))]
            let first: Vec<u64> = mounts
                .iter()
                .enumerate()
                .map(|(i, m)| {
                    let s = m.state();
                    crate::gate::testing::run("AfterStateRead", i, &());
                    s
                })
                .collect();
            #[cfg(all(test, feature = "mock"))]
            crate::gate::testing::run("BeforeTxRead", 0, &());
            // The count before the fault: every writer records its fault
            // before it lowers the count.
            let transactions = self.transactions.load(Ordering::SeqCst);
            #[cfg(all(test, feature = "mock"))]
            crate::gate::testing::run("AfterTxRead", 0, &());
            let tx_fault = self.tx_fault.load(Ordering::SeqCst);
            #[cfg(all(test, feature = "mock"))]
            crate::gate::testing::run("AfterTxRead", 0, &());
            let second: Vec<u64> = mounts.iter().map(|m| m.state()).collect();
            if first == second {
                return (second, transactions, tx_fault);
            }
        }
    }

    /// For a round that could not take the gate: a standing error, if one
    /// is seen now or was seen before by this call.
    fn standing(&self, deadline: Deadline, known: &RefCell<Option<Error>>) -> Option<Error> {
        match self.observe(deadline) {
            Some(o) => match verdict(&self.target(), &o.states, o.transactions, o.tx_fault) {
                Some(Verdict::Standing(e)) => {
                    *known.borrow_mut() = Some(e.clone());
                    Some(e)
                }
                _ => None,
            },
            None => known.borrow().clone(),
        }
    }

    /// The result at the deadline: what stands in the way now, or one more
    /// try when nothing does.
    pub(crate) fn at_deadline(
        &self,
        deadline: Deadline,
        last: Last,
        last_try: bool,
        known: &RefCell<Option<Error>>,
    ) -> Final {
        match self.observe(deadline) {
            Some(o) => match verdict(&self.target(), &o.states, o.transactions, o.tx_fault) {
                Some(Verdict::Standing(e)) | Some(Verdict::Busy(e)) => Final::Error(e),
                None if !last_try => Final::Retry,
                None => Final::Error(last.reason()),
            },
            None => Final::Error(match (known.borrow().clone(), last) {
                (Some(e), _) => e,
                (None, Last::Contended(busy)) => busy,
                (None, Last::Waiting(_)) => Error::busy(0, 0),
            }),
        }
    }

    /// The check of a close, with the container gate held exclusively: no
    /// call of the container runs and no mount can be added.
    fn check(
        &self,
        deadline: Deadline,
        known: &RefCell<Option<Error>>,
        cleanup: &RefCell<Option<Error>>,
        holds: &Holds,
    ) -> Check {
        let c = self.check_mounts(deadline, known, cleanup, holds);
        #[cfg(all(test, feature = "mock"))]
        crate::gate::testing::run("CheckReturned", 0, &c);
        c
    }

    fn check_mounts(
        &self,
        deadline: Deadline,
        known: &RefCell<Option<Error>>,
        cleanup: &RefCell<Option<Error>>,
        holds: &Holds,
    ) -> Check {
        let target = self.target();
        let Some(mut o) = self.observe(deadline) else {
            return Check::Wait(Error::busy(0, 0));
        };
        loop {
            let v = verdict(&target, &o.states, o.transactions, o.tx_fault);
            #[cfg(all(test, feature = "mock"))]
            crate::gate::testing::run("AfterVerdict", 0, &v);
            match v {
                Some(Verdict::Standing(e)) => {
                    *known.borrow_mut() = Some(e.clone());
                    return Check::Fail(e);
                }
                Some(Verdict::Busy(e)) => return Check::Wait(e),
                None => {}
            }
            // With no verdict, every mount is unmounted or mounted.
            let mounted: Vec<usize> = (0..o.mounts.len())
                .filter(|i| state::tag(o.states[*i]) == MOUNTED)
                .collect();
            if mounted.is_empty() {
                debug_assert!(o.states.iter().all(|s| state::tag(*s) == UNMOUNTED));
                return Check::Ready;
            }
            // A mount without a user first, oldest first: no call of it runs
            // or can start.
            let idle = mounted.iter().copied().find(|i| o.mounts[*i].has_no_user());
            let step = match idle {
                Some(i) => {
                    let m = &o.mounts[i];
                    let u = Mount::close_now(m, None);
                    #[cfg(all(test, feature = "mock"))]
                    crate::gate::testing::run("AfterMountClose", 0, &());
                    one_unmount(m, u, known, cleanup)
                }
                None if mounted.len() == 1 => {
                    let m = &o.mounts[mounted[0]];
                    let u = {
                        let mut h = holds.borrow_mut();
                        Mount::close_now(m, Some(hold_slot(&mut h, m)))
                    };
                    #[cfg(all(test, feature = "mock"))]
                    crate::gate::testing::run("AfterMountClose", 0, &());
                    one_unmount(m, u, known, cleanup)
                }
                None => {
                    let in_use: Vec<&Arc<Mount>> = mounted.iter().map(|i| &o.mounts[*i]).collect();
                    unmount_in_use(&in_use, known, cleanup, holds)
                }
            };
            if let Some(c) = step {
                return c;
            }
            let (states, transactions, tx_fault) = self.observe_again(&o.mounts);
            o.states = states;
            o.transactions = transactions;
            o.tx_fault = tx_fault;
        }
    }

    /// The teardown of a close: every listed mount is unmounted, no
    /// transaction is open or was left open. Close the object handles, then
    /// the native handle, and give up the pool lease.
    fn close_handle(&self, cleanup: &RefCell<Option<Error>>) -> Result<()> {
        let handles = self.handles.close_all(self).err();
        let first = handles.or(cleanup.borrow_mut().take());
        match (self.finish(), first) {
            (Err(e), _) | (Ok(()), Some(e)) => Err(e),
            (Ok(()), None) => Ok(()),
        }
    }

    /// Give up one lease. When it was the last one, close the container and
    /// release its pool lease; the first error is reported.
    ///
    /// When this process cannot be confirmed as the one that opened the
    /// container, the handle is left open for good (its drop makes no DAOS
    /// call for it) and the error of the check is returned. The pool lease
    /// goes with the connection as usual.
    ///
    /// Of two releases of the last two leases at once, exactly one gets the
    /// connection and reports.
    pub(crate) fn release(this: Arc<ContConn>) -> Result<()> {
        let Some(c) = Arc::into_inner(this) else {
            return Ok(());
        };
        #[cfg(test)]
        crate::fork::testing::fault_point("cont_release");
        if let Err(e) = c.stamp.check_cold() {
            // No close: a destroy of this container stays busy in this
            // process.
            let _ =
                c.life
                    .compare_exchange(life::OPEN, life::KEPT, Ordering::SeqCst, Ordering::SeqCst);
            return Err(e);
        }
        c.finish()
    }
}

impl Gated for ContConn {
    fn gate(&self) -> &Gate {
        &self.gate
    }
}

impl Drop for ContConn {
    fn drop(&mut self) {
        #[cfg(all(test, feature = "mock"))]
        CONT_DROPS.fetch_add(1, Ordering::SeqCst);
        // Before any lock: this may be a fork child.
        match self.stamp.check_cold() {
            Ok(()) => {}
            Err(Error::Forked { current_pid: 0, .. }) => {
                // The owner cannot be confirmed: never call libdaos, and
                // record that the handle stays open.
                let _ = self.life.compare_exchange(
                    life::OPEN,
                    life::KEPT,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                );
                return;
            }
            // Fork child: leak, never call libdaos.
            Err(_) => return,
        }
        // SAFETY: dropped once, here, and never used again.
        unsafe { ManuallyDrop::drop(&mut self.slot) };
        // The last reference: no mount is listed (a listed mount holds a
        // lease), no transaction is open (it holds a reference) or was left
        // open (that keeps a reference), and object handles hold leases.
        let _ = self.finish();
    }
}

// ---------------------------------------------------------------------------
// Registry

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Key {
    Pool(String, Access),
    Cont(String, String, Access),
    Mount(String, String, Access, crate::dfs::Consistency),
}

/// A connection of the registry's list of native handles.
#[derive(Clone)]
pub(crate) enum Weakly {
    Pool(Weak<PoolConn>),
    Cont(Weak<ContConn>),
}

/// One native handle made through the registry: its record, and the
/// connection while it lives.
pub(crate) struct Entry {
    pub(crate) native: Arc<Native>,
    pub(crate) conn: Weakly,
}

/// Registry state. Entries are weak: the registry never keeps a connection
/// alive.
#[derive(Default)]
pub(crate) struct RegistryInner {
    /// System name fixed by the first successful connect.
    system: Option<String>,
    /// System name reserved by connects in progress, with their count.
    pending_system: Option<(String, usize)>,
    pub(crate) pending: HashSet<Key>,
    pools: HashMap<(String, Access), Weak<PoolConn>>,
    conts: HashMap<(String, String, Access), Weak<ContConn>>,
    pub(crate) mounts: HashMap<(String, String, Access, crate::dfs::Consistency), Weak<MountRef>>,
    /// `(pool, container, life)` of every container connection made through
    /// this registry whose native handle was not closed yet (see
    /// `ContConn::life`). Entries that read closed are dropped when a
    /// connection is stored.
    pub(crate) open_conts: Vec<(String, String, Arc<AtomicU8>)>,
    /// `(pool, label)` of the containers being created, with the number of
    /// creations.
    creating_conts: HashMap<(String, String), usize>,
    /// `(pool, container)` of the destroys running.
    destroying: HashSet<(String, String)>,
    /// Every pool and container handle made through this registry whose
    /// native open succeeded, with its record. Pruned at every push: an
    /// entry whose handle is closed goes; one kept open for good stays.
    pub(crate) entries: Vec<Entry>,
    /// `close_all` calls running.
    pub(crate) closing_all: usize,
    /// `shutdown` was called: admission stays closed.
    pub(crate) shut_down: bool,
    /// Raised every time admission closes.
    pub(crate) admission_epoch: u64,
    /// Outermost creations in progress (one per request that reserved a
    /// key and has not given it back).
    pub(crate) creating: usize,
}

/// Proof that admission was open, and when.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Admit {
    epoch: u64,
}

impl RegistryInner {
    /// Admission is open: no `close_all` runs and `shutdown` was not
    /// called.
    pub(crate) fn admission_open(&self) -> bool {
        self.closing_all == 0 && !self.shut_down
    }

    /// Admission is open now and has not closed since `a` was taken.
    fn admits(&self, a: Admit) -> bool {
        self.admits_epoch(a.epoch)
    }

    /// Admission is open now and has not closed since its epoch was
    /// `epoch`.
    pub(crate) fn admits_epoch(&self, epoch: u64) -> bool {
        self.admission_open() && epoch == self.admission_epoch
    }

    fn check_system(&self, sys_key: &str) -> Result<()> {
        let sys = self
            .system
            .as_deref()
            .or(self.pending_system.as_ref().map(|p| p.0.as_str()));
        match sys {
            Some(existing) if existing != sys_key => Err(Error::Conflict {
                what: "system",
                existing: existing.to_string(),
                requested: sys_key.to_string(),
            }),
            _ => Ok(()),
        }
    }

    fn reserve(&mut self, key: &Key, sys_key: &str) {
        self.pending.insert(key.clone());
        match &mut self.pending_system {
            Some((_, n)) => *n += 1,
            None => self.pending_system = Some((sys_key.to_string(), 1)),
        }
    }

    /// Record a native handle that was opened.
    fn record(&mut self, native: &Arc<Native>, conn: Weakly) {
        self.entries
            .retain(|e| e.native.life.load(Ordering::SeqCst) != life::CLOSED);
        self.entries.push(Entry {
            native: Arc::clone(native),
            conn,
        });
    }

    fn unreserve(&mut self, key: &Key) {
        self.pending.remove(key);
        if let Some((_, n)) = &mut self.pending_system {
            *n -= 1;
            if *n == 0 {
                self.pending_system = None;
            }
        }
    }

    /// True when a container or mount of `(pool, cont)` is live or being
    /// opened, in any access mode, or when a native handle of it is not
    /// closed: still open, being closed by a connection that the registry
    /// can no longer reach, or left open for good (see `open_conts`). An
    /// error when a live entry cannot be shown to belong to this process. A
    /// live mount holds its container connection, so the connections are
    /// enough to find it.
    ///
    /// Every connection upgraded here is moved into `upgraded`, for the
    /// caller to drop after it released the registry lock.
    pub(crate) fn container_in_use(
        &self,
        pool: &str,
        cont: &str,
        upgraded: &mut Upgraded,
    ) -> Result<bool> {
        let pending = self.pending.iter().any(|k| match k {
            Key::Cont(p, c, _) | Key::Mount(p, c, _, _) => p == pool && c == cont,
            Key::Pool(..) => false,
        });
        if pending {
            return Ok(true);
        }
        for ((p, c, _), w) in &self.conts {
            if p == pool && c == cont {
                if let Some(x) = w.upgrade() {
                    #[cfg(test)]
                    run_after_upgrade();
                    let usable = x.usable();
                    upgraded.conts.push(x);
                    if usable? {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(self
            .open_conts
            .iter()
            .any(|(p, c, l)| p == pool && c == cont && l.load(Ordering::SeqCst) != life::CLOSED))
    }
}

/// Connections upgraded under the registry lock, dropped by the owner after
/// the lock was released.
#[derive(Default)]
pub(crate) struct Upgraded {
    conts: Vec<Arc<ContConn>>,
}

#[cfg(test)]
thread_local! {
    /// Run once right after `container_in_use` upgraded a container.
    static AFTER_UPGRADE: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

#[cfg(test)]
fn run_after_upgrade() {
    if let Some(f) = AFTER_UPGRADE.with(|h| h.borrow_mut().take()) {
        f();
    }
}

/// Keys reserved by a container destroy; released on drop.
pub(crate) struct DestroyGuard<'a> {
    registry: &'a Registry,
    name: (String, String),
    keys: Vec<Key>,
}

impl Drop for DestroyGuard<'_> {
    fn drop(&mut self) {
        let mut inner = self.registry.lock();
        for k in &self.keys {
            inner.pending.remove(k);
        }
        inner.destroying.remove(&self.name);
        drop(inner);
        self.registry.changed.notify_all();
    }
}

/// The label of a container creation in progress; given back on drop.
pub(crate) struct CreateGuard<'a> {
    registry: &'a Registry,
    name: (String, String),
}

impl Drop for CreateGuard<'_> {
    fn drop(&mut self) {
        let mut inner = self.registry.lock();
        if let Some(n) = inner.creating_conts.get_mut(&self.name) {
            *n -= 1;
            if *n == 0 {
                inner.creating_conts.remove(&self.name);
            }
        }
        drop(inner);
        self.registry.changed.notify_all();
    }
}

thread_local! {
    /// Reservations of this thread that are not given back: a nested
    /// creation (a container for a mount, a pool for a container) is not
    /// counted in `RegistryInner::creating`.
    static RESERVED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// A key reserved by a connect in progress. Given back when dropped, on
/// every path, an unwind included: the key is unreserved, `creating` is
/// lowered when this reservation raised it, and waiters are woken. Dropped
/// only with the registry lock released, since its drop takes it.
struct Reservation<'a> {
    registry: &'a Registry,
    key: Key,
    counted: bool,
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        let mut inner = self.registry.lock();
        inner.unreserve(&self.key);
        if self.counted {
            inner.creating -= 1;
        }
        drop(inner);
        let _ = RESERVED.try_with(|r| r.set(r.get().saturating_sub(1)));
        self.registry.changed.notify_all();
    }
}

/// Test hooks of one backend, run on whatever thread reaches them.
#[cfg(all(test, feature = "mock"))]
#[derive(Default)]
pub(crate) struct Hooks {
    #[allow(clippy::type_complexity)]
    list: Mutex<
        Vec<(
            &'static str,
            bool,
            Option<Box<dyn FnMut(&dyn std::any::Any) + Send>>,
        )>,
    >,
}

#[cfg(all(test, feature = "mock"))]
impl Hooks {
    /// Run `f` once at the next point `name`.
    pub(crate) fn set(
        &self,
        name: &'static str,
        f: impl FnMut(&dyn std::any::Any) + Send + 'static,
    ) {
        self.list
            .lock()
            .unwrap()
            .push((name, true, Some(Box::new(f))));
    }

    /// Run `f` at every point `name`.
    pub(crate) fn record(
        &self,
        name: &'static str,
        f: impl FnMut(&dyn std::any::Any) + Send + 'static,
    ) {
        self.list
            .lock()
            .unwrap()
            .push((name, false, Some(Box::new(f))));
    }

    /// The point `name`: run the first hook set for it, with no lock held.
    pub(crate) fn run(&self, name: &'static str, arg: &dyn std::any::Any) {
        let (i, mut f, once) = {
            let mut list = self.list.lock().unwrap();
            let Some(i) = list.iter().position(|(n, _, f)| *n == name && f.is_some()) else {
                return;
            };
            let once = list[i].1;
            let f = list[i].2.take().expect("checked above");
            if once {
                list.remove(i);
            }
            (i, f, once)
        };
        f(arg);
        if !once {
            let mut list = self.list.lock().unwrap();
            if let Some(slot) = list.get_mut(i) {
                if slot.0 == name && slot.2.is_none() {
                    slot.2 = Some(f);
                }
            }
        }
    }
}

/// Work for the helper thread, listed before a job for it exists: a job
/// that the helper refuses comes back only as a closure, so the work is
/// typed and kept here until a job takes it.
///
/// Running an item means dropping it on the helper thread.
#[cfg_attr(
    not(any(feature = "eq", all(test, feature = "mock"))),
    allow(dead_code)
)]
pub(crate) enum Work {
    /// The last handle of a mount; its drop unmounts. Held for that drop
    /// only.
    Unmount(#[allow(dead_code)] MountRef),
    /// The deferred release of a slot of the mount (the slot number); its
    /// drop calls `Mount::release_slot`, which finds nothing once an
    /// unmount released the slot.
    Release(Arc<MountRef>, u64),
    /// The last reference to an object, KV or array handle after an
    /// asynchronous operation; its run closes the native handle, and a
    /// failure is counted in `deferred_release_errors` and reported to
    /// nobody. The drop that follows finds the handle closed.
    #[cfg(feature = "eq")]
    Object(crate::obj::ObjInner),
    /// The last reference to a container after an asynchronous operation;
    /// its drop closes the container. Boxed: a container is much larger
    /// than the other items.
    #[cfg(feature = "eq")]
    Container(#[allow(dead_code)] Box<ContConn>),
}

impl Drop for Work {
    fn drop(&mut self) {
        match self {
            Work::Release(mount, number) => {
                if mount.stamp.is_foreign() {
                    return; // fork child: leak, no lock, no libdfs call
                }
                // A failure of a deferred release is counted by the release.
                let _ = mount.release_slot(*number);
            }
            // `release` makes no call in a fork child.
            #[cfg(feature = "eq")]
            Work::Object(obj) => {
                let errors = &obj.cont.gauges.deferred_release_errors;
                if obj.release().is_err() {
                    errors.fetch_add(1, Ordering::SeqCst);
                }
            }
            _ => {}
        }
    }
}

/// What helper jobs of a registry share with it: a job is `'static` and
/// cannot borrow the registry, so it holds a clone of the `Arc` and nothing
/// else of the registry.
pub(crate) struct Deferred {
    /// Taken alone, or under the state lock of a `close_all` call; nothing
    /// is taken under it, and no item is dropped while it is held.
    work: Mutex<Vec<Work>>,
    /// The event queues the registry must find. Taken after the registry
    /// lock and before the admission mutex of a queue.
    #[cfg(feature = "eq")]
    queues: Mutex<QueueLists>,
    gauges: Arc<Gauges>,
}

/// The event queues of a registry.
#[cfg(feature = "eq")]
#[derive(Default)]
pub(crate) struct QueueLists {
    /// `close_all` and `shutdown` calls that run: the value of
    /// `closing_all`, written with the registry lock held as well.
    pub(crate) calls: usize,
    /// Every queue whose creation succeeded; pruned at every push.
    pub(crate) live: Vec<Weak<crate::eq::EqInner>>,
    /// Queues without a handle whose destroy is still to come.
    pub(crate) held: Vec<Arc<crate::eq::EqInner>>,
    /// Queues closed by a failed creation.
    pub(crate) orphans: Vec<Arc<crate::eq::EqInner>>,
}

impl Deferred {
    fn new(gauges: Arc<Gauges>) -> Deferred {
        Deferred {
            work: Mutex::new(Vec::new()),
            #[cfg(feature = "eq")]
            queues: Mutex::default(),
            gauges,
        }
    }

    /// The queue lists.
    #[cfg(feature = "eq")]
    pub(crate) fn queues(&self) -> MutexGuard<'_, QueueLists> {
        self.queues.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The queue lists, when no one has them locked now.
    #[cfg(feature = "eq")]
    pub(crate) fn try_queues(&self) -> Option<MutexGuard<'_, QueueLists>> {
        match self.queues.try_lock() {
            Ok(q) => Some(q),
            Err(TryLockError::Poisoned(p)) => Some(p.into_inner()),
            Err(TryLockError::WouldBlock) => None,
        }
    }

    fn work(&self) -> MutexGuard<'_, Vec<Work>> {
        self.work.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Take one listed item; `None` when the list is empty.
    pub(crate) fn take_work(&self) -> Option<Work> {
        self.work().pop()
    }

    /// Whether work is listed.
    pub(crate) fn has_work(&self) -> bool {
        !self.work().is_empty()
    }

    /// Run a taken item on this thread (the helper's) and count it as
    /// done once its drop returned. A panic of the drop ends the item.
    pub(crate) fn run(&self, item: Work) {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(item)));
        Gauges::down(&self.gauges.deferred_pending);
    }

    /// The cleanup job: run listed items until the list is empty; then
    /// start the destroy of every queue that can be destroyed now, and run
    /// the orphan step.
    fn cleanup(&self) {
        while let Some(item) = self.take_work() {
            self.run(item);
        }
        #[cfg(feature = "eq")]
        {
            self.destroy_queues();
            self.orphan_step();
        }
    }

    /// Destroy every queue on `held` or reached through `live` whose
    /// destroy can start now.
    #[cfg(feature = "eq")]
    fn destroy_queues(&self) {
        let queues: Vec<Arc<crate::eq::EqInner>> = {
            let lists = self.queues();
            lists
                .held
                .iter()
                .cloned()
                .chain(lists.live.iter().filter_map(Weak::upgrade))
                .collect()
        };
        for q in &queues {
            if q.start_destroy() {
                q.destroy_now();
                self.unhold(q);
            }
        }
        // The references go with no lock held.
        drop(queues);
    }

    /// Take a destroyed queue off `held` and `orphans`.
    #[cfg(feature = "eq")]
    fn unhold(&self, q: &Arc<crate::eq::EqInner>) {
        let taken: Vec<Arc<crate::eq::EqInner>> = {
            let mut lists = self.queues();
            let mut taken = Vec::new();
            let lists = &mut *lists;
            for list in [&mut lists.held, &mut lists.orphans] {
                let mut i = 0;
                while i < list.len() {
                    if Arc::ptr_eq(&list[i], q) {
                        taken.push(list.swap_remove(i));
                    } else {
                        i += 1;
                    }
                }
            }
            taken
        };
        drop(taken);
    }

    /// The orphan step: destroy the queues of failed creations, one at a
    /// time, while no `close_all` or `shutdown` runs. Each destroy starts
    /// after its own look at the number of running calls, under the lock of
    /// the lists.
    #[cfg(feature = "eq")]
    pub(crate) fn orphan_step(&self) {
        let mut looked: Vec<*const crate::eq::EqInner> = Vec::new();
        loop {
            let next = {
                let lists = self.queues();
                if lists.calls > 0 {
                    return;
                }
                let mut next = None;
                for q in &lists.orphans {
                    let p = Arc::as_ptr(q);
                    if looked.contains(&p) {
                        continue;
                    }
                    looked.push(p);
                    let mut s = q.lock();
                    if s.destroy_ready() {
                        q.mark_started(&mut s);
                        next = Some(Arc::clone(q));
                        break;
                    }
                }
                next
            };
            let Some(q) = next else {
                return;
            };
            q.destroy_now();
            self.unhold(&q);
            drop(q);
        }
    }

    /// The kinds of the listed items, in list order.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn listed(&self) -> Vec<&'static str> {
        self.work()
            .iter()
            .map(|w| match w {
                Work::Unmount(_) => "unmount",
                Work::Release(..) => "release",
                #[cfg(feature = "eq")]
                Work::Object(_) => "object",
                #[cfg(feature = "eq")]
                Work::Container(_) => "container",
            })
            .collect()
    }
}

/// Connection registry of one backend (the loaded library, or one in-memory
/// backend).
pub(crate) struct Registry {
    /// The helper thread of this backend, made at the first `close_all`
    /// of the process it belongs to. First field: in a fork child nothing
    /// of the registry is freed before the helper's drop has left it.
    helper: OnceLock<Helper>,
    inner: Mutex<RegistryInner>,
    pub(crate) changed: Condvar,
    /// The counters of `crate::stats`.
    pub(crate) gauges: Arc<Gauges>,
    /// Work for the helper thread, shared with its jobs.
    pub(crate) deferred: Arc<Deferred>,
    /// Raised by every change that can leave a cached directory handle of
    /// a mount of this backend under a path it no longer has: a directory
    /// move. A mount whose own copy is older drops its cache (see
    /// `Mount::dir_handle`).
    pub(crate) dir_epoch: AtomicU64,
    /// Starts of the helper thread that fail on purpose.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) helper_fails: Arc<AtomicUsize>,
    #[cfg(all(test, feature = "mock"))]
    pub(crate) hooks: Arc<Hooks>,
    /// Raised while a `close_all` runs and for good by `shutdown`; every
    /// event queue of the backend refuses submits while it is not 0.
    /// Written only under the registry lock; read under a queue's mutex.
    #[cfg(feature = "eq")]
    pub(crate) submits_closed: AtomicUsize,
}

impl Default for Registry {
    fn default() -> Registry {
        let gauges = Arc::new(Gauges::default());
        Registry {
            helper: OnceLock::new(),
            inner: Mutex::default(),
            changed: Condvar::new(),
            deferred: Arc::new(Deferred::new(Arc::clone(&gauges))),
            gauges,
            dir_epoch: AtomicU64::new(0),
            #[cfg(all(test, feature = "mock"))]
            helper_fails: Arc::default(),
            #[cfg(all(test, feature = "mock"))]
            hooks: Arc::default(),
            #[cfg(feature = "eq")]
            submits_closed: AtomicUsize::new(0),
        }
    }
}

/// System key of an optional system name.
pub(crate) fn system_key(sys_name: Option<&str>) -> String {
    sys_name.unwrap_or(DEFAULT_SYSTEM_NAME).to_string()
}

impl Registry {
    pub(crate) fn lock(&self) -> MutexGuard<'_, RegistryInner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Proof that admission is open now; [`Error::ShuttingDown`] when it
    /// is closed.
    pub(crate) fn admit(&self) -> Result<Admit> {
        let inner = self.lock();
        if !inner.admission_open() {
            return Err(Error::ShuttingDown);
        }
        Ok(Admit {
            epoch: inner.admission_epoch,
        })
    }

    /// The helper of this backend for the process of `stamp`, made when
    /// needed. `None` in another process than that of `stamp`.
    pub(crate) fn helper(&self, stamp: Stamp) -> Option<&Helper> {
        if stamp.is_foreign() {
            return None;
        }
        let h = self.helper.get_or_init(|| {
            Helper::new(
                stamp,
                #[cfg(all(test, feature = "mock"))]
                Arc::clone(&self.helper_fails),
            )
        });
        (!h.stamp().is_foreign()).then_some(h)
    }

    /// List `work` for the helper thread and ask for a job that runs it.
    /// In another process than that of `stamp` the work is dropped, and
    /// its drop does nothing there.
    pub(crate) fn give(&self, stamp: Stamp, work: Work) {
        if stamp.is_foreign() {
            drop(work);
            return;
        }
        {
            // Counted under the lock that lists it: the helper takes the
            // item only after the count includes it.
            let mut list = self.deferred.work();
            list.push(work);
            Gauges::up(&self.gauges.deferred_pending);
        }
        #[cfg(all(test, feature = "mock"))]
        self.hook("WorkListed", &());
        self.ask(stamp);
    }

    /// Ask the helper for a cleanup job; false when it refused. When the
    /// helper refuses (its thread cannot start), the listed work stays where
    /// it is: the next request, or a `close_all` with time left, runs it.
    pub(crate) fn ask(&self, stamp: Stamp) -> bool {
        let Some(helper) = self.helper(stamp) else {
            return false;
        };
        let deferred = Arc::clone(&self.deferred);
        helper.submit(Box::new(move || deferred.cleanup())).is_ok()
    }

    /// Ask the helper for the orphan job, unless a `close_all` or
    /// `shutdown` runs or no queue of a failed creation is listed. A
    /// refusal changes nothing: the list itself is the pending request.
    #[cfg(feature = "eq")]
    pub(crate) fn ask_orphans(&self, stamp: Stamp) {
        {
            let lists = self.deferred.queues();
            if lists.calls > 0 || lists.orphans.is_empty() {
                return;
            }
        }
        let Some(helper) = self.helper(stamp) else {
            return;
        };
        let deferred = Arc::clone(&self.deferred);
        let _ = helper.submit(Box::new(move || deferred.orphan_step()));
    }

    /// The helper, if one was made; never makes one and never waits.
    pub(crate) fn helper_if_made(&self) -> Option<&Helper> {
        self.helper.get()
    }

    /// Whether the registry lock is free now (a `try_lock` succeeds).
    #[cfg(all(test, feature = "mock", feature = "eq"))]
    pub(crate) fn lock_is_free(&self) -> bool {
        self.inner.try_lock().is_ok()
    }

    /// The helper, if one was made.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn helper_made(&self) -> Option<&Helper> {
        self.helper.get()
    }

    /// Run the test hook `name` of this backend.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn hook(&self, name: &'static str, arg: &dyn std::any::Any) {
        self.hooks.run(name, arg);
    }

    /// Return the live entry for `key` (found with `lookup`) or create it with
    /// `create` without holding the lock, then record the new value with
    /// `record` and publish it with `store`, both under the lock. `store`
    /// skips the publication of a value whose chain of records is retired.
    ///
    /// An error of `lookup` (a cached entry whose process check fails) is
    /// returned before anything is reserved: such an entry is neither used
    /// nor replaced by a second connection.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn acquire<T>(
        &self,
        req: &Request,
        key: Key,
        sys_key: &str,
        parent: Option<Parent<'_>>,
        lookup: impl Fn(&RegistryInner) -> Option<Arc<T>>,
        usable: impl Fn(&T) -> Result<bool>,
        suspect: impl Fn(&Arc<T>) -> Option<Link>,
        create: impl FnOnce() -> Result<Arc<T>>,
        record: impl FnOnce(&mut RegistryInner, &Arc<T>),
        store: impl FnOnce(&mut RegistryInner, &Arc<T>),
    ) -> Result<Arc<T>> {
        // Entries found but not used: dropped only after the lock is
        // released (dropping the last reference closes the connection).
        let mut unused: Vec<Arc<T>> = Vec::new();
        // Connections reached for a probe and not probed: dropped after the
        // lock as well.
        let mut links: Vec<Link> = Vec::new();
        let mut inner = self.lock();
        loop {
            // Every time: at the first look, after a wait for the key and
            // after a probe.
            if !inner.admits(req.admit) {
                drop(inner);
                drop((unused, links));
                return Err(Error::ShuttingDown);
            }
            if let Err(e) = inner.check_system(sys_key) {
                drop(inner);
                drop((unused, links));
                return Err(e);
            }
            if let Some(p) = &parent {
                if p.excluded() {
                    drop(inner);
                    drop((unused, links));
                    return Err(Error::Closed);
                }
                let l = p.suspect();
                if Link::due(&l, req) {
                    // Probed with no lock held, then everything is judged
                    // again.
                    drop(inner);
                    if let Some(l) = &l {
                        l.probe(req);
                    }
                    drop(l);
                    inner = self.lock();
                    continue;
                }
                links.extend(l);
            }
            if let Some(found) = lookup(&inner) {
                match usable(&found) {
                    Ok(true) => {
                        let l = suspect(&found);
                        if Link::due(&l, req) {
                            drop(inner);
                            drop(found);
                            if let Some(l) = &l {
                                l.probe(req);
                            }
                            drop(l);
                            inner = self.lock();
                            continue;
                        }
                        drop(inner);
                        drop((unused, links, l));
                        return Ok(found);
                    }
                    Ok(false) => unused.push(found),
                    Err(e) => {
                        drop(inner);
                        unused.push(found);
                        drop((unused, links));
                        return Err(e);
                    }
                }
            }
            if !inner.pending.contains(&key) {
                break;
            }
            // Look again only once the reservation of this key is gone, so
            // an entry is set aside at most once per reservation, not once
            // per notification of the shared condition variable. A closing
            // of admission ends the wait too.
            #[cfg(all(test, feature = "mock"))]
            self.hook("WaiterWaits", &());
            inner = self
                .changed
                .wait_while(inner, |i| i.pending.contains(&key) && i.admits(req.admit))
                .unwrap_or_else(|e| e.into_inner());
            #[cfg(all(test, feature = "mock"))]
            {
                drop(inner);
                self.hook("WaiterWoke", &());
                inner = self.lock();
            }
        }
        inner.reserve(&key, sys_key);
        let counted = RESERVED.with(|r| {
            let outermost = r.get() == 0;
            r.set(r.get() + 1);
            outermost
        });
        if counted {
            inner.creating += 1;
        }
        drop(inner);
        drop((unused, links));
        // Given back on every path, also when `create` panics.
        let reservation = Reservation {
            registry: self,
            key,
            counted,
        };
        let result = create();
        let mut inner = self.lock();
        match result {
            Err(e) => {
                // A request that began before admission closed is told
                // about the closing first.
                let e = if inner.admits(req.admit) {
                    e
                } else {
                    Error::ShuttingDown
                };
                drop(inner);
                drop(reservation);
                Err(e)
            }
            Ok(v) => {
                inner.system.get_or_insert_with(|| sys_key.to_string());
                // Recorded always: a native handle was opened.
                record(&mut inner, &v);
                if !inner.admits(req.admit) {
                    // Refused: the value is closed again while its key is
                    // still reserved.
                    drop(inner);
                    drop(v);
                    drop(reservation);
                    return Err(Error::ShuttingDown);
                }
                store(&mut inner, &v);
                drop(inner);
                drop(reservation);
                Ok(v)
            }
        }
    }

    /// Reserve `(pool, label)` for a creation: waits for a destroy of the
    /// same strings, and destroys of them wait until the guard drops. Other
    /// creations of the label do not wait. The lock is not held during the
    /// creation.
    pub(crate) fn reserve_create(&self, pool: &str, label: &str) -> CreateGuard<'_> {
        let name = (pool.to_string(), label.to_string());
        let mut inner = self
            .changed
            .wait_while(self.lock(), |i| i.destroying.contains(&name))
            .unwrap_or_else(|e| e.into_inner());
        *inner.creating_conts.entry(name.clone()).or_default() += 1;
        CreateGuard {
            registry: self,
            name,
        }
    }

    /// Reserve the container keys of `(pool, cont)` in both access modes for
    /// a destroy: waits for creations of the same strings, then
    /// [`Error::Busy`] when the container is live or being opened under
    /// them; otherwise opens and creations of them wait until the guard
    /// drops. The lock is not held during the destroy call.
    pub(crate) fn reserve_destroy(&self, pool: &str, cont: &str) -> Result<DestroyGuard<'_>> {
        let mut upgraded = Upgraded::default();
        let r = self.reserve_destroy_with(pool, cont, &mut upgraded);
        // The lock is released: a last reference may close its connection
        // now.
        drop(upgraded);
        r
    }

    fn reserve_destroy_with(
        &self,
        pool: &str,
        cont: &str,
        upgraded: &mut Upgraded,
    ) -> Result<DestroyGuard<'_>> {
        let name = (pool.to_string(), cont.to_string());
        let mut inner = self
            .changed
            .wait_while(self.lock(), |i| i.creating_conts.contains_key(&name))
            .unwrap_or_else(|e| e.into_inner());
        if inner.container_in_use(pool, cont, upgraded)? {
            return Err(Error::busy_open(1));
        }
        inner.destroying.insert(name.clone());
        let mut keys = Vec::new();
        use crate::dfs::Consistency;
        for access in [Access::ReadOnly, Access::ReadWrite] {
            let mut reserve = |k: Key| {
                inner.pending.insert(k.clone());
                keys.push(k);
            };
            reserve(Key::Cont(pool.to_string(), cont.to_string(), access));
            for mode in [
                Consistency::Auto,
                Consistency::Relaxed,
                Consistency::Balanced,
            ] {
                reserve(Key::Mount(pool.to_string(), cont.to_string(), access, mode));
            }
        }
        Ok(DestroyGuard {
            registry: self,
            name,
            keys,
        })
    }

    /// A request value for one public call: [`Error::ShuttingDown`] while
    /// admission is closed.
    pub(crate) fn request(&self) -> Result<Request> {
        Ok(Request::new(self.admit()?))
    }

    /// The shared pool connection for `(name, access)`.
    pub(crate) fn pool(
        &self,
        backend: &Arc<dyn Raw>,
        name: &str,
        sys_name: Option<&str>,
        access: Access,
    ) -> Result<Arc<PoolConn>> {
        let req = self.request()?;
        self.pool_for(&req, backend, name, sys_name, access)
    }

    /// [`Registry::pool`] for a request.
    pub(crate) fn pool_for(
        &self,
        req: &Request,
        backend: &Arc<dyn Raw>,
        name: &str,
        sys_name: Option<&str>,
        access: Access,
    ) -> Result<Arc<PoolConn>> {
        if name.is_empty() {
            return Err(Error::InvalidArgument("pool is empty"));
        }
        let sys_key = system_key(sys_name);
        let map_key = (name.to_string(), access);
        self.acquire(
            req,
            Key::Pool(name.to_string(), access),
            &sys_key,
            None,
            |r| r.pools.get(&map_key).and_then(Weak::upgrade),
            PoolConn::reusable,
            Link::below_pool,
            || {
                let stamp = Stamp::fresh()?;
                PoolConn::connect(
                    backend.clone(),
                    name,
                    sys_name,
                    access,
                    stamp,
                    Arc::clone(&self.gauges),
                )
                .map(Arc::new)
            },
            |r, p| r.record(&p.native, Weakly::Pool(Arc::downgrade(p))),
            |r, p| {
                if p.native.excluded() {
                    return;
                }
                r.pools.retain(|_, w| w.strong_count() > 0);
                r.pools.insert(map_key.clone(), Arc::downgrade(p));
            },
        )
    }

    /// The shared container connection for `(pool, cont, access)`; connects
    /// the pool first when needed.
    pub(crate) fn container(
        &self,
        backend: &Arc<dyn Raw>,
        pool: &str,
        cont: &str,
        sys_name: Option<&str>,
        access: Access,
    ) -> Result<Arc<ContConn>> {
        let req = self.request()?;
        self.container_for(&req, backend, pool, cont, sys_name, access)
    }

    /// [`Registry::container`] for a request.
    pub(crate) fn container_for(
        &self,
        req: &Request,
        backend: &Arc<dyn Raw>,
        pool: &str,
        cont: &str,
        sys_name: Option<&str>,
        access: Access,
    ) -> Result<Arc<ContConn>> {
        loop {
            let p = self.pool_for(req, backend, pool, sys_name, access)?;
            match self.container_on_for(req, &p, cont) {
                // The pool chosen was retired meanwhile, for one by the
                // probe of its cached container: choose a pool again.
                Err(Error::Closed) if p.native.excluded() => continue,
                r => return r,
            }
        }
    }

    /// The shared container connection for `cont` on an existing pool
    /// connection (whose name and access mode make the key).
    pub(crate) fn container_on(&self, pool: &Arc<PoolConn>, cont: &str) -> Result<Arc<ContConn>> {
        let req = self.request()?;
        self.container_on_for(&req, pool, cont)
    }

    /// [`Registry::container_on`] for a request.
    ///
    /// A pool whose record is retired gets no new container
    /// ([`Error::Closed`]); a marked pool is probed first. A cached
    /// container is shared only when it was made on this very pool
    /// connection.
    pub(crate) fn container_on_for(
        &self,
        req: &Request,
        pool: &Arc<PoolConn>,
        cont: &str,
    ) -> Result<Arc<ContConn>> {
        if cont.is_empty() {
            return Err(Error::InvalidArgument("container is empty"));
        }
        let sys_key = system_key(pool.sys_name.as_deref());
        let map_key = (pool.name.clone(), cont.to_string(), pool.access);
        self.acquire(
            req,
            Key::Cont(pool.name.clone(), cont.to_string(), pool.access),
            &sys_key,
            Some(Parent::Pool(pool)),
            |r| r.conts.get(&map_key).and_then(Weak::upgrade),
            |c| Ok(c.reusable()? && std::ptr::eq(c.made_on.as_ptr(), Arc::as_ptr(pool))),
            Link::below_cont,
            || {
                let stamp = Stamp::fresh()?;
                ContConn::open(pool.clone(), cont, stamp).map(Arc::new)
            },
            |r, c| {
                r.record(&c.native, Weakly::Cont(Arc::downgrade(c)));
                r.open_conts
                    .retain(|e| e.2.load(Ordering::SeqCst) != life::CLOSED);
                r.open_conts
                    .push((c.pool_name.clone(), c.name.clone(), Arc::clone(&c.life)));
            },
            |r, c| {
                if c.native.excluded() {
                    return;
                }
                r.conts.retain(|_, w| w.strong_count() > 0);
                r.conts.insert(map_key.clone(), Arc::downgrade(c));
            },
        )
    }
}

/// Shared setup of the tests of container and mount closes.
#[cfg(all(test, feature = "mock"))]
pub(crate) mod support {
    use super::*;
    use crate::cont::{Container, ContainerOptions};
    use crate::gate::testing;
    use crate::mock::{MemDfs, PauseHandle};
    use crate::Dfs;
    use std::thread::JoinHandle;

    /// Bounds a failing run only.
    pub(crate) const LIMIT: Duration = Duration::from_secs(10);
    pub(crate) const ZERO: Duration = Duration::ZERO;

    pub(crate) struct Fixture {
        pub(crate) mem: Arc<MemDfs>,
        pub(crate) cont: Container,
    }

    impl Fixture {
        pub(crate) fn conn(&self) -> &Arc<ContConn> {
            &self.cont.conn
        }

        /// A new user of the shared mount, or a new mount.
        pub(crate) fn mount(&self) -> Dfs {
            self.cont.mount_dfs().unwrap()
        }

        pub(crate) fn calls(&self, op: &str) -> u64 {
            self.mem.calls(op)
        }

        /// Sleeps of closes on the container gate so far.
        pub(crate) fn waits(&self) -> usize {
            self.cont.conn.gate.waits.load(Ordering::SeqCst)
        }

        /// Drop `dfs`, its last user, in a thread, and wait until that
        /// thread is inside `dfs_umount`.
        pub(crate) fn park_drop(&self, dfs: Dfs) -> Parked {
            self.park_drop_with(dfs, self.mem.pause_next("dfs_umount"))
        }

        /// As [`Fixture::park_drop`], with that `dfs_umount` failing with
        /// `errno` once released.
        pub(crate) fn park_failing_drop(&self, dfs: Dfs, errno: i32) -> Parked {
            self.park_drop_with(dfs, self.mem.pause_failing("dfs_umount", errno))
        }

        fn park_drop_with(&self, dfs: Dfs, pause: PauseHandle) -> Parked {
            let t = std::thread::spawn(move || drop(dfs));
            assert!(pause.wait_entered(LIMIT), "the unmount never started");
            Parked {
                pause,
                thread: Some(t),
            }
        }

        /// Close `dfs` in a thread, and wait until that thread is inside
        /// `dfs_umount`.
        pub(crate) fn park_close(&self, dfs: Dfs) -> ParkedClose {
            let pause = self.mem.pause_next("dfs_umount");
            let t = std::thread::spawn(move || dfs.close(Duration::from_secs(30)));
            assert!(pause.wait_entered(LIMIT), "the unmount never started");
            ParkedClose {
                pause,
                thread: Some(t),
            }
        }

        /// Run `cont.query()` in a thread, and wait until it is inside
        /// `daos_cont_query` (it holds a pass of the container gate).
        pub(crate) fn park_query(&self) -> ParkedClose {
            let pause = self.mem.pause_next("daos_cont_query");
            let c = self.cont.clone();
            let t = std::thread::spawn(move || c.query().map(|_| ()));
            assert!(pause.wait_entered(LIMIT), "the query never started");
            ParkedClose {
                pause,
                thread: Some(t),
            }
        }
    }

    /// A thread stopped inside a mock call; released and joined on drop.
    pub(crate) struct Parked {
        pub(crate) pause: PauseHandle,
        thread: Option<JoinHandle<()>>,
    }

    impl Parked {
        /// Let the call continue and join the thread.
        pub(crate) fn finish(mut self) {
            self.pause.release();
            if let Some(t) = self.thread.take() {
                t.join().unwrap();
            }
        }
    }

    impl Drop for Parked {
        fn drop(&mut self) {
            self.pause.release();
            if let Some(t) = self.thread.take() {
                let _ = t.join();
            }
        }
    }

    /// As [`Parked`], for a thread with a result.
    pub(crate) struct ParkedClose {
        pub(crate) pause: PauseHandle,
        thread: Option<JoinHandle<Result<()>>>,
    }

    impl ParkedClose {
        /// Let the call continue, join the thread and return its result.
        pub(crate) fn finish(mut self) -> Result<()> {
            self.pause.release();
            self.thread.take().expect("joined once").join().unwrap()
        }
    }

    impl Drop for ParkedClose {
        fn drop(&mut self) {
            self.pause.release();
            if let Some(t) = self.thread.take() {
                let _ = t.join();
            }
        }
    }

    /// A container "mock" on pool "mock" of a new backend.
    pub(crate) fn fixture() -> Fixture {
        testing::clear();
        let mem = Arc::new(MemDfs::new());
        let cont =
            Container::open_mock(mem.clone(), &ContainerOptions::new("mock", "mock")).unwrap();
        Fixture { mem, cont }
    }

    /// Plain mode first, then [`fixture`]. Only in a process of its own.
    pub(crate) fn fixture_plain() -> Fixture {
        crate::fork::testing::force_plain();
        fixture()
    }

    /// The counts of a `Busy`.
    pub(crate) fn busy<T: std::fmt::Debug>(r: &Result<T>) -> (usize, usize, usize) {
        match r {
            Err(Error::Busy {
                in_flight,
                transactions,
                open_connections,
                async_in_flight: 0,
            }) => (*in_flight, *transactions, *open_connections),
            other => panic!("not Busy: {other:?}"),
        }
    }

    /// The errno of a failed `dfs_umount`.
    pub(crate) fn umount_errno<T: std::fmt::Debug>(r: &Result<T>) -> i32 {
        match r {
            Err(Error::Dfs {
                op: "dfs_umount",
                errno,
                ..
            }) => *errno,
            other => panic!("not a dfs_umount error: {other:?}"),
        }
    }

    /// The process ids of a `Forked`.
    pub(crate) fn forked<T: std::fmt::Debug>(r: &Result<T>) -> (u32, u32) {
        match r {
            Err(Error::Forked {
                created_pid,
                current_pid,
            }) => (*created_pid, *current_pid),
            other => panic!("not Forked: {other:?}"),
        }
    }

    /// The tags of the states of `mounts`.
    pub(crate) fn tags(states: &[u64]) -> Vec<u8> {
        states.iter().map(|s| state::tag(*s)).collect()
    }

    /// The mount behind `dfs`.
    pub(crate) fn core(dfs: &Dfs) -> Arc<Mount> {
        dfs.mount.core()
    }

    /// The listed mounts of `conn`.
    pub(crate) fn listed(conn: &ContConn) -> Vec<Arc<Mount>> {
        conn.mounts.lock().unwrap().clone()
    }

    /// A one-shot signal between threads.
    pub(crate) fn signal() -> (
        std::sync::mpsc::SyncSender<()>,
        std::sync::mpsc::Receiver<()>,
    ) {
        std::sync::mpsc::sync_channel(1)
    }

    /// Wait for a signal, bounded by [`LIMIT`].
    pub(crate) fn wait(rx: &std::sync::mpsc::Receiver<()>) {
        rx.recv_timeout(LIMIT).expect("no signal");
    }

    /// Wait until no deferred work of `m` is left, up to `LIMIT`.
    pub(crate) fn settled(m: &MemDfs) -> bool {
        let end = std::time::Instant::now() + LIMIT;
        while m.stats().deferred_pending != 0 {
            if std::time::Instant::now() >= end {
                return false;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        true
    }

    /// The kinds of the listed work of `m`, sorted.
    pub(crate) fn work_listed(m: &MemDfs) -> Vec<&'static str> {
        let mut v = m.registry().deferred.listed();
        v.sort_unstable();
        v
    }
}

#[cfg(all(test, feature = "mock"))]
mod tests {
    use super::*;
    use crate::fork::testing::{
        count_raw_pid_reads, force_plain, rerun_alone, with_pid_fault_at, with_raw_pid_once_after,
    };
    use crate::mock::MemDfs;
    use crate::pool::PoolOptions;
    use crate::{Dfs, Pool};

    const RW: Access = Access::ReadWrite;
    const SECS: Duration = Duration::from_secs(5);

    /// Plain mode first, then the backend, then its init.
    fn plain_mock() -> (Arc<MemDfs>, Arc<dyn Raw>) {
        force_plain();
        let mem = Arc::new(MemDfs::new());
        mem.ensure_init().unwrap();
        let backend: Arc<dyn Raw> = mem.clone();
        (mem, backend)
    }

    fn is_forked<T>(r: &Result<T>) -> bool {
        matches!(r, Err(Error::Forked { .. }))
    }

    /// A lookup that filters with a boolean takes the failed check for a
    /// closed entry, drops it and connects again (a second
    /// `daos_pool_connect2` and a second handle), wherever the stamp for the
    /// new connection is taken.
    #[test]
    fn failed_pid_read_keeps_the_cached_pool() {
        if rerun_alone("conn::tests::failed_pid_read_keeps_the_cached_pool") {
            return;
        }
        let (mem, backend) = plain_mock();
        let registry = backend.registry();
        let p1 = registry.pool(&backend, "p", None, RW).unwrap();
        assert_eq!(mem.calls("daos_pool_connect2"), 1);
        assert_eq!(mem.open_pool_handles(), 1);
        // A healthy cached hit of the same call; the entry's check is its
        // last pid read.
        let call = || registry.pool(&backend, "p", None, RW);
        let mut hit = None;
        let n = count_raw_pid_reads(|| hit = Some(call()));
        assert!(n >= 1);
        assert!(Arc::ptr_eq(&hit.unwrap().unwrap(), &p1));
        let r = with_raw_pid_once_after(n - 1, -1, call);
        assert!(is_forked(&r), "{:?}", r.err());
        assert_eq!(mem.calls("daos_pool_connect2"), 1);
        assert_eq!(mem.open_pool_handles(), 1);
        assert!(Arc::ptr_eq(&call().unwrap(), &p1));
        assert_eq!(mem.calls("daos_pool_connect2"), 1);
        assert_eq!(mem.open_pool_handles(), 1);
    }

    /// A lookup that filters with a boolean opens the container a second
    /// time.
    #[test]
    fn failed_pid_read_keeps_the_cached_container() {
        if rerun_alone("conn::tests::failed_pid_read_keeps_the_cached_container") {
            return;
        }
        let (mem, backend) = plain_mock();
        let registry = backend.registry();
        let p = registry.pool(&backend, "p", None, RW).unwrap();
        let c1 = registry.container_on(&p, "c").unwrap();
        assert_eq!(mem.calls("daos_cont_open2"), 1);
        let call = || registry.container_on(&p, "c");
        let mut hit = None;
        let n = count_raw_pid_reads(|| hit = Some(call()));
        assert!(n >= 1);
        assert!(Arc::ptr_eq(&hit.unwrap().unwrap(), &c1));
        let r = with_raw_pid_once_after(n - 1, -1, call);
        assert!(is_forked(&r), "{:?}", r.err());
        assert_eq!(mem.calls("daos_cont_open2"), 1);
        assert!(Arc::ptr_eq(&call().unwrap(), &c1));
        assert_eq!(mem.calls("daos_cont_open2"), 1);
    }

    /// Positive control: an entry that is really closed is replaced.
    #[test]
    fn closed_entry_is_still_replaced() {
        if rerun_alone("conn::tests::closed_entry_is_still_replaced") {
            return;
        }
        let (mem, backend) = plain_mock();
        let registry = backend.registry();
        let p1 = registry.pool(&backend, "p", None, RW).unwrap();
        p1.close(SECS).unwrap();
        let p2 = registry.pool(&backend, "p", None, RW).unwrap();
        assert_eq!(mem.calls("daos_pool_connect2"), 2);
        assert!(!Arc::ptr_eq(&p1, &p2));

        let c = registry.container_on(&p2, "c").unwrap();
        let options = crate::dfs::MountOptions::default();
        let m1 = crate::dfs::mount_on(&c, None, &options).unwrap();
        m1.close(SECS).unwrap();
        let m2 = crate::dfs::mount_on(&c, None, &options).unwrap();
        assert_eq!(mem.calls("dfs_mount"), 2);
        assert!(!Arc::ptr_eq(&m1, &m2));
    }

    /// With a boolean check the container looks unused, the reservation
    /// succeeds and the forced destroy reaches DAOS (`daos_cont_destroy2`
    /// becomes 1).
    #[test]
    fn failed_pid_read_does_not_free_a_container_for_destroy() {
        if rerun_alone("conn::tests::failed_pid_read_does_not_free_a_container_for_destroy") {
            return;
        }
        let (mem, backend) = plain_mock();
        let registry = backend.registry();
        let pool = Pool::connect_mock(mem.clone(), &PoolOptions::new("p")).unwrap();
        let _cont = pool.open_container("c").unwrap();
        let mut first = None;
        let n = count_raw_pid_reads(|| first = Some(pool.destroy_container("c", true)));
        assert!(matches!(first, Some(Err(Error::Busy { .. }))));
        let k = count_raw_pid_reads(|| {
            assert!(matches!(
                registry.reserve_destroy("p", "c"),
                Err(Error::Busy { .. })
            ));
        });
        assert!(k >= 1 && n >= k);
        // The first read inside the reservation fails, all others are
        // healthy.
        let r = with_raw_pid_once_after(n - k, -1, || pool.destroy_container("c", true));
        assert!(is_forked(&r), "{:?}", r.err());
        assert_eq!(mem.calls("daos_cont_destroy2"), 0);
        let r = with_raw_pid_once_after(0, -1, || registry.reserve_destroy("p", "c").map(|_| ()));
        assert!(is_forked(&r), "{:?}", r.err());
        assert!(matches!(
            pool.destroy_container("c", true),
            Err(Error::Busy { .. })
        ));
        assert_eq!(mem.calls("daos_cont_destroy2"), 0);
    }

    /// The process check inside `ContConn::release` fails after the entry
    /// check of `close` passed. An implementation that answers `Ok` here
    /// fails.
    #[test]
    fn container_release_reports_a_failed_process_check() {
        if rerun_alone("conn::tests::container_release_reports_a_failed_process_check") {
            return;
        }
        let (mem, _) = plain_mock();
        // A separate view of the pool of the mount: the pool reference of the
        // container is not the last one. Were it the last, dropping it later,
        // once the pid reads again, would attempt a disconnect, which the
        // mock refuses with -DER_BUSY while the skipped container handle is
        // open; marking the container done does not prevent that attempt.
        let pool = Pool::connect_mock(mem.clone(), &PoolOptions::new("mock")).unwrap();
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        let umount = mem.calls("dfs_umount");
        let cont_close = mem.calls("daos_cont_close");
        let disconnect = mem.calls("daos_pool_disconnect");
        let r = with_pid_fault_at("cont_release", || dfs.close(SECS));
        assert!(is_forked(&r), "{:?}", r.err());
        assert_eq!(mem.calls("dfs_umount"), umount + 1);
        assert_eq!(mem.calls("daos_cont_close"), cont_close);
        assert_eq!(mem.calls("daos_pool_disconnect"), disconnect);
        drop(dfs);
        assert_eq!(mem.calls("daos_pool_disconnect"), disconnect);
        // The native container handle is still open: a forced destroy is
        // refused although no connection of the container is left.
        assert!(matches!(
            pool.destroy_container("mock", true),
            Err(Error::Busy { .. })
        ));
        assert_eq!(mem.calls("daos_cont_destroy2"), 0);
        drop(pool);
        // The container was marked done: no close for it, also now.
        assert_eq!(mem.calls("daos_cont_close"), cont_close);
    }

    /// The last reference of a container drops while a destroy scans the
    /// registry: the scan's own reference is the last one. Its close runs
    /// only after the registry lock was released, so while that close is
    /// held in the mock a registry call for another key completes. A close
    /// that fails keeps the container busy for later destroys.
    #[test]
    fn last_reference_dropped_during_the_destroy_scan() {
        if rerun_alone("conn::tests::last_reference_dropped_during_the_destroy_scan") {
            return;
        }
        let (mem, backend) = plain_mock();
        let registry = backend.registry();
        let p = registry.pool(&backend, "p", None, RW).unwrap();
        let c = registry.container_on(&p, "c").unwrap();
        mem.fail_next("daos_cont_close", -1012);
        let pause = mem.pause_next("daos_cont_close");
        let scan = {
            let backend = backend.clone();
            std::thread::spawn(move || {
                // After the scan upgraded the container, the only other
                // reference goes.
                AFTER_UPGRADE.with(|h| *h.borrow_mut() = Some(Box::new(move || drop(c))));
                let r = backend.registry().reserve_destroy("p", "c").map(|_| ());
                let hook_ran = AFTER_UPGRADE.with(|h| h.borrow().is_none());
                (r, hook_ran)
            })
        };
        assert!(pause.wait_entered(SECS), "the last close never started");
        // The scan thread is inside daos_cont_close; the registry is free.
        let other = registry.pool(&backend, "q", None, RW).unwrap();
        drop(other);
        pause.release();
        let (r, hook_ran) = scan.join().unwrap();
        assert!(hook_ran, "hook not run");
        assert!(matches!(r, Err(Error::Busy { .. })), "{r:?}");
        assert_eq!(mem.calls("daos_cont_close"), 1);
        // No connection is left; the failed close keeps the destroy busy.
        assert!(registry
            .lock()
            .conts
            .values()
            .all(|w| w.upgrade().is_none()));
        assert!(matches!(
            registry.reserve_destroy("p", "c"),
            Err(Error::Busy { .. })
        ));
        let pool = Pool::connect_mock(mem.clone(), &PoolOptions::new("p")).unwrap();
        assert!(matches!(
            pool.destroy_container("c", true),
            Err(Error::Busy { .. })
        ));
        assert_eq!(mem.calls("daos_cont_destroy2"), 0);
    }

    /// The last reference of a container is dropped and its
    /// `daos_cont_close` is still running: a forced destroy is busy and makes
    /// no DAOS call. Once the close succeeded the container can be destroyed.
    #[test]
    fn destroy_during_the_last_close_is_busy() {
        if rerun_alone("conn::tests::destroy_during_the_last_close_is_busy") {
            return;
        }
        let mem = Arc::new(MemDfs::new());
        let pool = Pool::connect_mock(mem.clone(), &PoolOptions::new("p")).unwrap();
        let cont = pool.open_container("c").unwrap();
        let pause = mem.pause_next("daos_cont_close");
        let t = std::thread::spawn(move || drop(cont));
        assert!(pause.wait_entered(SECS));
        let registry = mem.registry();
        assert!(registry
            .lock()
            .conts
            .values()
            .all(|w| w.upgrade().is_none()));
        assert!(matches!(
            pool.destroy_container("c", true),
            Err(Error::Busy { .. })
        ));
        assert_eq!(mem.calls("daos_cont_destroy2"), 0);
        pause.release();
        t.join().unwrap();
        assert_eq!(mem.calls("daos_cont_close"), 1);
        // The record went with the successful close.
        pool.destroy_container("c", true).unwrap();
        assert_eq!(mem.calls("daos_cont_destroy2"), 1);
        // Later connections under one name leave nothing behind once their
        // closes succeeded: storing a connection drops the entries of
        // handles that were closed.
        let first = pool.open_container("e").unwrap();
        first.close(SECS).unwrap();
        let again = pool.open_container("e").unwrap();
        {
            let inner = registry.lock();
            assert_eq!(inner.open_conts.len(), 1, "closed entries were kept");
            assert_ne!(inner.open_conts[0].2.load(Ordering::SeqCst), life::CLOSED);
        }
        again.close(SECS).unwrap();
        assert!(registry
            .lock()
            .open_conts
            .iter()
            .all(|(_, _, l)| l.load(Ordering::SeqCst) == life::CLOSED));
        pool.destroy_container("e", true).unwrap();
        assert_eq!(mem.calls("daos_cont_destroy2"), 2);
    }

    /// The last two leases of a pool are released by two threads at once:
    /// exactly one of them gets the connection and reports the failed
    /// disconnect. With "try to take it, else drop the lease" both can miss
    /// it, and the last drop disconnects without a report.
    #[test]
    fn concurrent_last_releases_report_once() {
        use std::sync::Barrier;
        const ROUNDS: usize = 5_000;
        let mem = Arc::new(MemDfs::new());
        mem.ensure_init().unwrap();
        let backend: Arc<dyn Raw> = mem.clone();
        let registry = backend.registry();
        let barrier = Arc::new(Barrier::new(2));
        for round in 0..ROUNDS {
            let p = registry.pool(&backend, "p", None, RW).unwrap();
            mem.fail_next("daos_pool_disconnect", -1003);
            let other = Arc::clone(&p);
            let b = Arc::clone(&barrier);
            let t = std::thread::spawn(move || {
                b.wait();
                PoolConn::release(other)
            });
            barrier.wait();
            let mine = PoolConn::release(p);
            let theirs = t.join().unwrap();
            let errors = usize::from(mine.is_err()) + usize::from(theirs.is_err());
            assert_eq!(errors, 1, "round {round}: {mine:?} {theirs:?}");
        }
    }

    /// The process check inside `PoolConn::release` fails after the entry
    /// check of `close` passed.
    #[test]
    fn pool_release_reports_a_failed_process_check() {
        if rerun_alone("conn::tests::pool_release_reports_a_failed_process_check") {
            return;
        }
        let (mem, _) = plain_mock();
        let pool = Pool::connect_mock(mem.clone(), &PoolOptions::new("p")).unwrap();
        let cont = pool.open_container("c").unwrap();
        // The container's connection now holds the last pool reference.
        drop(pool);
        let cont_close = mem.calls("daos_cont_close");
        let disconnect = mem.calls("daos_pool_disconnect");
        let r = with_pid_fault_at("pool_release", || cont.close(SECS));
        assert!(is_forked(&r), "{:?}", r.err());
        assert_eq!(mem.calls("daos_cont_close"), cont_close + 1);
        assert_eq!(mem.calls("daos_pool_disconnect"), disconnect);
        drop(cont);
        assert_eq!(mem.calls("daos_pool_disconnect"), disconnect);
    }
}

/// Container close against mounts being unmounted, transactions and calls.
#[cfg(all(test, feature = "mock"))]
mod close_tests {
    use super::support::*;
    use super::*;
    use crate::gate::testing;
    use crate::tx::TxMode;
    use std::cell::RefCell as Cell2;
    use std::rc::Rc;

    const T30: Duration = Duration::from_secs(30);
    const T1: Duration = Duration::from_secs(1);

    fn closed_count(f: &Fixture) -> u64 {
        f.calls("daos_cont_close")
    }

    /// Record every `Check` the close returns.
    fn record_checks() -> Rc<Cell2<Vec<&'static str>>> {
        let seen = Rc::new(Cell2::new(Vec::new()));
        let s = seen.clone();
        testing::record("CheckReturned", None, move |c| {
            let c = c.downcast_ref::<Check>().unwrap();
            s.borrow_mut().push(match c {
                Check::Ready => "ready",
                Check::Wait(_) => "wait",
                Check::Fail(_) => "fail",
            });
        });
        seen
    }

    #[test]
    fn close_waits_for_a_mount_being_dropped() {
        let f = fixture();
        let parked = f.park_drop(f.mount());
        let r = f.cont.close(ZERO);
        assert_eq!(busy(&r), (0, 0, 1));
        assert!(!f.cont.is_closed());
        assert_eq!(closed_count(&f), 0);
        parked.finish();
        f.cont.close(T1).unwrap();
        assert_eq!(closed_count(&f), 1);

        // The unmount ends while the close waits for it.
        let f = fixture();
        let parked = RefCell::new(Some(f.park_drop(f.mount())));
        testing::set("AfterVerdict", None, move |_| {
            parked.borrow_mut().take().unwrap().finish();
        });
        f.cont.close(T30).unwrap();
        assert_eq!(closed_count(&f), 1);
    }

    #[test]
    fn busy_close_leaves_the_new_mount_usable() {
        let f = fixture();
        let parked = f.park_drop(f.mount());
        let b = f.mount();
        assert_eq!(f.calls("dfs_mount"), 2);
        let r = f.cont.close(ZERO);
        assert_eq!(busy(&r), (0, 0, 1));
        b.write("/x", b"1").unwrap();
        assert_eq!(b.read("/x").unwrap(), b"1");
        assert_eq!(f.calls("dfs_umount"), 1);
        assert_eq!(closed_count(&f), 0);
        parked.finish();
    }

    #[test]
    fn mount_states_are_taken_at_one_instant() {
        let f = fixture();
        let parked_a = f.park_drop(f.mount());
        let b = f.mount();
        let mounts = listed(f.conn());
        assert_eq!(mounts.len(), 2);
        let closing = Rc::new(Cell2::new(None));
        {
            let closing = closing.clone();
            let mem = f.mem.clone();
            let b = b.clone();
            let parked_a = RefCell::new(Some(parked_a));
            testing::set("AfterStateRead", Some(0), move |_| {
                parked_a.borrow_mut().take().unwrap().finish();
                let pause = mem.pause_next("dfs_umount");
                let b = b.clone();
                let t = std::thread::spawn(move || b.close(T30));
                assert!(pause.wait_entered(LIMIT));
                *closing.borrow_mut() = Some((pause, t));
            });
        }
        let (states, _, _) = f.conn().observe_again(&mounts);
        assert_eq!(tags(&states), [state::UNMOUNTED, state::UNMOUNTING]);
        let (pause, t) = closing.borrow_mut().take().unwrap();
        pause.release();
        t.join().unwrap().unwrap();
    }

    #[test]
    fn two_unmounts_at_once_are_two() {
        let f = fixture();
        let parked_a = f.park_drop(f.mount());
        let b = f.mount();
        let parked_b = f.park_close(b);
        let r = f.cont.close(ZERO);
        assert_eq!(busy(&r), (0, 0, 2));
        assert_eq!(closed_count(&f), 0);
        parked_a.finish();
        parked_b.finish().unwrap();
    }

    #[test]
    fn list_members_are_checked_with_the_states() {
        // A mount added after the list was read.
        let f = fixture();
        let parked_a = f.park_drop(f.mount());
        let made = Rc::new(Cell2::new(None));
        {
            let made = made.clone();
            let cont = f.cont.clone();
            testing::set("AfterListClone", None, move |_| {
                *made.borrow_mut() = Some(cont.mount_dfs().unwrap());
            });
        }
        let o = f.conn().observe(Deadline::after(LIMIT)).unwrap();
        assert_eq!(o.mounts.len(), 2);
        assert!(made.borrow().is_some());
        parked_a.finish();

        // A mount added and one removed after the list was read.
        let f = fixture();
        let parked_a = RefCell::new(Some(f.park_drop(f.mount())));
        let closing = Rc::new(Cell2::new(None));
        {
            let closing = closing.clone();
            let cont = f.cont.clone();
            let mem = f.mem.clone();
            testing::set("AfterListClone", None, move |_| {
                let b = cont.mount_dfs().unwrap();
                let pause = mem.pause_next("dfs_umount");
                let t = std::thread::spawn(move || b.close(T30));
                assert!(pause.wait_entered(LIMIT));
                parked_a.borrow_mut().take().unwrap().finish();
                *closing.borrow_mut() = Some((pause, t));
            });
        }
        let o = f.conn().observe(Deadline::after(LIMIT)).unwrap();
        assert_eq!(tags(&o.states), [state::UNMOUNTING]);
        let (pause, t) = closing.borrow_mut().take().unwrap();
        pause.release();
        t.join().unwrap().unwrap();
    }

    #[test]
    fn mount_closed_after_the_verdict_alone_is_no_reason_for_busy() {
        let f = fixture();
        let b = RefCell::new(Some(f.mount()));
        testing::set("AfterVerdict", None, move |_| {
            let b = b.borrow_mut().take().unwrap();
            std::thread::spawn(move || b.close(T1))
                .join()
                .unwrap()
                .unwrap();
        });
        let seen = record_checks();
        f.cont.close(ZERO).unwrap();
        assert_eq!(closed_count(&f), 1);
        assert_eq!(*seen.borrow(), ["ready"]);
    }

    #[test]
    fn mount_without_a_user_is_unmounted_once() {
        // A's last user is dropped; its drop has not taken the exchange.
        fn park_view_drop(f: &Fixture) -> (std::sync::mpsc::SyncSender<()>, JoinHandle<()>) {
            let a = f.mount();
            let (at_tx, at_rx) = signal();
            let (go_tx, go_rx) = signal();
            let t = std::thread::spawn(move || {
                testing::set("ViewDropBeforeUnmount", None, move |_| {
                    at_tx.send(()).unwrap();
                    wait(&go_rx);
                });
                drop(a);
            });
            wait(&at_rx);
            (go_tx, t)
        }
        use std::thread::JoinHandle;

        let f = fixture();
        let (go, t) = park_view_drop(&f);
        let _b = f.mount();
        f.cont.close(T1).unwrap();
        assert_eq!(f.calls("dfs_umount"), 2);
        go.send(()).unwrap();
        t.join().unwrap();
        assert_eq!(f.calls("dfs_umount"), 2);
        assert_eq!(closed_count(&f), 1);

        // The mount in use has a call running: only the mount without a
        // user is unmounted.
        let f = fixture();
        let (go, t) = park_view_drop(&f);
        let b = f.mount();
        let file = Arc::new(b.create("/f").unwrap());
        let pause = f.mem.pause_next("dfs_get_size");
        let size = {
            let file = file.clone();
            std::thread::spawn(move || file.size())
        };
        assert!(pause.wait_entered(LIMIT));
        let r = f.cont.close(ZERO);
        assert_eq!(busy(&r), (1, 0, 0));
        assert_eq!(f.calls("dfs_umount"), 1);
        pause.release();
        size.join().unwrap().unwrap();
        b.write("/g", b"2").unwrap();
        assert_eq!(b.read("/g").unwrap(), b"2");
        go.send(()).unwrap();
        t.join().unwrap();
        assert_eq!(f.calls("dfs_umount"), 1);
    }

    #[test]
    fn mount_is_unmounting_before_its_gate_reads_closed() {
        let f = fixture();
        let b = f.mount();
        let m = core(&b);
        let seen = Rc::new(Cell2::new(None));
        {
            let seen = seen.clone();
            let cont = f.cont.clone();
            testing::set("MountGateClosed", None, move |_| {
                let cont = cont.clone();
                let m = m.clone();
                let r = std::thread::spawn(move || (state::tag(m.state()), cont.close(ZERO)))
                    .join()
                    .unwrap();
                *seen.borrow_mut() = Some(r);
            });
        }
        b.close(T1).unwrap();
        let (tag, r) = seen.borrow_mut().take().unwrap();
        assert_eq!(tag, state::UNMOUNTING);
        assert_eq!(busy(&r), (0, 0, 1));
    }

    #[test]
    fn unmount_running_in_another_close_is_counted() {
        let f = fixture();
        let parked = f.park_close(f.mount());
        let r = f.cont.close(ZERO);
        assert_eq!(busy(&r), (0, 0, 1));
        assert_eq!(closed_count(&f), 0);
        parked.finish().unwrap();
        f.cont.close(T1).unwrap();
        assert_eq!(closed_count(&f), 1);
    }

    #[test]
    fn close_overtaken_by_another_close_is_not_done() {
        let f = fixture();
        let parked = Rc::new(Cell2::new(None));
        {
            let parked = parked.clone();
            let b = RefCell::new(Some(f.mount()));
            let mem = f.mem.clone();
            testing::set("AfterVerdict", None, move |_| {
                let b = b.borrow_mut().take().unwrap();
                let pause = mem.pause_next("dfs_umount");
                let t = std::thread::spawn(move || b.close(T30));
                assert!(pause.wait_entered(LIMIT));
                *parked.borrow_mut() = Some((pause, t));
            });
        }
        let r = f.cont.close(ZERO);
        assert_eq!(busy(&r), (0, 0, 1));
        assert_eq!(closed_count(&f), 0);
        let (pause, t) = parked.borrow_mut().take().unwrap();
        pause.release();
        t.join().unwrap().unwrap();
    }

    #[test]
    fn mount_finished_elsewhere_after_a_busy_is_done() {
        let f = fixture();
        let b = f.mount();
        let file = b.create("/f").unwrap();
        let pause = f.mem.pause_next("dfs_get_size");
        let size = std::thread::spawn(move || file.size());
        assert!(pause.wait_entered(LIMIT));
        {
            let size = RefCell::new(Some(size));
            let b = RefCell::new(Some(b));
            testing::set("AfterMountClose", None, move |_| {
                pause.release();
                size.borrow_mut().take().unwrap().join().unwrap().unwrap();
                let b = b.borrow_mut().take().unwrap();
                std::thread::spawn(move || b.close(T1))
                    .join()
                    .unwrap()
                    .unwrap();
            });
        }
        let seen = record_checks();
        f.cont.close(ZERO).unwrap();
        assert_eq!(closed_count(&f), 1);
        assert_eq!(seen.borrow().first(), Some(&"ready"));
    }

    #[test]
    fn refusal_of_the_mount_check_is_returned() {
        if crate::fork::testing::rerun_alone(
            "conn::close_tests::refusal_of_the_mount_check_is_returned",
        ) {
            return;
        }
        // The mount is closed by another thread to its end meanwhile.
        let f = fixture_plain();
        let b = RefCell::new(Some(f.mount()));
        testing::set("AfterMountClose", None, move |_| {
            let b = b.borrow_mut().take().unwrap();
            std::thread::spawn(move || b.close(T1))
                .join()
                .unwrap()
                .unwrap();
        });
        let r = crate::fork::testing::with_pid_fault_at("mount_close", || f.cont.close(T1));
        assert_eq!(forked(&r).1, 0);
        assert_eq!(closed_count(&f), 0);
        assert!(!f.cont.is_closed());

        // The mount is being unmounted by another thread meanwhile.
        let f = fixture();
        let parked = Rc::new(Cell2::new(None));
        {
            let parked = parked.clone();
            let b = RefCell::new(Some(f.mount()));
            let mem = f.mem.clone();
            testing::set("AfterMountClose", None, move |_| {
                let b = b.borrow_mut().take().unwrap();
                let pause = mem.pause_next("dfs_umount");
                let t = std::thread::spawn(move || b.close(T30));
                assert!(pause.wait_entered(LIMIT));
                *parked.borrow_mut() = Some((pause, t));
            });
        }
        let r = crate::fork::testing::with_pid_fault_at("mount_close", || f.cont.close(T1));
        assert_eq!(forked(&r).1, 0);
        assert_eq!(closed_count(&f), 0);
        assert!(!f.cont.is_closed());
        let (pause, t) = parked.borrow_mut().take().unwrap();
        pause.release();
        t.join().unwrap().unwrap();
    }

    #[test]
    fn failed_unmount_of_a_dropped_mount_is_returned_at_once() {
        let f = fixture();
        f.mem.fail_next("dfs_umount", libc::EIO);
        drop(f.mount());
        for _ in 0..2 {
            let r = f.cont.close(T30);
            assert_eq!(umount_errno(&r), libc::EIO);
        }
        assert_eq!(f.waits(), 0);
        assert_eq!(closed_count(&f), 0);
        let Fixture { mem, cont } = f;
        drop(cont);
        assert_eq!(mem.calls("daos_cont_close"), 0);
        assert_eq!(mem.open_container_handles(), 1);
        let pool =
            crate::Pool::connect_mock(mem.clone(), &crate::pool::PoolOptions::new("mock")).unwrap();
        assert!(matches!(
            pool.destroy_container("mock", true),
            Err(Error::Busy { .. })
        ));
        assert_eq!(mem.calls("daos_cont_destroy2"), 0);
        assert_eq!(busy(&pool.close(ZERO)), (0, 0, 1));
        assert_eq!(mem.calls("daos_pool_disconnect"), 0);
    }

    #[test]
    fn open_transaction_does_not_hide_a_failed_unmount() {
        let f = fixture();
        let tx = f.cont.tx(TxMode::ReadWrite).unwrap();
        f.mem.fail_next("dfs_umount", libc::EIO);
        drop(f.mount());
        let r = f.cont.close(T30);
        assert_eq!(umount_errno(&r), libc::EIO);
        assert_eq!(f.waits(), 0);
        tx.close().unwrap();
    }

    #[test]
    fn drop_without_a_pid_is_returned_by_the_close() {
        if crate::fork::testing::rerun_alone(
            "conn::close_tests::drop_without_a_pid_is_returned_by_the_close",
        ) {
            return;
        }
        let f = fixture_plain();
        let own = f.conn().stamp.pid();
        let dfs = f.mount();
        crate::fork::testing::with_raw_pid(-1, || drop(dfs));
        assert_eq!(f.calls("dfs_umount"), 0);
        let r = f.cont.close(T30);
        assert_eq!(forked(&r), (own, 0));
        assert_eq!(f.waits(), 0);
        let mounts = f.calls("dfs_mount");
        assert_eq!(forked(&f.cont.mount_dfs()), (own, 0));
        assert_eq!(f.calls("dfs_mount"), mounts);
        let Fixture { mem, cont } = f;
        drop(cont);
        assert_eq!(mem.calls("daos_cont_close"), 0);
        let pool =
            crate::Pool::connect_mock(mem.clone(), &crate::pool::PoolOptions::new("mock")).unwrap();
        assert!(matches!(
            pool.destroy_container("mock", true),
            Err(Error::Busy { .. })
        ));
        assert_eq!(busy(&pool.close(ZERO)), (0, 0, 1));
    }

    #[test]
    fn failed_unmount_survives_a_drop_without_a_pid() {
        if crate::fork::testing::rerun_alone(
            "conn::close_tests::failed_unmount_survives_a_drop_without_a_pid",
        ) {
            return;
        }
        let f = fixture_plain();
        let dfs = f.mount();
        f.mem.fail_next("dfs_umount", libc::EIO);
        assert_eq!(umount_errno(&dfs.close(T1)), libc::EIO);
        crate::fork::testing::with_raw_pid(-1, || drop(dfs));
        assert_eq!(umount_errno(&f.cont.close(T30)), libc::EIO);
    }

    #[test]
    fn standing_errors_are_ordered() {
        use state::{pack, FAILED, ORPHANED, TX_FAILED, TX_ORPHANED, UNMOUNTING};
        let fault = pack(TX_FAILED, 1011);
        let standing = |states: &[u64], n: usize, fault: u64| match verdict("p/c", states, n, fault)
        {
            Some(Verdict::Standing(e)) => e,
            other => panic!("not standing: {other:?}"),
        };
        let errno = |e: Error| umount_errno::<()>(&Err(e));
        let pid = |e: Error| forked::<()>(&Err(e));
        let tx = |e: Error| match e {
            Error::Daos {
                op: "daos_tx_close",
                code,
                ..
            } => code.value(),
            other => panic!("not a tx fault: {other:?}"),
        };
        let eio = pack(FAILED, libc::EIO as u32);
        let enospc = pack(FAILED, libc::ENOSPC as u32);
        assert_eq!(errno(standing(&[pack(ORPHANED, 7), eio], 0, 0)), libc::EIO);
        assert_eq!(errno(standing(&[enospc, eio], 0, 0)), libc::ENOSPC);
        assert_eq!(
            pid(standing(&[pack(ORPHANED, 7), pack(ORPHANED, 9)], 0, 0)),
            (7, 0)
        );
        assert_eq!(pid(standing(&[pack(ORPHANED, 7)], 0, fault)), (7, 0));
        assert_eq!(tx(standing(&[], 1, fault)), 1011);
        assert_eq!(tx(standing(&[], 0, fault)), 1011);
        assert_eq!(pid(standing(&[], 0, pack(TX_ORPHANED, 5))), (5, 0));
        assert_eq!(errno(standing(&[eio], 0, fault)), libc::EIO);
        let reason = |states: &[u64], n: usize| match verdict("p/c", states, n, 0) {
            Some(Verdict::Busy(e)) => busy::<()>(&Err(e)),
            other => panic!("not busy: {other:?}"),
        };
        let unmounting = pack(UNMOUNTING, 0);
        assert_eq!(reason(&[unmounting], 1), (0, 1, 0));
        assert_eq!(reason(&[unmounting], 0), (0, 0, 1));
        assert!(verdict("p/c", &[pack(state::MOUNTED, 0)], 0, 0).is_none());
    }

    #[test]
    fn older_orphan_and_newer_failure() {
        if crate::fork::testing::rerun_alone("conn::close_tests::older_orphan_and_newer_failure") {
            return;
        }
        // A view drop of A stopped before its exchange.
        fn park_view_drop(
            f: &Fixture,
            hook: &'static str,
            no_pid: bool,
        ) -> (std::sync::mpsc::SyncSender<()>, std::thread::JoinHandle<()>) {
            let a = f.mount();
            let (at_tx, at_rx) = signal();
            let (go_tx, go_rx) = signal();
            let t = std::thread::spawn(move || {
                testing::set(hook, None, move |_| {
                    at_tx.send(()).unwrap();
                    wait(&go_rx);
                });
                if no_pid {
                    crate::fork::testing::with_raw_pid(-1, || drop(a));
                } else {
                    drop(a);
                }
            });
            wait(&at_rx);
            (go_tx, t)
        }

        let f = fixture_plain();
        let (go, t) = park_view_drop(&f, "ViewDropBeforeOrphan", true);
        let b = f.mount();
        go.send(()).unwrap();
        t.join().unwrap();
        assert_eq!(state::tag(listed(f.conn())[0].state()), state::ORPHANED);
        f.mem.fail_next("dfs_umount", libc::EIO);
        assert_eq!(umount_errno(&b.close(T1)), libc::EIO);
        assert_eq!(umount_errno(&f.cont.close(T1)), libc::EIO);
        let mounts = f.calls("dfs_mount");
        assert_eq!(umount_errno(&f.cont.mount_dfs()), libc::EIO);
        assert_eq!(f.calls("dfs_mount"), mounts);

        // Two failures: the older mount fails last.
        let f = fixture();
        let (go, t) = park_view_drop(&f, "ViewDropBeforeUnmount", false);
        let b = f.mount();
        f.mem.fail_next("dfs_umount", libc::EIO);
        assert_eq!(umount_errno(&b.close(T1)), libc::EIO);
        f.mem.fail_next("dfs_umount", libc::ENOSPC);
        go.send(()).unwrap();
        t.join().unwrap();
        assert_eq!(umount_errno(&f.cont.close(T1)), libc::ENOSPC);
    }

    #[test]
    fn error_recorded_while_the_close_waits_for_the_gate() {
        let f = fixture();
        let dfs = f.mount();
        let query = f.park_query();
        let (blocked_tx, blocked_rx) = signal();
        let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
        let key = f.conn().gate.key();
        let cont = f.cont.clone();
        let closer = std::thread::spawn(move || {
            testing::set("GateRoundBlocked", Some(key), move |_| {
                blocked_tx.send(()).unwrap();
            });
            done_tx.send(cont.close(Duration::from_secs(60))).unwrap();
        });
        wait(&blocked_rx);
        f.mem.fail_next("dfs_umount", libc::EIO);
        drop(dfs);
        let r = done_rx.recv_timeout(LIMIT).expect("the close kept waiting");
        assert_eq!(umount_errno(&r), libc::EIO);
        closer.join().unwrap();
        query.finish().unwrap();
    }

    #[test]
    fn error_recorded_after_the_last_verdict_wins_at_the_deadline() {
        let f = fixture();
        let parked = RefCell::new(Some(f.park_failing_drop(f.mount(), libc::EIO)));
        testing::set("AfterVerdict", None, move |_| {
            parked.borrow_mut().take().unwrap().finish();
        });
        assert_eq!(umount_errno(&f.cont.close(ZERO)), libc::EIO);
    }

    #[test]
    fn obstacle_gone_at_the_deadline_closes() {
        let at_deadline = |f: &Fixture, action: Box<dyn FnOnce()>| {
            let action = RefCell::new(Some(action));
            testing::set(
                "BeforeDeadlineVerdict",
                Some(f.conn().gate.key()),
                move |_| (action.borrow_mut().take().unwrap())(),
            );
            f.cont.close(ZERO).unwrap();
            assert_eq!(closed_count(f), 1);
            assert_eq!(f.waits(), 0);
        };

        // A mount being dropped.
        let f = fixture();
        let parked = f.park_drop(f.mount());
        at_deadline(&f, Box::new(move || parked.finish()));

        // An open transaction.
        let f = fixture();
        let (open_tx, open_rx) = signal();
        let (close_tx, close_rx) = signal();
        let (closed_tx, closed_rx) = signal();
        let cont = f.cont.clone();
        let worker = std::thread::spawn(move || {
            let tx = cont.tx(TxMode::ReadWrite).unwrap();
            open_tx.send(()).unwrap();
            wait(&close_rx);
            tx.close().unwrap();
            closed_tx.send(()).unwrap();
        });
        wait(&open_rx);
        at_deadline(
            &f,
            Box::new(move || {
                close_tx.send(()).unwrap();
                wait(&closed_rx);
            }),
        );
        worker.join().unwrap();

        // A call of the container: the only round was contended.
        let f = fixture();
        let query = f.park_query();
        at_deadline(&f, Box::new(move || query.finish().unwrap()));
    }

    #[test]
    fn busy_reason_is_the_same_without_the_gate() {
        let f = fixture();
        let tx = f.cont.tx(TxMode::ReadWrite).unwrap();
        let query = f.park_query();
        assert_eq!(busy(&f.cont.close(ZERO)), (0, 1, 0));
        query.finish().unwrap();
        tx.close().unwrap();

        let f = fixture();
        let parked = f.park_drop(f.mount());
        let query = f.park_query();
        assert_eq!(busy(&f.cont.close(ZERO)), (0, 0, 1));
        query.finish().unwrap();
        parked.finish();

        let f = fixture();
        let query = f.park_query();
        assert_eq!(busy(&f.cont.close(ZERO)), (1, 0, 0));
        query.finish().unwrap();
    }

    #[test]
    fn locked_list_falls_back_without_losing_a_known_error() {
        type Ack = std::sync::mpsc::SyncSender<()>;
        enum Cmd {
            Lock(Ack),
            Unlock(Ack),
        }
        fn send(cmd: &std::sync::mpsc::Sender<Cmd>, make: fn(Ack) -> Cmd) {
            let (tx, rx) = signal();
            cmd.send(make(tx)).unwrap();
            wait(&rx);
        }
        let f = fixture();
        let conn = f.conn().clone();
        std::thread::scope(|s| {
            let (cmd_tx, cmd_rx) = std::sync::mpsc::channel::<Cmd>();
            let list = &conn.mounts;
            s.spawn(move || {
                let mut guard = None;
                // Ends when every sender is gone.
                while let Ok(c) = cmd_rx.recv() {
                    match c {
                        Cmd::Lock(ack) => {
                            guard = Some(list.lock().unwrap());
                            ack.send(()).unwrap();
                        }
                        Cmd::Unlock(ack) => {
                            guard = None;
                            ack.send(()).unwrap();
                        }
                    }
                }
                drop(guard);
            });

            // Locked from the start, a call of the container running.
            let query = f.park_query();
            send(&cmd_tx, Cmd::Lock);
            let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
            let cont = f.cont.clone();
            let t = std::thread::spawn(move || done_tx.send(cont.close(ZERO)).unwrap());
            let r = done_rx
                .recv_timeout(LIMIT)
                .expect("the close waited for the list");
            assert_eq!(busy(&r), (1, 0, 0));
            t.join().unwrap();
            send(&cmd_tx, Cmd::Unlock);
            query.finish().unwrap();

            // Locked after this call's own unmount failed.
            let b = f.mount();
            f.mem.fail_next("dfs_umount", libc::EIO);
            {
                let cmd = cmd_tx.clone();
                testing::set("AfterMountClose", None, move |_| send(&cmd, Cmd::Lock));
            }
            assert_eq!(umount_errno(&f.cont.close(ZERO)), libc::EIO);
            drop(b);

            // Directly at the deadline, with the list still locked.
            let passed = Deadline::passed();
            let known = RefCell::new(Some(umount_error("mock/mock", libc::EIO)));
            let waiting = Last::Waiting(Error::busy(0, 3));
            match conn.at_deadline(passed, waiting, false, &known) {
                Final::Error(e) => assert_eq!(umount_errno::<()>(&Err(e)), libc::EIO),
                Final::Retry => panic!("retry"),
            }
            let none = RefCell::new(None);
            let contended = Last::Contended(Error::busy(2, 0));
            match conn.at_deadline(passed, contended, false, &none) {
                Final::Error(e) => assert_eq!(busy::<()>(&Err(e)), (2, 0, 0)),
                Final::Retry => panic!("retry"),
            }
            let waiting = Last::Waiting(Error::busy(0, 3));
            match conn.at_deadline(passed, waiting, false, &none) {
                Final::Error(e) => assert_eq!(busy::<()>(&Err(e)), (0, 0, 0)),
                Final::Retry => panic!("retry"),
            }
            send(&cmd_tx, Cmd::Unlock);
            drop(cmd_tx);
        });
    }

    #[test]
    fn dropped_user_unmounts_at_once_while_a_close_waits() {
        let f = fixture();
        let parked_a = f.park_drop(f.mount());
        let b = f.mount();
        let (handed_tx, handed_rx) = std::sync::mpsc::sync_channel(1);
        let mem = f.mem.clone();
        let cont = f.cont.clone();
        let closer = std::thread::spawn(move || {
            let b = RefCell::new(Some(b));
            testing::set("AfterVerdict", None, move |_| {
                let pause = mem.pause_next("dfs_umount");
                let b = b.borrow_mut().take().unwrap();
                let dropper = std::thread::spawn(move || drop(b));
                assert!(pause.wait_entered(LIMIT));
                assert_eq!(pause.thread(), Some(dropper.thread().id()));
                handed_tx.send((pause, dropper)).unwrap();
            });
            cont.close(Duration::from_secs(60))
        });
        let (pause_b, dropper) = handed_rx.recv_timeout(LIMIT).unwrap();
        pause_b.release();
        dropper.join().unwrap();
        parked_a.finish();
        closer.join().unwrap().unwrap();
        assert_eq!(f.calls("dfs_umount"), 2);
        assert_eq!(closed_count(&f), 1);
    }

    #[test]
    fn fault_between_the_two_reads_is_seen() {
        if crate::fork::testing::rerun_alone(
            "conn::close_tests::fault_between_the_two_reads_is_seen",
        ) {
            return;
        }
        let f = fixture_plain();
        let cont: &'static crate::Container = Box::leak(Box::new(f.cont.clone()));
        let oid = cont
            .oid_allocator()
            .next(
                crate::obj::ObjectType::KvHashed,
                crate::obj::ObjectClass::UNKNOWN,
                crate::obj::ClassHints::default(),
            )
            .unwrap();
        let kv = cont.kv(oid, crate::obj::OpenMode::ReadWrite).unwrap();
        let tx = RefCell::new(Some(cont.tx(TxMode::ReadWrite).unwrap()));
        testing::set("AfterTxRead", None, move |_| {
            let tx = tx.borrow_mut().take().unwrap();
            crate::fork::testing::with_raw_pid(-1, || drop(tx));
        });
        let first = Rc::new(Cell2::new(None));
        {
            let first = first.clone();
            testing::record("AfterVerdict", None, move |v| {
                let v = v.downcast_ref::<Option<Verdict>>().unwrap();
                first
                    .borrow_mut()
                    .get_or_insert(matches!(v, Some(Verdict::Standing(_))));
            });
        }
        let r = cont.close(T1);
        assert_eq!(forked(&r).1, 0);
        assert_eq!(*first.borrow(), Some(true));
        cont.query().unwrap();
        kv.put(None, "k", b"v").unwrap();
        assert_eq!(f.calls("daos_cont_close"), 0);
    }

    #[test]
    fn destroy_is_refused_while_closing_and_when_kept() {
        if crate::fork::testing::rerun_alone(
            "conn::close_tests::destroy_is_refused_while_closing_and_when_kept",
        ) {
            return;
        }
        crate::fork::testing::force_plain();
        use crate::pool::PoolOptions;
        use crate::Pool;
        let setup = || {
            testing::clear();
            let mem = Arc::new(crate::mock::MemDfs::new());
            let pool = Pool::connect_mock(mem.clone(), &PoolOptions::new("p")).unwrap();
            let cont = pool.open_container("c").unwrap();
            (mem, pool, cont)
        };
        let refused = |pool: &Pool, mem: &crate::mock::MemDfs| {
            assert!(matches!(
                pool.destroy_container("c", true),
                Err(Error::Busy { .. })
            ));
            assert_eq!(mem.calls("daos_cont_destroy2"), 0);
        };

        // The last view is dropped and its close is running.
        let (mem, pool, cont) = setup();
        let pause = mem.pause_next("daos_cont_close");
        let t = std::thread::spawn(move || drop(cont));
        assert!(pause.wait_entered(LIMIT));
        refused(&pool, &mem);
        pause.release();
        t.join().unwrap();

        // The close failed.
        let (mem, pool, cont) = setup();
        mem.fail_next("daos_cont_close", -1012);
        drop(cont);
        assert_eq!(mem.calls("daos_cont_close"), 1);
        refused(&pool, &mem);

        // The last view dropped while the process could not be confirmed.
        let (mem, pool, cont) = setup();
        let life = Arc::clone(&cont.conn.life);
        crate::fork::testing::with_raw_pid(-1, || drop(cont));
        assert_eq!(life.load(Ordering::SeqCst), life::KEPT);
        assert_eq!(mem.calls("daos_cont_close"), 0);
        refused(&pool, &mem);

        // Control: a close that succeeded frees the destroy, and its entry
        // goes when the next connection is stored.
        let (mem, pool, cont) = setup();
        cont.close(T1).unwrap();
        pool.destroy_container("c", true).unwrap();
        assert_eq!(mem.calls("daos_cont_destroy2"), 1);
        let _next = pool.open_container("e").unwrap();
        assert_eq!(mem.registry().lock().open_conts.len(), 1);
    }

    #[test]
    fn fork_child_drop_of_the_last_user_takes_no_lock() {
        use crate::fork::testing::wait_child;
        let f = fixture();
        let dfs = f.mount();
        let m = core(&dfs);
        let conn = f.conn().clone();
        assert_eq!(Arc::strong_count(&dfs.mount), 1);
        std::thread::scope(|s| {
            let (held_tx, held_rx) = std::sync::mpsc::channel::<()>();
            let mut release = Vec::new();
            // Each thread holds one lock until told to let go.
            macro_rules! hold {
                ($take:expr) => {{
                    let (go_tx, go_rx) = signal();
                    let held = held_tx.clone();
                    s.spawn(move || {
                        let guard = $take;
                        held.send(()).unwrap();
                        wait(&go_rx);
                        drop(guard);
                    });
                    release.push(go_tx);
                }};
            }
            let (cg, mg, list) = (&conn.gate, m.gate(), &conn.mounts);
            hold!(cg.hold());
            hold!(mg.hold());
            hold!(list.lock().unwrap());
            for _ in 0..3 {
                held_rx.recv_timeout(LIMIT).unwrap();
            }
            let calls = f.mem.calls_total();
            let cont = f.cont.clone();
            // SAFETY: the child uses atomics and system calls only, and
            // leaves with _exit.
            let pid = unsafe { libc::fork() };
            assert!(pid >= 0, "fork failed");
            if pid == 0 {
                // SAFETY: alarm has no preconditions.
                unsafe { libc::alarm(10) };
                let code = if !matches!(dfs.close(ZERO), Err(Error::Forked { .. })) {
                    1
                } else if !matches!(cont.close(ZERO), Err(Error::Forked { .. })) {
                    2
                } else {
                    // Read here: the child has one thread, while other
                    // tests of the parent drop mounts at any time.
                    let drops = crate::dfs::VIEW_DROPS.load(Ordering::SeqCst);
                    drop(dfs);
                    if crate::dfs::VIEW_DROPS.load(Ordering::SeqCst) != drops + 1 {
                        3
                    } else if f.mem.calls_total() != calls {
                        4
                    } else {
                        0
                    }
                };
                // SAFETY: leave without running anything inherited.
                unsafe { libc::_exit(code) };
            }
            assert_eq!(wait_child(pid, Duration::from_secs(30)), 0);
            for go in release {
                go.send(()).unwrap();
            }
            drop(dfs);
        });
    }

    #[test]
    fn fork_child_drop_of_the_last_connection_takes_no_lock() {
        use crate::fork::testing::wait_child;
        let f = fixture();
        let Fixture { mem, cont } = f;
        assert_eq!(Arc::strong_count(&cont.conn), 1);
        let other = mem.clone();
        let registry = other.hold_registry_lock();
        let pool = cont.conn.pool.lock().unwrap();
        let calls = mem.calls_total();
        // The drop counter of the child before its drop.
        let drops = Rc::new(std::cell::Cell::new(0));
        {
            let drops = drops.clone();
            let mem = mem.clone();
            // The child leaves once `Drop::drop` of the connection has
            // returned, when its first field is dropped: before the other
            // fields are dropped and its memory is freed.
            testing::set("ContDropReturned", None, move |_| {
                // Fields are also dropped while a panic unwinds out of the
                // drop body: that must not read as a clean return.
                let code = if std::thread::panicking() {
                    4
                } else if CONT_DROPS.load(Ordering::SeqCst) != drops.get() + 1 {
                    1
                } else if mem.calls_total() != calls {
                    2
                } else {
                    0
                };
                // SAFETY: leave without running anything inherited.
                unsafe { libc::_exit(code) };
            });
        }
        // SAFETY: the child uses atomics, a hook of this thread set before
        // the fork, and system calls only; it frees no memory and leaves
        // with _exit when the first field of the connection is dropped.
        let pid = unsafe { libc::fork() };
        if pid == 0 {
            // SAFETY: alarm has no preconditions.
            unsafe { libc::alarm(10) };
            std::mem::forget(pool);
            std::mem::forget(registry);
            // Read here: the child has one thread, while other tests of the
            // parent drop connections at any time.
            drops.set(CONT_DROPS.load(Ordering::SeqCst));
            drop(cont);
            // Reached only when the drop did not leave through the hook.
            // SAFETY: leave without running anything inherited.
            unsafe { libc::_exit(3) };
        }
        // Before any assertion: the hook would end this process on a panic.
        testing::clear();
        drop(pool);
        drop(registry);
        assert!(pid > 0, "fork failed");
        assert_eq!(wait_child(pid, Duration::from_secs(30)), 0);
    }

    #[test]
    fn failure_published_under_a_held_mount_gate_is_returned_at_once() {
        let f = fixture();
        let b = f.mount();
        let m = core(&b);
        let parked = Rc::new(Cell2::new(None));
        {
            let parked = parked.clone();
            let b = RefCell::new(Some(b));
            let mem = f.mem.clone();
            testing::set("AfterVerdict", None, move |_| {
                let b = b.borrow_mut().take().unwrap();
                mem.fail_next("dfs_umount", libc::EIO);
                let (at_tx, at_rx) = signal();
                let (go_tx, go_rx) = signal();
                let t = std::thread::spawn(move || {
                    testing::set("AfterFailedStore", None, move |_| {
                        at_tx.send(()).unwrap();
                        wait(&go_rx);
                    });
                    b.close(T30)
                });
                wait(&at_rx);
                *parked.borrow_mut() = Some((go_tx, t));
            });
        }
        let mount_waits = m.gate().waits.load(Ordering::SeqCst);
        let r = f.cont.close(T30);
        assert_eq!(umount_errno(&r), libc::EIO);
        assert_eq!(f.waits(), 0);
        assert_eq!(m.gate().waits.load(Ordering::SeqCst), mount_waits);
        assert_eq!(closed_count(&f), 0);
        let (go, t) = parked.borrow_mut().take().unwrap();
        go.send(()).unwrap();
        assert_eq!(umount_errno(&t.join().unwrap()), libc::EIO);
    }

    #[test]
    fn reason_before_the_last_acquire_is_not_skipped() {
        let before_last = |f: &Fixture, action: Box<dyn FnOnce()>| {
            let action = RefCell::new(Some(action));
            testing::set("BeforeLastAcquire", Some(f.conn().gate.key()), move |_| {
                (action.borrow_mut().take().unwrap())()
            });
            f.cont.close(ZERO)
        };

        // A failed unmount.
        let f = fixture();
        let query = f.park_query();
        let dfs = RefCell::new(Some(f.mount()));
        let mem = f.mem.clone();
        let r = before_last(
            &f,
            Box::new(move || {
                mem.fail_next("dfs_umount", libc::EIO);
                drop(dfs.borrow_mut().take());
            }),
        );
        assert_eq!(umount_errno(&r), libc::EIO);
        query.finish().unwrap();

        // A transaction opened after the deadline verdict.
        let f = fixture();
        let query = f.park_query();
        let pause = f.mem.pause_next("daos_tx_open");
        let (opened_tx, opened_rx) = signal();
        let (end_tx, end_rx) = signal();
        let cont = f.cont.clone();
        let worker = std::thread::spawn(move || {
            let tx = cont.tx(TxMode::ReadWrite).unwrap();
            opened_tx.send(()).unwrap();
            wait(&end_rx);
            drop(tx);
        });
        assert!(pause.wait_entered(LIMIT));
        let r = before_last(
            &f,
            Box::new(move || {
                pause.release();
                wait(&opened_rx);
            }),
        );
        assert_eq!(busy(&r), (0, 1, 0));
        end_tx.send(()).unwrap();
        worker.join().unwrap();
        query.finish().unwrap();

        // A mount whose last user was dropped after the deadline verdict.
        let f = fixture();
        let query = f.park_query();
        let dfs = RefCell::new(Some(f.mount()));
        let parked = Rc::new(Cell2::new(None));
        {
            let parked = parked.clone();
            let mem = f.mem.clone();
            let r = before_last(
                &f,
                Box::new(move || {
                    let pause = mem.pause_next("dfs_umount");
                    let d = dfs.borrow_mut().take().unwrap();
                    let t = std::thread::spawn(move || drop(d));
                    assert!(pause.wait_entered(LIMIT));
                    *parked.borrow_mut() = Some((pause, t));
                }),
            );
            assert_eq!(busy(&r), (0, 0, 1));
        }
        let (pause, t) = parked.borrow_mut().take().unwrap();
        pause.release();
        t.join().unwrap();
        query.finish().unwrap();
    }

    #[test]
    fn mount_in_use_refuses_new_calls_while_the_close_waits() {
        if crate::fork::testing::rerun_alone(
            "conn::close_tests::mount_in_use_refuses_new_calls_while_the_close_waits",
        ) {
            return;
        }
        crate::fork::testing::force_plain();
        struct Setup {
            f: Fixture,
            b: crate::Dfs,
            m: Arc<Mount>,
            file: Arc<crate::File>,
        }
        impl Setup {
            fn new() -> Setup {
                let f = fixture();
                let b = f.mount();
                let m = core(&b);
                let file = Arc::new(b.create("/f").unwrap());
                Setup { f, b, m, file }
            }
            fn closers(&self) -> usize {
                self.m.gate().closers()
            }
            /// A size call of the file, stopped inside the mock.
            fn park_size(
                &self,
            ) -> (
                crate::mock::PauseHandle,
                std::thread::JoinHandle<Result<u64>>,
            ) {
                let pause = self.f.mem.pause_next("dfs_get_size");
                let file = self.file.clone();
                let t = std::thread::spawn(move || file.size());
                assert!(pause.wait_entered(LIMIT));
                (pause, t)
            }
            /// A size call from another thread.
            fn size(&self) -> Result<u64> {
                let file = self.file.clone();
                std::thread::spawn(move || file.size()).join().unwrap()
            }
        }

        // The close waits: new calls of the mount are refused.
        let s = Setup::new();
        let (pause, size) = s.park_size();
        let (seen_tx, seen_rx) = std::sync::mpsc::sync_channel(1);
        let cont = s.f.cont.clone();
        let key = s.f.conn().gate.key();
        let (m, file, mem) = (s.m.clone(), s.file.clone(), s.f.mem.clone());
        let closer = std::thread::spawn(move || {
            testing::set("BeforeSleep", Some(key), move |_| {
                let calls = mem.calls("dfs_get_size");
                let file = file.clone();
                let r = std::thread::spawn(move || file.size()).join().unwrap();
                let seen = (
                    matches!(r, Err(Error::Closed)),
                    mem.calls("dfs_get_size") == calls,
                    m.gate().closers(),
                );
                seen_tx.send(seen).unwrap();
            });
            cont.close(Duration::from_secs(60))
        });
        assert_eq!(seen_rx.recv_timeout(LIMIT).unwrap(), (true, true, 1));
        pause.release();
        size.join().unwrap().unwrap();
        closer.join().unwrap().unwrap();

        // A close that ends with Busy lets the mount go.
        let s = Setup::new();
        let (pause, size) = s.park_size();
        assert_eq!(busy(&s.f.cont.close(ZERO)), (1, 0, 0));
        assert_eq!(s.closers(), 0);
        pause.release();
        size.join().unwrap().unwrap();
        s.size().unwrap();

        // A refused process check of the mount makes no hold.
        let s = Setup::new();
        let (pause, size) = s.park_size();
        let raises = s.m.gate().raises.load(Ordering::SeqCst);
        let r = crate::fork::testing::with_pid_fault_at("mount_close", || s.f.cont.close(ZERO));
        assert_eq!(forked(&r).1, 0);
        assert_eq!(s.m.gate().raises.load(Ordering::SeqCst), raises);
        pause.release();
        size.join().unwrap().unwrap();
        s.size().unwrap();

        // A check that panics after the hold was made.
        let s = Setup::new();
        let (pause, size) = s.park_size();
        testing::set("CheckReturned", None, |_| panic!("check"));
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| s.f.cont.close(ZERO)));
        assert!(r.is_err());
        assert_eq!(s.closers(), 0);
        pause.release();
        size.join().unwrap().unwrap();

        // Another close of the mount keeps its own count.
        let s = Setup::new();
        let (pause, size) = s.park_size();
        let (at_tx, at_rx) = signal();
        let (go_tx, go_rx) = signal();
        let mount_key = s.m.gate().key();
        let b = s.b.clone();
        let other = std::thread::spawn(move || {
            testing::set("BeforeSleep", Some(mount_key), move |_| {
                at_tx.send(()).unwrap();
                wait(&go_rx);
            });
            b.close(Duration::MAX)
        });
        wait(&at_rx);
        let during = Rc::new(Cell2::new(None));
        {
            let during = during.clone();
            let m = s.m.clone();
            testing::set("AfterMountClose", None, move |_| {
                *during.borrow_mut() = Some(m.gate().closers());
            });
        }
        assert_eq!(busy(&s.f.cont.close(ZERO)), (1, 0, 0));
        assert_eq!(*during.borrow(), Some(2));
        assert_eq!(s.closers(), 1);
        assert!(matches!(s.size(), Err(Error::Closed)));
        pause.release();
        size.join().unwrap().unwrap();
        go_tx.send(()).unwrap();
        other.join().unwrap().unwrap();
        assert_eq!(s.closers(), 0);
    }

    #[test]
    fn mount_states_are_read_around_the_transaction_reads() {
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
            tx.close().unwrap();
            closed_tx.send(()).unwrap();
        });
        wait(&open_rx);
        testing::set("BeforeTxRead", None, move |_| {
            parked.borrow_mut().take().unwrap().finish();
            close_tx.send(()).unwrap();
            wait(&closed_rx);
        });
        let conn = f.conn();
        let o = conn.observe(Deadline::after(LIMIT)).unwrap();
        match verdict(&conn.target(), &o.states, o.transactions, o.tx_fault) {
            Some(Verdict::Standing(e)) => assert_eq!(umount_errno::<()>(&Err(e)), libc::EIO),
            other => panic!("{other:?}"),
        }
        worker.join().unwrap();
    }
}

/// Generations, records and retirement, through the crate-private calls.
#[cfg(all(test, feature = "mock"))]
mod registry_tests {
    use super::support::*;
    use super::*;
    use crate::cont::{Container, ContainerOptions};
    use crate::mock::MemDfs;
    use crate::pool::PoolOptions;
    use crate::{Dfs, Pool};

    const T1: Duration = Duration::from_secs(1);

    fn pool_of(mem: &Arc<MemDfs>) -> Pool {
        Pool::connect_mock(mem.clone(), &PoolOptions::new("mock")).unwrap()
    }

    fn gen_pool(p: &Pool) -> u64 {
        p.conn.native.generation
    }

    fn gen_cont(c: &Container) -> u64 {
        c.conn.native.generation
    }

    fn gen_mount(d: &Dfs) -> u64 {
        core(d).generation
    }

    fn retired_mount(d: &Dfs) -> bool {
        core(d).chain_retired()
    }

    fn retired_cont(c: &Container) -> bool {
        c.conn.native.chain_retired()
    }

    fn retired_pool(p: &Pool) -> bool {
        p.conn.native.chain_retired()
    }

    #[test]
    fn generations_are_distinct_and_stable() {
        let f = fixture();
        let d = f.mount();
        let pool = f.cont.pool().unwrap();
        let (p, c, m) = (gen_pool(&pool), gen_cont(&f.cont), gen_mount(&d));
        assert!(p != c && c != m && p != m, "{p} {c} {m}");
        assert_eq!(gen_pool(&pool.clone()), p);
        assert_eq!(gen_cont(&f.cont.clone()), c);
        assert_eq!(gen_mount(&d.clone()), m);
        assert_eq!(gen_pool(&pool_of(&f.mem)), p);
        let again =
            Container::open_mock(f.mem.clone(), &ContainerOptions::new("mock", "mock")).unwrap();
        assert_eq!(gen_cont(&again), c);
        assert_eq!(gen_mount(&Dfs::connect_mock(f.mem.clone()).unwrap()), m);
        assert_eq!(gen_mount(&f.mount()), m);
    }

    #[test]
    fn retired_mount_is_not_reused_and_keeps_working() {
        let f = fixture();
        let d1 = f.mount();
        core(&d1).retire();
        assert!(retired_mount(&d1));
        d1.write("/a", b"1").unwrap();
        assert_eq!(d1.read("/a").unwrap(), b"1");
        let d2 = f.mount();
        assert_ne!(gen_mount(&d2), gen_mount(&d1));
        assert!(!retired_mount(&d2));
        assert!(!retired_cont(&f.cont));
        assert!(!retired_pool(&f.cont.pool().unwrap()));
        assert_eq!(f.calls("dfs_mount"), 2);
        assert_eq!(d2.read("/a").unwrap(), b"1");
    }

    #[test]
    fn retiring_a_container_covers_its_mounts_only() {
        testing_clear();
        let mem = Arc::new(MemDfs::new());
        let pool = pool_of(&mem);
        let a = pool.open_container("a").unwrap();
        let b = pool.open_container("b").unwrap();
        let (ma, mb) = (a.mount_dfs().unwrap(), b.mount_dfs().unwrap());
        ContConn::retire(&a.conn);
        assert!(retired_cont(&a) && retired_mount(&ma));
        assert!(!retired_cont(&b) && !retired_mount(&mb) && !retired_pool(&pool));
        let a2 = pool.open_container("a").unwrap();
        assert_ne!(gen_cont(&a2), gen_cont(&a));
        assert_eq!(
            a2.conn.native.parent.as_ref().unwrap().generation,
            gen_pool(&pool)
        );
        let mounts = mem.calls("dfs_mount");
        assert!(matches!(a.mount_dfs(), Err(Error::Closed)));
        assert_eq!(mem.calls("dfs_mount"), mounts);
        // The retired container and its mount still work.
        ma.write("/x", b"2").unwrap();
        assert_eq!(mb.read("/x").unwrap(), b"2");
        a.query().unwrap();
    }

    #[test]
    fn retiring_a_pool_covers_everything_below() {
        testing_clear();
        let mem = Arc::new(MemDfs::new());
        let pool = pool_of(&mem);
        let a = pool.open_container("a").unwrap();
        let b = pool.open_container("b").unwrap();
        let (ma, mb) = (a.mount_dfs().unwrap(), b.mount_dfs().unwrap());
        PoolConn::retire(&pool.conn);
        for r in [
            retired_pool(&pool),
            retired_cont(&a),
            retired_cont(&b),
            retired_mount(&ma),
            retired_mount(&mb),
        ] {
            assert!(r);
        }
        let p2 = pool_of(&mem);
        assert_ne!(gen_pool(&p2), gen_pool(&pool));
        assert!(!retired_pool(&p2));
        let opens = mem.calls("daos_cont_open2");
        assert!(matches!(pool.open_container("a"), Err(Error::Closed)));
        assert!(matches!(pool.open_container("c"), Err(Error::Closed)));
        assert_eq!(mem.calls("daos_cont_open2"), opens);
        pool.query().unwrap();
        let a2 = p2.open_container("a").unwrap();
        assert_ne!(gen_cont(&a2), gen_cont(&a));
    }

    #[test]
    fn repeated_retire_of_an_old_mount_leaves_the_new_one() {
        let f = fixture();
        let d1 = f.mount();
        core(&d1).retire();
        let d2 = f.mount();
        core(&d1).retire();
        let d3 = f.mount();
        assert!(Arc::ptr_eq(&d3.mount, &d2.mount));
        assert!(!retired_mount(&d2));
        assert_eq!(f.calls("dfs_mount"), 2);
    }

    #[test]
    fn repeated_retire_of_an_old_parent_leaves_its_successor() {
        let f = fixture();
        let opts = ContainerOptions::new("mock", "mock");
        let c1 = f.cont.clone();
        ContConn::retire(&c1.conn);
        let c2 = Container::open_mock(f.mem.clone(), &opts).unwrap();
        assert!(!Arc::ptr_eq(&c1.conn, &c2.conn));
        let m2 = c2.mount_dfs().unwrap();
        ContConn::retire(&c1.conn);
        let again = Container::open_mock(f.mem.clone(), &opts).unwrap();
        assert!(Arc::ptr_eq(&again.conn, &c2.conn));
        assert!(Arc::ptr_eq(&c2.mount_dfs().unwrap().mount, &m2.mount));
        assert!(!retired_cont(&c2));
        assert!(!retired_mount(&m2));
    }

    #[test]
    fn container_is_reused_only_on_its_own_pool() {
        testing_clear();
        let mem = Arc::new(MemDfs::new());
        mem.ensure_init().unwrap();
        let backend: Arc<dyn Raw> = mem.clone();
        let registry = backend.registry();
        let p1 = registry
            .pool(&backend, "p", None, Access::ReadWrite)
            .unwrap();
        let c = registry.container_on(&p1, "c").unwrap();
        // A second usable pool connection of the key, made by hand.
        registry.lock().pools.clear();
        let p2 = registry
            .pool(&backend, "p", None, Access::ReadWrite)
            .unwrap();
        assert!(!Arc::ptr_eq(&p1, &p2));
        assert!(registry
            .lock()
            .conts
            .values()
            .any(|w| std::ptr::eq(w.as_ptr(), Arc::as_ptr(&c))));
        std::thread::scope(|s| {
            // Another thread holds the pool lease mutex of C.
            let (held_tx, held_rx) = signal();
            let (go_tx, go_rx) = signal();
            let lease = &c.pool;
            s.spawn(move || {
                let g = lease.lock().unwrap();
                held_tx.send(()).unwrap();
                wait(&go_rx);
                drop(g);
            });
            wait(&held_rx);
            let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
            let (reg, p2c) = (registry, p2.clone());
            s.spawn(move || done_tx.send(reg.container_on(&p2c, "c")).unwrap());
            let c2 = done_rx
                .recv_timeout(LIMIT)
                .expect("the lookup waited for the lease mutex")
                .unwrap();
            go_tx.send(()).unwrap();
            assert!(!Arc::ptr_eq(&c2, &c));
            assert_ne!(c2.native.generation, c.native.generation);
            assert!(std::ptr::eq(c2.made_on.as_ptr(), Arc::as_ptr(&p2)));
        });
    }

    #[test]
    fn child_made_under_a_parent_retired_meanwhile() {
        // A mount made while its container is retired.
        let f = fixture();
        let pause = f.mem.pause_next("dfs_mount");
        let cont = f.cont.clone();
        let t = std::thread::spawn(move || cont.mount_dfs());
        assert!(pause.wait_entered(LIMIT));
        ContConn::retire(f.conn());
        pause.release();
        let d = t.join().unwrap().unwrap();
        assert!(retired_mount(&d));
        let view = Arc::downgrade(&d.mount);
        assert!(f
            .mem
            .registry()
            .lock()
            .mounts
            .values()
            .all(|w| !w.ptr_eq(&view)));
        assert_eq!(f.conn().native.mounts.load(Ordering::SeqCst), 1);
        d.write("/m", b"3").unwrap();
        drop(d);
        assert_eq!(f.conn().native.mounts.load(Ordering::SeqCst), 0);
        assert_eq!(f.conn().native.unmounted.load(Ordering::SeqCst), 1);

        // A container opened while its pool is retired.
        testing_clear();
        let mem = Arc::new(MemDfs::new());
        let pool = pool_of(&mem);
        let pause = mem.pause_next("daos_cont_open2");
        let p = pool.clone();
        let t = std::thread::spawn(move || p.open_container("x"));
        assert!(pause.wait_entered(LIMIT));
        PoolConn::retire(&pool.conn);
        pause.release();
        let x = t.join().unwrap().unwrap();
        assert!(retired_cont(&x));
        {
            let inner = mem.registry().lock();
            assert!(inner.entries.iter().any(|e| match &e.conn {
                Weakly::Cont(w) => {
                    std::ptr::eq(w.as_ptr(), Arc::as_ptr(&x.conn))
                        && Arc::ptr_eq(&e.native, &x.conn.native)
                        && e.native.cont.as_deref() == Some("x")
                        && e.native.pool == "mock"
                }
                Weakly::Pool(_) => false,
            }));
            assert!(inner.entries.iter().any(|e| match &e.conn {
                Weakly::Pool(w) => std::ptr::eq(w.as_ptr(), Arc::as_ptr(&pool.conn)),
                Weakly::Cont(_) => false,
            }));
            assert!(inner
                .open_conts
                .iter()
                .any(|(_, c, l)| c == "x" && Arc::ptr_eq(l, &x.conn.life)));
            assert!(inner
                .conts
                .values()
                .all(|w| !std::ptr::eq(w.as_ptr(), Arc::as_ptr(&x.conn))));
        }
        // The old views go; the new container keeps its handle open.
        assert!(matches!(pool.close(T1), Err(Error::Busy { .. })));
        drop(pool);
        let p2 = pool_of(&mem);
        assert!(matches!(
            p2.destroy_container("x", true),
            Err(Error::Busy { .. })
        ));
        assert_eq!(mem.calls("daos_cont_destroy2"), 0);
        x.close(T1).unwrap();
        assert!(x.conn.native.is_closed());
        p2.destroy_container("x", true).unwrap();
    }

    fn testing_clear() {
        crate::gate::testing::clear();
    }
}

/// Container close with more than one mount in use.
#[cfg(all(test, feature = "mock"))]
mod multi_mount_tests {
    use super::support::*;
    use super::*;
    use crate::gate::{testing, Lease, TryBegin};
    use crate::mock::Logged;
    use crate::Dfs;
    use std::cell::RefCell as Cell2;
    use std::rc::Rc;

    const T1: Duration = Duration::from_secs(1);

    /// `n` mounts in use on the fixture's container, oldest first.
    fn mounts_in_use(f: &Fixture, n: usize) -> Vec<Dfs> {
        let mut v = Vec::new();
        for _ in 0..n {
            if let Some(last) = v.last() {
                core(last).retire();
            }
            v.push(f.mount());
        }
        assert_eq!(f.calls("dfs_mount"), n as u64);
        v
    }

    /// The unmount calls of the log: (cookie, entered or returned).
    fn umounts(f: &Fixture) -> Vec<Logged> {
        f.mem.log_of("dfs_umount")
    }

    /// A size call of a file of `d`, parked inside the mock.
    fn park_size(f: &Fixture, d: &Dfs, name: &str) -> ParkedSize {
        let file = d.create(name).unwrap();
        let pause = f.mem.pause_next("dfs_get_size");
        let t = std::thread::spawn(move || file.size().map(|_| ()));
        assert!(pause.wait_entered(LIMIT));
        ParkedSize {
            pause,
            thread: Some(t),
        }
    }

    struct ParkedSize {
        pause: crate::mock::PauseHandle,
        thread: Option<std::thread::JoinHandle<Result<()>>>,
    }

    impl Drop for ParkedSize {
        fn drop(&mut self) {
            self.pause.release();
            if let Some(t) = self.thread.take() {
                t.join().unwrap().unwrap();
            }
        }
    }

    #[test]
    fn busy_second_mount_keeps_the_first_mounted() {
        for parked_on in [1, 0] {
            let f = fixture();
            let d = mounts_in_use(&f, 2);
            let parked = park_size(&f, &d[parked_on], "/f");
            assert_eq!(busy(&f.cont.close(ZERO)), (1, 0, 0));
            assert_eq!(f.calls("dfs_umount"), 0);
            for x in &d {
                x.write("/r", b"1").unwrap();
                assert_eq!(x.read("/r").unwrap(), b"1");
            }
            drop(parked);
            assert!(!f.cont.is_closed());
        }
    }

    #[test]
    fn every_gate_is_held_before_the_first_unmount() {
        let f = fixture();
        let d = mounts_in_use(&f, 2);
        let cores: Vec<Arc<Mount>> = d.iter().map(core).collect();
        let seen = Rc::new(Cell2::new(None));
        {
            let seen = seen.clone();
            testing::set("BeforeFirstCommit", None, move |_| {
                let cores = cores.clone();
                let r = std::thread::spawn(move || {
                    cores
                        .iter()
                        .map(|m| matches!(m.gate().try_begin(), TryBegin::Busy(_)))
                        .collect::<Vec<bool>>()
                })
                .join()
                .unwrap();
                *seen.borrow_mut() = Some(r);
            });
        }
        assert_eq!(f.calls("dfs_umount"), 0);
        f.cont.close(T1).unwrap();
        assert_eq!(*seen.borrow(), Some(vec![true, true]));
        assert_eq!(f.calls("dfs_umount"), 2);
        assert_eq!(f.calls("daos_cont_close"), 1);
    }

    #[test]
    fn last_user_gone_after_the_gates_were_taken() {
        let f = fixture();
        let mut d = mounts_in_use(&f, 2);
        let d2 = d.pop().unwrap();
        let d1 = d.pop().unwrap();
        let second = core(&d2).cookie();
        let parked = Rc::new(Cell2::new(None));
        {
            let parked = parked.clone();
            let mem = f.mem.clone();
            let d2 = Cell2::new(Some(d2));
            testing::set("AllBegun", None, move |_| {
                let pause = mem.pause_next("dfs_umount");
                let d2 = d2.borrow_mut().take().unwrap();
                let t = std::thread::spawn(move || drop(d2));
                assert!(pause.wait_entered(LIMIT));
                *parked.borrow_mut() = Some((pause, t));
            });
        }
        assert_eq!(busy(&f.cont.close(ZERO)), (0, 0, 1));
        let log = umounts(&f);
        assert_eq!(log.len(), 1, "{log:?}");
        assert_eq!(log[0].cookie, second);
        assert_eq!(log[0].returned, None);
        d1.write("/r", b"1").unwrap();
        assert_eq!(d1.read("/r").unwrap(), b"1");
        let (pause, t) = parked.borrow_mut().take().unwrap();
        pause.release();
        t.join().unwrap();
        assert_eq!(f.calls("dfs_umount"), 1);
    }

    #[test]
    fn refusal_of_one_mount_touches_neither() {
        if crate::fork::testing::rerun_alone(
            "conn::multi_mount_tests::refusal_of_one_mount_touches_neither",
        ) {
            return;
        }
        let f = fixture_plain();
        let d = mounts_in_use(&f, 2);
        let r = crate::fork::testing::with_pid_fault_at_nth("mount_close", 1, || f.cont.close(T1));
        assert_eq!(forked(&r).1, 0);
        assert_eq!(f.calls("dfs_umount"), 0);
        assert_eq!(core(&d[0]).gate().closers(), 0);
        assert_eq!(core(&d[1]).gate().closers(), 0);
        d[0].write("/r", b"1").unwrap();
        assert_eq!(d[0].read("/r").unwrap(), b"1");
        assert!(!f.cont.is_closed());
    }

    #[test]
    fn failed_first_unmount_leaves_the_second() {
        let f = fixture();
        let d = mounts_in_use(&f, 2);
        f.mem.fail_next("dfs_umount", libc::EIO);
        assert_eq!(umount_errno(&f.cont.close(T1)), libc::EIO);
        let log = umounts(&f);
        assert_eq!(log.iter().filter(|l| l.returned.is_none()).count(), 1);
        assert_eq!(log[0].cookie, core(&d[0]).cookie());
        d[1].write("/r", b"1").unwrap();
        assert_eq!(d[1].read("/r").unwrap(), b"1");
        assert!(!f.cont.is_closed());
        assert_eq!(f.calls("daos_cont_close"), 0);
    }

    #[test]
    fn failed_unmount_in_the_middle_stops_there() {
        let f = fixture();
        let d = mounts_in_use(&f, 3);
        f.mem.fail_nth("dfs_umount", 1, libc::EIO, 1);
        assert_eq!(umount_errno(&f.cont.close(T1)), libc::EIO);
        let log: Vec<(u64, Option<i32>)> =
            umounts(&f).iter().map(|l| (l.cookie, l.returned)).collect();
        let (c1, c2) = (core(&d[0]).cookie(), core(&d[1]).cookie());
        assert_eq!(
            log,
            [(c1, None), (c1, Some(0)), (c2, None), (c2, Some(libc::EIO))]
        );
        d[2].write("/r", b"1").unwrap();
        assert_eq!(d[2].read("/r").unwrap(), b"1");
        assert!(!f.cont.is_closed());
        assert_eq!(f.calls("daos_cont_close"), 0);
    }

    #[test]
    fn mount_with_a_lease_is_busy_for_the_container() {
        let f = fixture();
        let d = f.mount();
        let lease = {
            let pass = crate::gate::Gated::gate(&*d.mount).enter(false).unwrap();
            Lease::new(&d.mount, &pass).unwrap()
        };
        match f.cont.close(ZERO) {
            Err(Error::Busy {
                in_flight: 0,
                transactions: 0,
                open_connections: 0,
                async_in_flight: 1,
            }) => {}
            other => panic!("{other:?}"),
        }
        assert_eq!(f.calls("dfs_umount"), 0);
        drop(lease);
        f.cont.close(T1).unwrap();
        assert_eq!(f.calls("dfs_umount"), 1);
    }

    #[test]
    fn newest_mount_without_a_user_is_closed_while_an_older_one_is_busy() {
        let f = fixture();
        let older = f.mount();
        core(&older).retire();
        let newer = f.mount();
        let newer_cookie = core(&newer).cookie();
        let parked = park_size(&f, &older, "/f");
        let (at_tx, at_rx) = signal();
        let (go_tx, go_rx) = signal();
        let t = std::thread::spawn(move || {
            testing::set("ViewDropBeforeUnmount", None, move |_| {
                at_tx.send(()).unwrap();
                wait(&go_rx);
            });
            drop(newer);
        });
        wait(&at_rx);
        assert_eq!(busy(&f.cont.close(ZERO)), (1, 0, 0));
        let log = umounts(&f);
        assert_eq!(log.iter().filter(|l| l.returned.is_none()).count(), 1);
        assert_eq!(log[0].cookie, newer_cookie);
        assert_ne!(log[0].thread, t.thread().id());
        go_tx.send(()).unwrap();
        t.join().unwrap();
        assert_eq!(f.calls("dfs_umount"), 1);
        drop(parked);
        older.write("/r", b"1").unwrap();
    }
}

/// Suspect marks, probes and the probe before reuse.
#[cfg(all(test, feature = "mock"))]
mod probe_tests {
    use super::support::*;
    use super::*;
    use crate::cont::{Container, ContainerCreate, ContainerOptions};
    use crate::gate::testing;
    use crate::kv::Kv;
    use crate::mock::MemDfs;
    use crate::obj::{ClassHints, ObjectClass, ObjectType, OpenMode};
    use crate::pool::PoolOptions;
    use crate::{ConnectOptions, Dfs, Pool};

    const T1: Duration = Duration::from_secs(1);
    const NO_HDL: i32 = -1002;
    const TIMEDOUT: i32 = -1011;

    fn backend() -> Arc<MemDfs> {
        testing::clear();
        Arc::new(MemDfs::new())
    }

    fn pool_of(mem: &Arc<MemDfs>) -> Pool {
        Pool::connect_mock(mem.clone(), &PoolOptions::new("mock")).unwrap()
    }

    fn cont_of(mem: &Arc<MemDfs>, name: &str) -> Container {
        Container::open_mock(mem.clone(), &ContainerOptions::new("mock", name)).unwrap()
    }

    fn kv_of(c: &Container) -> Kv {
        let oid = c
            .oid_allocator()
            .next(
                ObjectType::KvHashed,
                ObjectClass::UNKNOWN,
                ClassHints::default(),
            )
            .unwrap();
        c.kv(oid, OpenMode::ReadWrite).unwrap()
    }

    fn suspect(c: &Container) -> bool {
        c.conn.native.own_suspect()
    }

    fn pool_suspect(p: &Pool) -> bool {
        p.conn.native.own_suspect()
    }

    fn is_der(r: &Result<impl std::fmt::Debug>, rc: i32) -> bool {
        matches!(r, Err(Error::Daos { code, .. }) if code.value() == -rc)
    }

    /// The results of the logged calls `op` made with handle `cookie`.
    fn returned(mem: &MemDfs, op: &str, cookie: u64) -> Vec<i32> {
        mem.log_of(op)
            .iter()
            .filter(|l| l.cookie == cookie)
            .filter_map(|l| l.returned)
            .collect()
    }

    #[test]
    fn probe_finds_the_container_handle_gone() {
        let mem = backend();
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        let cont = dfs.container_handle().unwrap();
        let pool = dfs.pool_handle().unwrap();
        let kv = kv_of(&cont);
        let file = dfs.create("/f").unwrap();
        mem.evict_container_handles();
        assert!(is_der(&kv.put(None, "k", b"v"), NO_HDL));
        assert!(suspect(&cont));
        assert_eq!(cont.probe().unwrap(), Health::ContainerHandleGone);
        assert!(cont.is_retired() && dfs.is_retired() && !pool.is_retired());
        let fresh = cont_of(&mem, "mock");
        assert!(fresh.generation() > cont.generation());
        fresh.query().unwrap();
        assert_eq!(fresh.pool().unwrap().generation(), pool.generation());
        assert_eq!(file.size().unwrap_err().raw_os_error(), Some(libc::EINVAL));
        // The old handles go, children first.
        let (old_coh, old_life) = (cont.conn.coh.cookie, Arc::clone(&cont.conn.life));
        drop((kv, file));
        drop((dfs, cont));
        assert_eq!(returned(&mem, "daos_cont_close", old_coh), [0]);
        assert_eq!(old_life.load(Ordering::SeqCst), life::CLOSED);
        fresh.close(T1).unwrap();
        pool.destroy_container("mock", true).unwrap();
        assert_eq!(mem.calls("daos_cont_destroy2"), 1);
    }

    #[test]
    fn one_of_two_containers_evicted() {
        let mem = backend();
        let pool = pool_of(&mem);
        let a = pool.open_container("a").unwrap();
        let b = pool.open_container("b").unwrap();
        mem.evict_container("a");
        assert!(is_der(&a.query(), NO_HDL));
        assert_eq!(a.probe().unwrap(), Health::ContainerHandleGone);
        assert!(a.is_retired() && !b.is_retired() && !pool.is_retired());
        b.query().unwrap();
        let again = pool.open_container("b").unwrap();
        assert_eq!(again.generation(), b.generation());
        assert_eq!(again.pool().unwrap().generation(), pool.generation());
    }

    #[test]
    fn probe_finds_the_pool_handle_gone() {
        let mem = backend();
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        let cont = dfs.container_handle().unwrap();
        let pool = dfs.pool_handle().unwrap();
        mem.evict_pool_handles();
        assert_eq!(dfs.probe().unwrap(), Health::PoolHandleGone);
        assert!(dfs.is_retired() && cont.is_retired() && pool.is_retired());
        let fresh = Dfs::connect_mock(mem.clone()).unwrap();
        assert!(fresh.generation() > dfs.generation());
        let fc = fresh.container_handle().unwrap();
        assert!(fc.generation() > cont.generation());
        assert!(fresh.pool_handle().unwrap().generation() > pool.generation());
        fresh.write("/n", b"1").unwrap();
        let (coh, poh) = (cont.conn.coh.cookie, pool.conn.poh.cookie);
        drop((dfs, cont, pool));
        assert_eq!(returned(&mem, "daos_cont_close", coh), [0]);
        assert_eq!(returned(&mem, "daos_pool_disconnect", poh), [0]);
    }

    #[test]
    fn leaf_handle_gone_retires_nothing() {
        let mem = backend();
        let cont = cont_of(&mem, "c");
        let kv = kv_of(&cont);
        mem.evict_object_handles();
        assert!(is_der(&kv.put(None, "k", b"v"), NO_HDL));
        assert!(suspect(&cont));
        let queries = mem.calls("daos_cont_query");
        assert_eq!(cont.probe().unwrap(), Health::Ok);
        assert!(!suspect(&cont) && !cont.is_retired());
        assert_eq!(mem.calls("daos_cont_query"), queries + 1);
        assert_eq!(cont_of(&mem, "c").generation(), cont.generation());
        assert_eq!(mem.calls("daos_cont_query"), queries + 1);
        let coh = cont.conn.coh.cookie;
        drop(kv);
        drop(cont);
        assert_eq!(returned(&mem, "daos_cont_close", coh), [0]);
    }

    #[test]
    fn pool_mark_alone_is_settled_by_a_pool_query() {
        let mem = backend();
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        let pool = dfs.pool_handle().unwrap();
        mem.fail_next("daos_cont_open2", NO_HDL);
        assert!(is_der(&pool.open_container("x"), NO_HDL));
        assert!(pool_suspect(&pool));
        let (cq, pq) = (mem.calls("daos_cont_query"), mem.calls("daos_pool_query"));
        let warm = Dfs::connect_mock(mem.clone()).unwrap();
        assert_eq!(warm.generation(), dfs.generation());
        assert_eq!(mem.calls("daos_cont_query"), cq);
        assert_eq!(mem.calls("daos_pool_query"), pq + 1);
        assert!(!pool_suspect(&pool));
        drop(Dfs::connect_mock(mem.clone()).unwrap());
        assert_eq!(mem.calls("daos_pool_query"), pq + 1);
    }

    #[test]
    fn marks_on_both_levels_cost_one_query_each() {
        let mem = backend();
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        let cont = dfs.container_handle().unwrap();
        let pool = dfs.pool_handle().unwrap();
        mem.fail_next("daos_cont_query", NO_HDL);
        assert!(is_der(&cont.query(), NO_HDL));
        mem.fail_next("daos_cont_open2", NO_HDL);
        assert!(is_der(&pool.open_container("x"), NO_HDL));
        assert!(suspect(&cont) && pool_suspect(&pool));
        let (cq, pq) = (mem.calls("daos_cont_query"), mem.calls("daos_pool_query"));
        let warm = Dfs::connect_mock(mem.clone()).unwrap();
        assert_eq!(mem.calls("daos_cont_query"), cq + 1);
        assert_eq!(mem.calls("daos_pool_query"), pq + 1);
        assert!(!suspect(&cont) && !pool_suspect(&pool));
        assert_eq!(warm.generation(), dfs.generation());
        assert_eq!(
            warm.container_handle().unwrap().generation(),
            cont.generation()
        );
    }

    #[test]
    fn suspect_connection_is_probed_once_before_reuse() {
        // (a) The container handle is gone.
        let mem = backend();
        let cont = cont_of(&mem, "c");
        let kv = kv_of(&cont);
        mem.evict_container_handles();
        assert!(is_der(&kv.put(None, "k", b"v"), NO_HDL));
        let cq = mem.calls("daos_cont_query");
        let again = cont_of(&mem, "c");
        assert!(again.generation() > cont.generation());
        assert_eq!(mem.calls("daos_cont_query"), cq + 1);

        // (b) Only the object handles are gone.
        let mem = backend();
        let cont = cont_of(&mem, "c");
        let kv = kv_of(&cont);
        mem.evict_object_handles();
        assert!(is_der(&kv.put(None, "k", b"v"), NO_HDL));
        let cq = mem.calls("daos_cont_query");
        assert_eq!(cont_of(&mem, "c").generation(), cont.generation());
        assert_eq!(mem.calls("daos_cont_query"), cq + 1);

        // (c) Every query times out.
        let mem = backend();
        let cont = cont_of(&mem, "c");
        mem.fail_next("daos_cont_query", NO_HDL);
        assert!(is_der(&cont.query(), NO_HDL));
        mem.fail_nth("daos_cont_query", 0, TIMEDOUT, 100);
        let cq = mem.calls("daos_cont_query");
        assert_eq!(cont_of(&mem, "c").generation(), cont.generation());
        assert_eq!(mem.calls("daos_cont_query"), cq + 1);
        assert!(suspect(&cont));
        mem.clear_faults();

        // (d) While that query is parked, a request for another key ends.
        let mem = backend();
        let cont = cont_of(&mem, "c");
        mem.fail_next("daos_cont_query", NO_HDL);
        assert!(is_der(&cont.query(), NO_HDL));
        let pause = mem.pause_next("daos_cont_query");
        let m = mem.clone();
        let t = std::thread::spawn(move || cont_of(&m, "c").generation());
        assert!(pause.wait_entered(LIMIT));
        let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
        let m = mem.clone();
        std::thread::spawn(move || done_tx.send(cont_of(&m, "other").generation()).unwrap());
        done_rx
            .recv_timeout(LIMIT)
            .expect("another key waited for the probe");
        pause.release();
        assert_eq!(t.join().unwrap(), cont.generation());
    }

    #[test]
    fn one_request_probes_a_pool_once() {
        let mem = backend();
        let pool = pool_of(&mem);
        mem.fail_next("daos_cont_open2", NO_HDL);
        assert!(is_der(&pool.open_container("x"), NO_HDL));
        mem.fail_nth("daos_pool_query", 0, TIMEDOUT, 100);
        let pq = mem.calls("daos_pool_query");
        let d = Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("mock", "fresh")).unwrap();
        d.write("/o", b"1").unwrap();
        assert_eq!(mem.calls("daos_pool_query"), pq + 1);
        assert!(pool_suspect(&pool));
        mem.clear_faults();
    }

    #[test]
    fn marked_parent_is_probed_before_a_new_child() {
        // A pool that is marked and gone.
        let mem = backend();
        let pool = pool_of(&mem);
        mem.evict_pool_handles();
        assert!(is_der(&pool.query(), NO_HDL));
        let opens = mem.calls("daos_cont_open2");
        assert!(matches!(pool.open_container("x"), Err(Error::Closed)));
        assert_eq!(mem.calls("daos_cont_open2"), opens);
        assert!(pool.is_retired());

        // A container that is marked and gone.
        let mem = backend();
        let cont = cont_of(&mem, "c");
        mem.evict_container_handles();
        assert!(is_der(&cont.query(), NO_HDL));
        assert!(matches!(cont.mount_dfs(), Err(Error::Closed)));
        assert_eq!(mem.calls("dfs_mount"), 0);
        assert!(cont.is_retired());

        // The same marks on healthy handles.
        let mem = backend();
        let pool = pool_of(&mem);
        mem.fail_next("daos_cont_open2", NO_HDL);
        assert!(is_der(&pool.open_container("y"), NO_HDL));
        let pq = mem.calls("daos_pool_query");
        let y = pool.open_container("y").unwrap();
        assert_eq!(mem.calls("daos_pool_query"), pq + 1);
        mem.fail_next("daos_cont_query", NO_HDL);
        assert!(is_der(&y.query(), NO_HDL));
        let cq = mem.calls("daos_cont_query");
        y.mount_dfs().unwrap();
        assert_eq!(mem.calls("daos_cont_query"), cq + 1);
        assert_eq!(mem.calls("daos_pool_query"), pq + 1);
    }

    #[test]
    fn open_by_name_gets_a_new_pool_when_the_probe_retires_the_old_one() {
        let mem = backend();
        let cont = cont_of(&mem, "c");
        let pool = cont.pool().unwrap();
        let kv = kv_of(&cont);
        mem.evict_pool_handles();
        assert!(is_der(&kv.put(None, "k", b"v"), NO_HDL));
        assert!(suspect(&cont) && !pool_suspect(&pool));
        let fresh = cont_of(&mem, "c");
        assert!(pool.is_retired() && cont.is_retired());
        assert!(fresh.generation() > cont.generation());
        assert!(fresh.pool().unwrap().generation() > pool.generation());
        fresh.query().unwrap();
    }

    #[test]
    fn failed_pool_query_after_a_good_container_query_is_returned() {
        let mem = backend();
        let cont = cont_of(&mem, "c");
        let pool = cont.pool().unwrap();
        mem.fail_next("daos_cont_open2", NO_HDL);
        assert!(is_der(&pool.open_container("x"), NO_HDL));
        assert!(pool_suspect(&pool));
        mem.fail_next("daos_pool_query", TIMEDOUT);
        assert!(is_der(&cont.probe(), TIMEDOUT));
        assert!(pool_suspect(&pool) && !cont.is_retired() && !pool.is_retired());
        assert_eq!(cont.probe().unwrap(), Health::Ok);
        assert!(!pool_suspect(&pool));
    }

    #[test]
    fn one_request_waits_for_one_pool_query_with_both_levels_marked() {
        let mem = backend();
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        let cont = dfs.container_handle().unwrap();
        let pool = dfs.pool_handle().unwrap();
        let mark_both = || {
            mem.clear_faults();
            mem.fail_next("daos_cont_query", NO_HDL);
            assert!(is_der(&cont.query(), NO_HDL));
            if !pool_suspect(&pool) {
                mem.fail_next("daos_cont_open2", NO_HDL);
                assert!(is_der(&pool.open_container("x"), NO_HDL));
            }
            assert!(suspect(&cont) && pool_suspect(&pool));
            mem.fail_nth("daos_pool_query", 0, TIMEDOUT, 100);
            (mem.calls("daos_cont_query"), mem.calls("daos_pool_query"))
        };

        // A cached mount: the container is probed first, the pool inside
        // that probe.
        let (cq, pq) = mark_both();
        let warm = Dfs::connect_mock(mem.clone()).unwrap();
        assert_eq!(warm.generation(), dfs.generation());
        assert_eq!(mem.calls("daos_cont_query"), cq + 1);
        assert_eq!(mem.calls("daos_pool_query"), pq + 1);
        assert!(!suspect(&cont) && pool_suspect(&pool));

        // An open by name: the pool is probed first, then the container.
        let (cq, pq) = mark_both();
        let again = cont_of(&mem, "mock");
        assert_eq!(again.generation(), cont.generation());
        assert_eq!(mem.calls("daos_cont_query"), cq + 1);
        assert_eq!(mem.calls("daos_pool_query"), pq + 1);
        assert!(!suspect(&cont) && pool_suspect(&pool));
        mem.clear_faults();
    }

    #[test]
    fn joined_container_round_uses_the_pool_result_of_the_request() {
        // The container query of the round ends with 0, then with
        // `DER_NO_HDL`: the pool is asked about in both.
        for rc in [0, NO_HDL] {
            let mem = backend();
            let cont = cont_of(&mem, "c");
            let pool = cont.pool().unwrap();
            mem.fail_next("daos_cont_query", NO_HDL);
            assert!(is_der(&cont.query(), NO_HDL));
            mem.fail_next("daos_cont_open2", NO_HDL);
            assert!(is_der(&pool.open_container("x"), NO_HDL));
            mem.fail_nth("daos_pool_query", 0, TIMEDOUT, 100);
            let pq = mem.calls("daos_pool_query");
            let pause = match rc {
                0 => mem.pause_next("daos_cont_query"),
                rc => mem.pause_failing("daos_cont_query", rc),
            };
            let leader = {
                let c = cont.clone();
                std::thread::spawn(move || c.probe())
            };
            assert!(pause.wait_entered(LIMIT));
            // An open by name: its pool query times out, then it joins.
            let (joined_tx, joined_rx) = signal();
            let open = {
                let m = mem.clone();
                std::thread::spawn(move || {
                    testing::set("ProbeJoined", None, move |_| joined_tx.send(()).unwrap());
                    cont_of(&m, "c").generation()
                })
            };
            wait(&joined_rx);
            assert_eq!(mem.calls("daos_pool_query"), pq + 1);
            pause.release();
            assert!(is_der(&leader.join().unwrap(), TIMEDOUT));
            assert_eq!(open.join().unwrap(), cont.generation());
            assert_eq!(mem.calls("daos_pool_query"), pq + 1);
            assert!(pool_suspect(&pool) && !cont.is_retired());
            mem.clear_faults();
        }
    }

    /// A container whose own record and whose pool's record are marked.
    fn marked(mem: &Arc<MemDfs>) -> (Container, Pool) {
        let cont = cont_of(mem, "c");
        let pool = cont.pool().unwrap();
        mem.fail_next("daos_cont_query", NO_HDL);
        assert!(is_der(&cont.query(), NO_HDL));
        mem.fail_next("daos_cont_open2", NO_HDL);
        assert!(is_der(&pool.open_container("x"), NO_HDL));
        assert!(suspect(&cont) && pool_suspect(&pool));
        (cont, pool)
    }

    /// A thread that opens container `c` by name and stops where it is
    /// about to hand what it found about the pool to a container probe.
    /// With `hold` it stops a second time once it has the round it joins.
    struct Joiner {
        go: std::sync::mpsc::SyncSender<()>,
        held: std::sync::mpsc::Receiver<()>,
        result: std::sync::mpsc::Receiver<Result<Health>>,
        generation: std::sync::mpsc::Receiver<Option<u64>>,
        thread: std::thread::JoinHandle<()>,
    }

    fn joiner(mem: &Arc<MemDfs>, hold: bool) -> Joiner {
        let (at_tx, at_rx) = signal();
        let (go_tx, go_rx) = std::sync::mpsc::sync_channel::<()>(2);
        let (held_tx, held_rx) = signal();
        let (result_tx, result_rx) = std::sync::mpsc::sync_channel(1);
        let (generation_tx, generation_rx) = std::sync::mpsc::sync_channel(1);
        let m = mem.clone();
        let thread = std::thread::spawn(move || {
            let go = std::rc::Rc::new(go_rx);
            let first = std::rc::Rc::clone(&go);
            testing::set("ProbeOffering", None, move |_| {
                at_tx.send(()).unwrap();
                wait(&first);
            });
            if hold {
                testing::set("ProbeRoundHeld", None, move |_| {
                    held_tx.send(()).unwrap();
                    wait(&go);
                });
            }
            testing::set("ProbeJoinerResult", None, move |r| {
                let r = r.downcast_ref::<Result<Health>>().unwrap();
                result_tx.send(r.clone()).unwrap();
            });
            let opened = Container::open_mock(m.clone(), &ContainerOptions::new("mock", "c"));
            let _ = generation_tx.send(opened.ok().map(|c| c.generation()));
        });
        wait(&at_rx);
        Joiner {
            go: go_tx,
            held: held_rx,
            result: result_rx,
            generation: generation_rx,
            thread,
        }
    }

    #[test]
    fn late_joiner_with_a_pool_result_does_not_wait_for_the_pool_query() {
        // The container query of the round ends with 0, then with
        // `DER_NO_HDL`.
        for rc in [0, NO_HDL] {
            let mem = backend();
            let (cont, pool) = marked(&mem);
            let pq = mem.calls("daos_pool_query");
            // The joiner's own pool query times out; it keeps that result.
            mem.fail_next("daos_pool_query", TIMEDOUT);
            let j = joiner(&mem, false);
            assert_eq!(mem.calls("daos_pool_query"), pq + 1);
            if rc != 0 {
                mem.fail_next("daos_cont_query", rc);
            }
            let pause = mem.pause_next("daos_pool_query");
            let leader = {
                let c = cont.clone();
                std::thread::spawn(move || c.probe())
            };
            assert!(pause.wait_entered(LIMIT));
            j.go.send(()).unwrap();
            // The leader is still inside its pool query.
            let found = j.result.recv_timeout(LIMIT).expect("the joiner waited");
            assert!(is_der(&found, TIMEDOUT), "{found:?}");
            let generation = j.generation.recv_timeout(LIMIT).expect("the joiner waited");
            assert_eq!(generation, Some(cont.generation()));
            assert!(!cont.is_retired());
            assert_eq!(mem.calls("daos_pool_query"), pq + 2);
            pause.release();
            let led = leader.join().unwrap();
            if rc == 0 {
                assert_eq!(led.unwrap(), Health::Ok);
                assert!(!cont.is_retired());
            } else {
                assert_eq!(led.unwrap(), Health::ContainerHandleGone);
                assert!(cont.is_retired());
            }
            assert!(!pool.is_retired());
            j.thread.join().unwrap();
            mem.clear_faults();
        }
    }

    #[test]
    fn late_joiner_that_found_the_pool_healthy_retires_the_container() {
        let mem = backend();
        let (cont, pool) = marked(&mem);
        let before = mem.stats();
        // The joiner's pool query returns 0.
        let j = joiner(&mem, false);
        assert!(!pool_suspect(&pool));
        mem.fail_next("daos_cont_query", NO_HDL);
        let pause = mem.pause_next("daos_pool_query");
        let leader = {
            let c = cont.clone();
            std::thread::spawn(move || c.probe())
        };
        assert!(pause.wait_entered(LIMIT));
        j.go.send(()).unwrap();
        let found = j.result.recv_timeout(LIMIT).expect("the joiner waited");
        assert_eq!(found.unwrap(), Health::ContainerHandleGone);
        let generation = j.generation.recv_timeout(LIMIT).expect("the joiner waited");
        assert!(generation.unwrap() > cont.generation());
        assert!(cont.is_retired() && !pool.is_retired());
        pause.release();
        assert_eq!(leader.join().unwrap().unwrap(), Health::ContainerHandleGone);
        let after = mem.stats();
        assert_eq!(after.probes_gone, before.probes_gone + 1);
        assert_eq!(after.retired.containers, before.retired.containers + 1);
        assert_eq!(after.retired.pools, before.retired.pools);
        j.thread.join().unwrap();
    }

    #[test]
    fn joiner_that_holds_a_finished_round_takes_its_result() {
        let mem = backend();
        let (cont, pool) = marked(&mem);
        let before = mem.stats();
        // The joiner's pool query returns 0.
        let j = joiner(&mem, true);
        mem.fail_next("daos_cont_query", NO_HDL);
        let pause = mem.pause_failing("daos_pool_query", NO_HDL);
        let leader = {
            let c = cont.clone();
            std::thread::spawn(move || c.probe())
        };
        assert!(pause.wait_entered(LIMIT));
        j.go.send(()).unwrap();
        wait(&j.held);
        pause.release();
        assert_eq!(leader.join().unwrap().unwrap(), Health::PoolHandleGone);
        assert!(pool.is_retired());
        j.go.send(()).unwrap();
        let found = j.result.recv_timeout(LIMIT).expect("no result");
        assert_eq!(found.unwrap(), Health::PoolHandleGone);
        let after = mem.stats();
        assert_eq!(after.retired.containers, before.retired.containers);
        assert_eq!(after.retired.pools, before.retired.pools + 1);
        assert_eq!(after.probes_gone, before.probes_gone + 1);
        j.thread.join().unwrap();
    }

    #[test]
    fn round_is_done_after_an_unwind_in_the_pool_part() {
        let mem = backend();
        let (cont, pool) = marked(&mem);
        let before = mem.stats();
        let j = joiner(&mem, true);
        mem.fail_next("daos_cont_query", NO_HDL);
        let (parked_tx, parked_rx) = signal();
        let (fall_tx, fall_rx) = signal();
        let leader = {
            let c = cont.clone();
            std::thread::spawn(move || {
                // The container round, then the pool round inside it.
                testing::set("ProbeLeading", None, |_| {});
                testing::set("ProbeLeading", None, move |_| {
                    parked_tx.send(()).unwrap();
                    wait(&fall_rx);
                    panic!("the pool part of the probe unwinds");
                });
                c.probe()
            })
        };
        wait(&parked_rx);
        j.go.send(()).unwrap();
        wait(&j.held);
        fall_tx.send(()).unwrap();
        assert!(leader.join().is_err());
        j.go.send(()).unwrap();
        let found = j.result.recv_timeout(LIMIT).expect("no result");
        match found {
            Err(Error::Busy {
                in_flight: 0,
                transactions: 0,
                open_connections: 0,
                async_in_flight: 0,
            }) => {}
            other => panic!("{other:?}"),
        }
        j.thread.join().unwrap();
        assert!(!cont.is_retired() && !pool.is_retired());
        let mid = mem.stats();
        assert_eq!(mid.retired, before.retired);
        assert_eq!(mid.probes_gone, before.probes_gone);
        // The slots are free again: a probe leads a new round.
        assert_eq!(cont.probe().unwrap(), Health::Ok);
        assert!(mem.stats().probes > mid.probes);
    }

    #[test]
    fn probe_of_a_hand_retired_pool_counts_nothing() {
        let mem = backend();
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        let pool = dfs.pool_handle().unwrap();
        let before = mem.stats();
        pool.retire();
        mem.evict_pool_handles();
        assert_eq!(dfs.probe().unwrap(), Health::PoolHandleGone);
        let after = mem.stats();
        assert_eq!(after.probes_gone, before.probes_gone);
        assert_eq!(after.retired.pools, before.retired.pools + 1);
    }

    #[test]
    fn cached_mount_is_checked_through_its_parents() {
        let mem = backend();
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        let cont = dfs.container_handle().unwrap();
        mem.evict_container_handles();
        assert!(is_der(&cont.query(), NO_HDL));
        let warm = Dfs::connect_mock(mem.clone()).unwrap();
        assert!(warm.generation() > dfs.generation());
        let wc = warm.container_handle().unwrap();
        assert!(wc.generation() > cont.generation());
        assert!(dfs.is_retired() && !warm.is_retired());
        warm.write("/w", b"1").unwrap();
    }

    #[test]
    fn pool_handle_calls_outside_the_pool_module_mark() {
        let mem = backend();
        let pool = pool_of(&mem);
        mem.evict_pool_handles();
        match pool.open_container("x") {
            Err(Error::Daos { op, target, code }) => {
                assert_eq!(op, "daos_cont_open");
                assert_eq!(target.as_deref(), Some("mock/x"));
                assert_eq!(code.value(), -NO_HDL);
            }
            other => panic!("{other:?}"),
        }
        assert!(pool_suspect(&pool));

        let mem = backend();
        let pool = pool_of(&mem);
        mem.evict_pool_handles();
        match pool.create_container(&ContainerCreate::new().label("plainnew")) {
            Err(Error::Daos { op, target, code }) => {
                assert_eq!(op, "daos_cont_create_with_label");
                assert_eq!(target.as_deref(), Some("mock/plainnew"));
                assert_eq!(code.value(), -NO_HDL);
            }
            other => panic!("{other:?}"),
        }
        assert!(pool_suspect(&pool));
    }

    #[test]
    fn waiter_keeps_the_round_it_joined() {
        let mem = backend();
        let cont = cont_of(&mem, "c");
        mem.fail_next("daos_cont_query", NO_HDL);
        assert!(is_der(&cont.query(), NO_HDL));
        let pause = mem.pause_failing("daos_cont_query", TIMEDOUT);
        let a = {
            let c = cont.clone();
            std::thread::spawn(move || c.probe())
        };
        assert!(pause.wait_entered(LIMIT));
        let (joined_tx, joined_rx) = signal();
        let (woke_tx, woke_rx) = signal();
        let (read_tx, read_rx) = signal();
        let b = {
            let c = cont.clone();
            std::thread::spawn(move || {
                testing::set("ProbeJoined", None, move |_| joined_tx.send(()).unwrap());
                testing::set("ProbeWaiterWoke", None, move |_| {
                    woke_tx.send(()).unwrap();
                    wait(&read_rx);
                });
                c.probe()
            })
        };
        wait(&joined_rx);
        pause.release();
        assert!(is_der(&a.join().unwrap(), TIMEDOUT));
        wait(&woke_rx);
        assert_eq!(cont.probe().unwrap(), Health::Ok);
        read_tx.send(()).unwrap();
        assert!(is_der(&b.join().unwrap(), TIMEDOUT));
        assert_eq!(mem.calls("daos_cont_query"), 3);
    }

    #[test]
    fn round_ends_once_on_every_exit() {
        for exit in 0..3 {
            let mem = backend();
            let cont = cont_of(&mem, "c");
            let (at_tx, at_rx) = signal();
            let (go_tx, go_rx) = signal();
            let leader = {
                let c = cont.clone();
                std::thread::spawn(move || {
                    testing::set("ProbeLeading", None, move |_| {
                        at_tx.send(()).unwrap();
                        wait(&go_rx);
                    });
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| c.probe()))
                })
            };
            wait(&at_rx);
            let (joined_tx, joined_rx) = signal();
            let waiter = {
                let c = cont.clone();
                std::thread::spawn(move || {
                    testing::set("ProbeJoined", None, move |_| joined_tx.send(()).unwrap());
                    c.probe()
                })
            };
            wait(&joined_rx);
            match exit {
                0 => mem.set_missing(Some(crate::sys::api::Group::PoolCont)),
                1 => cont.conn.gate.raise_closers(),
                _ => mem.panic_next("daos_cont_query"),
            }
            go_tx.send(()).unwrap();
            let led = leader.join().unwrap();
            let joined = waiter.join().unwrap();
            match exit {
                0 => {
                    assert!(matches!(led, Ok(Err(Error::MissingSymbol { .. }))));
                    assert!(matches!(joined, Err(Error::MissingSymbol { .. })));
                    mem.set_missing(None);
                }
                1 => {
                    assert!(matches!(led, Ok(Err(Error::Closed))));
                    assert!(matches!(joined, Err(Error::Closed)));
                    cont.conn.gate.lower_closers();
                }
                _ => {
                    assert!(led.is_err());
                    assert_eq!(busy(&joined), (0, 0, 0));
                }
            }
            let before = mem.calls("daos_cont_query");
            assert_eq!(cont.probe().unwrap(), Health::Ok);
            assert_eq!(mem.calls("daos_cont_query"), before + 1);
        }
    }

    #[test]
    fn mark_during_a_probe_survives_it() {
        let mem = backend();
        let cont = cont_of(&mem, "c");
        let kv = kv_of(&cont);
        let pause = mem.pause_next("daos_cont_query");
        let t = {
            let c = cont.clone();
            std::thread::spawn(move || c.probe())
        };
        assert!(pause.wait_entered(LIMIT));
        mem.fail_next("daos_kv_put", NO_HDL);
        assert!(is_der(&kv.put(None, "k", b"v"), NO_HDL));
        pause.release();
        assert_eq!(t.join().unwrap().unwrap(), Health::Ok);
        assert!(suspect(&cont));
    }

    #[test]
    fn probe_of_a_closed_handle_is_closed() {
        let mem = backend();
        let cont = cont_of(&mem, "c");
        cont.close(T1).unwrap();
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        dfs.close(T1).unwrap();
        let (cq, pq) = (mem.calls("daos_cont_query"), mem.calls("daos_pool_query"));
        assert!(matches!(cont.probe(), Err(Error::Closed)));
        assert!(matches!(dfs.probe(), Err(Error::Closed)));
        assert_eq!(mem.calls("daos_cont_query"), cq);
        assert_eq!(mem.calls("daos_pool_query"), pq);
    }

    #[test]
    fn dfs_errors_never_mark_or_retire() {
        let mem = backend();
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        dfs.write("/d", b"1").unwrap();
        let cont = dfs.container_handle().unwrap();
        mem.evict_container_handles();
        assert_eq!(
            dfs.read("/d").unwrap_err().raw_os_error(),
            Some(libc::EINVAL)
        );
        assert!(dfs.create("/e").is_err());
        assert!(!suspect(&cont));
        let cq = mem.calls("daos_cont_query");
        let again = Dfs::connect_mock(mem.clone()).unwrap();
        assert_eq!(again.generation(), dfs.generation());
        assert_eq!(mem.calls("daos_cont_query"), cq);
    }

    #[test]
    fn failed_close_is_kept_whatever_was_probed() {
        let mem = backend();
        let pool = pool_of(&mem);
        let cont = pool.open_container("c").unwrap();
        mem.evict_container("c");
        assert!(is_der(&cont.query(), NO_HDL));
        assert_eq!(cont.probe().unwrap(), Health::ContainerHandleGone);
        let life = Arc::clone(&cont.conn.life);
        mem.fail_next("daos_cont_close", NO_HDL);
        assert!(is_der(&cont.close(T1), NO_HDL));
        let fresh = pool.open_container("c").unwrap();
        fresh.close(T1).unwrap();
        assert_eq!(life.load(Ordering::SeqCst), life::KEPT);
        assert!(matches!(
            pool.destroy_container("c", true),
            Err(Error::Busy { .. })
        ));
        assert_eq!(mem.calls("daos_cont_destroy2"), 0);
    }

    #[test]
    fn standing_error_connection_can_be_left_by_retiring() {
        let mem = backend();
        let pool = pool_of(&mem);
        let cont = pool.open_container("c").unwrap();
        mem.fail_next("dfs_umount", libc::EIO);
        drop(cont.mount_dfs().unwrap());
        assert_eq!(umount_errno(&cont.close(T1)), libc::EIO);
        cont.retire();
        let fresh = pool.open_container("c").unwrap();
        assert!(fresh.generation() > cont.generation());
        let d = fresh.mount_dfs().unwrap();
        d.write("/s", b"1").unwrap();
        drop(d);
        fresh.close(T1).unwrap();
        assert_eq!(umount_errno(&cont.close(T1)), libc::EIO);
        assert!(matches!(
            pool.destroy_container("c", true),
            Err(Error::Busy { .. })
        ));
        assert_eq!(mem.calls("daos_cont_destroy2"), 0);
    }
}
