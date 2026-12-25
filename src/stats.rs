// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! [`stats`]: counters of open handles, retirements, probes, data calls and
//! the helper thread, read without a lock.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use crate::conn::Registry;
use crate::fork::Stamp;

/// Counters of the crate's state for one backend, from [`stats`].
///
/// Each field is one atomic read; the fields are not read at one instant.
/// In a fork child the values are those of the parent at the fork, and
/// `helper_busy` is `None`.
#[non_exhaustive]
#[derive(Debug, Clone, Default)]
pub struct Stats {
    /// Native handles open now: they follow the results of the native
    /// calls (a handle whose close failed is still open).
    pub open: OpenCounts,
    /// Pool connections, container connections and mounts whose own
    /// retired flag was set (see [`Pool::retire`](crate::Pool::retire)); a
    /// child that reads retired through its parent is not counted.
    pub retired: OpenCounts,
    /// Probe rounds led (a container probe that also probes its pool leads
    /// two); threads that joined a running round are not counted.
    pub probes: u64,
    /// Connections retired by a probe: a probe that finds the handle of its
    /// own level gone retires that connection, and is counted when it is
    /// the one that set the retired flag. A connection is counted at most
    /// once, also when two threads conclude the same; one that the caller
    /// retired before the probe is not counted.
    pub probes_gone: u64,
    /// Read and write calls of files and arrays, blocking ones and those of
    /// event queues. Each native call counts once.
    pub io: IoStats,
    /// How long the job that the helper thread runs has run; `None` when it
    /// runs none, when there is no helper thread, and in a fork child.
    pub helper_busy: Option<Duration>,
    /// Closes of [`close_all`](crate::close_all) that panicked.
    pub helper_panics: u64,
    /// Native event queues the crate tracks that are not destroyed: open
    /// ones, those whose destroy is still to come or failed, and those of a
    /// failed creation that are not cleaned up yet (feature `eq`; 0
    /// without it).
    pub queues_open: usize,
    /// Event queues whose `daos_eq_destroy` failed, counted once each;
    /// they stay in `queues_open`.
    pub queues_leaked: u64,
    /// Event queues whose `daos_eq_destroy` has started and not returned.
    pub queue_destroys_pending: usize,
    /// Asynchronous operations of every event queue that are submitted and
    /// not yet reaped, including those whose `daos_event_fini` failed.
    pub async_in_flight: usize,
    /// Of those, the operations whose `Op` was dropped or abandoned.
    pub async_abandoned: usize,
    /// Failures of a deferred release of a file or close of an object
    /// handle: a `dfs_release` of a file whose release was deferred because
    /// the file was still in use when it was closed, or the close of an
    /// object, KV or array handle that the helper thread ran after the
    /// asynchronous operation that was its last user. Such a failure is
    /// reported to no caller; it is counted here only.
    pub deferred_release_errors: u64,
    /// Deferred work that waits for the helper thread or runs on it: releases
    /// of files that were closed while in use, mounts whose last handle went
    /// away where no unmount may run, and object, KV, array and container
    /// handles whose last user was an operation of an event queue. Lowered
    /// when an item has run.
    pub deferred_pending: usize,
    /// Listings dropped while libdaos still kept memory for them: a listing
    /// of an erasure-code object or directory that did not reach its end,
    /// and that the drop could not run far enough (call limit, error, closed
    /// container or mount, panic in progress), or whose `finish` failed with
    /// memory still attached. Each one leaves that memory allocated until
    /// the process exits. Counted once per listing.
    pub enumerations_leaked: u64,
}

/// Numbers of pool handles, container handles and DFS mounts.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OpenCounts {
    /// Pool handles or connections.
    pub pools: usize,
    /// Container handles or connections.
    pub containers: usize,
    /// DFS mounts.
    pub mounts: usize,
}

/// Counts of one kind of data call ([`IoStats`]).
///
/// These are calls of this crate into the library, not RPCs: one call can
/// make several RPCs or none.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IoCounts {
    /// Native calls made. A request that makes no call (an empty buffer,
    /// no cells, or one refused by a check of the crate) counts nothing.
    pub calls: u64,
    /// Native calls that returned an error.
    pub errors: u64,
    /// Bytes of the buffers of all calls.
    pub bytes_requested: u64,
    /// Bytes of the calls that succeeded: for a file read the bytes the
    /// library reported, for a file write and for array reads and writes
    /// the bytes of the buffer. A failed call adds nothing: the crate does
    /// not know how many bytes a failed call moved.
    pub bytes_ok: u64,
}

/// Counts of the read and write calls of files and arrays
/// ([`Stats::io`]): `dfs_read`, `dfs_write`, `daos_array_read` and
/// `daos_array_write`.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IoStats {
    /// `File` reads.
    pub file_read: IoCounts,
    /// `File` writes.
    pub file_write: IoCounts,
    /// `Array` reads.
    pub array_read: IoCounts,
    /// `Array` writes.
    pub array_write: IoCounts,
}

/// The counters of the loaded library. Reads the published runtime and
/// atomics only: no lock, no claim of the process, nothing loaded. All zero
/// before [`init`](crate::init).
pub fn stats() -> Stats {
    match crate::runtime::published_runtime() {
        Some(rt) => stats_of(rt.backend.registry(), rt.stamp),
        None => Stats::default(),
    }
}

/// The counters of `registry`, whose helper belongs to the process of
/// `stamp`.
pub(crate) fn stats_of(registry: &Registry, stamp: Stamp) -> Stats {
    let g = &registry.gauges;
    let load = |a: &AtomicUsize| a.load(Ordering::SeqCst);
    let mut s = Stats {
        open: OpenCounts {
            pools: load(&g.open_pools),
            containers: load(&g.open_conts),
            mounts: load(&g.open_mounts),
        },
        retired: OpenCounts {
            pools: load(&g.retired_pools),
            containers: load(&g.retired_conts),
            mounts: load(&g.retired_mounts),
        },
        probes: g.probes.load(Ordering::SeqCst),
        probes_gone: g.probes_gone.load(Ordering::SeqCst),
        queues_open: load(&g.queues_open),
        queues_leaked: g.queues_leaked.load(Ordering::SeqCst),
        queue_destroys_pending: load(&g.queue_destroys_pending),
        async_in_flight: load(&g.async_in_flight),
        async_abandoned: load(&g.async_abandoned),
        deferred_release_errors: g.deferred_release_errors.load(Ordering::SeqCst),
        deferred_pending: load(&g.deferred_pending),
        enumerations_leaked: g.enumerations_leaked.load(Ordering::SeqCst),
        io: IoStats {
            file_read: g.file_read.load(),
            file_write: g.file_write.load(),
            array_read: g.array_read.load(),
            array_write: g.array_write.load(),
        },
        ..Stats::default()
    };
    if let Some(h) = registry.helper_if_made() {
        s.helper_panics = h.stats().panics.load(Ordering::SeqCst);
        if !stamp.is_foreign() {
            s.helper_busy = h.stats().busy();
        }
    }
    s
}

/// The counters behind [`Stats`], shared by a registry and its
/// connections.
#[derive(Default)]
pub(crate) struct Gauges {
    pub(crate) open_pools: AtomicUsize,
    pub(crate) open_conts: AtomicUsize,
    pub(crate) open_mounts: AtomicUsize,
    pub(crate) retired_pools: AtomicUsize,
    pub(crate) retired_conts: AtomicUsize,
    pub(crate) retired_mounts: AtomicUsize,
    pub(crate) probes: AtomicU64,
    pub(crate) probes_gone: AtomicU64,
    pub(crate) file_read: IoGauge,
    pub(crate) file_write: IoGauge,
    pub(crate) array_read: IoGauge,
    pub(crate) array_write: IoGauge,
    pub(crate) deferred_release_errors: AtomicU64,
    pub(crate) deferred_pending: AtomicUsize,
    pub(crate) enumerations_leaked: AtomicU64,
    pub(crate) queues_open: AtomicUsize,
    pub(crate) queues_leaked: AtomicU64,
    pub(crate) queue_destroys_pending: AtomicUsize,
    pub(crate) async_in_flight: AtomicUsize,
    pub(crate) async_abandoned: AtomicUsize,
}

/// The counters behind one [`IoCounts`].
#[derive(Default)]
pub(crate) struct IoGauge {
    calls: AtomicU64,
    errors: AtomicU64,
    bytes_requested: AtomicU64,
    bytes_ok: AtomicU64,
}

impl IoGauge {
    /// Count one native call that was made with a buffer of `requested`
    /// bytes: `ok` is the number of bytes of a call that succeeded, `None`
    /// for one that failed. Called after the call returned.
    pub(crate) fn count(&self, requested: usize, ok: Option<usize>) {
        self.io_called(requested);
        self.io_done(ok);
    }

    /// The native call was made with a buffer of `requested` bytes.
    pub(crate) fn io_called(&self, requested: usize) {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.bytes_requested
            .fetch_add(requested as u64, Ordering::Relaxed);
    }

    /// The outcome of that call, once: `ok` is the number of bytes of a call
    /// that succeeded, `None` for one that failed.
    pub(crate) fn io_done(&self, ok: Option<usize>) {
        match ok {
            Some(bytes) => self.bytes_ok.fetch_add(bytes as u64, Ordering::Relaxed),
            None => self.errors.fetch_add(1, Ordering::Relaxed),
        };
    }

    fn load(&self) -> IoCounts {
        IoCounts {
            calls: self.calls.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
            bytes_requested: self.bytes_requested.load(Ordering::Relaxed),
            bytes_ok: self.bytes_ok.load(Ordering::Relaxed),
        }
    }
}

impl Gauges {
    pub(crate) fn up(a: &AtomicUsize) {
        a.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn down(a: &AtomicUsize) {
        a.fetch_sub(1, Ordering::SeqCst);
    }
}

#[cfg(all(test, feature = "mock"))]
mod tests {
    use super::*;
    use crate::conn::support::{signal, wait, LIMIT};
    use crate::cont::{Container, ContainerOptions};
    use crate::gate::testing;
    use crate::mock::MemDfs;
    use crate::pool::PoolOptions;
    use crate::sys::api::Raw;
    use crate::{Dfs, Health, Pool};
    use std::sync::Arc;

    const T5: Duration = Duration::from_secs(5);

    fn backend() -> Arc<MemDfs> {
        testing::clear();
        Arc::new(MemDfs::new())
    }

    fn mock_open(m: &MemDfs) -> OpenCounts {
        OpenCounts {
            pools: m.open_pool_handles(),
            containers: m.open_container_handles(),
            mounts: m.open_mounts(),
        }
    }

    #[test]
    fn open_counts_follow_native_results() {
        let m = backend();
        let same = |m: &MemDfs| assert_eq!(m.stats().open, mock_open(m));
        same(&m);
        let dfs = Dfs::connect_mock(m.clone()).unwrap();
        same(&m);
        assert_eq!(m.stats().open.mounts, 1);
        let p = Pool::connect_mock(m.clone(), &PoolOptions::new("q")).unwrap();
        let c = p.open_container("c").unwrap();
        same(&m);
        dfs.close(T5).unwrap();
        same(&m);
        // A close that fails once the last reference is gone.
        m.fail_next("daos_cont_close", -1012);
        drop(c);
        same(&m);
        assert_eq!(m.stats().open.containers, 1);
        drop(p);
        same(&m);
        // An eviction and the closes after it.
        let e = Container::open_mock(m.clone(), &ContainerOptions::new("e", "e")).unwrap();
        let d = e.mount_dfs().unwrap();
        m.evict_pool_handles();
        same(&m);
        drop(d);
        same(&m);
        drop(e);
        same(&m);
        drop(dfs);
        same(&m);
    }

    #[test]
    fn retired_counts_own_flags() {
        let m = backend();
        let p = Pool::connect_mock(m.clone(), &PoolOptions::new("p")).unwrap();
        let c1 = p.open_container("c1").unwrap();
        let c2 = p.open_container("c2").unwrap();
        let _mounts = [
            c1.mount_dfs().unwrap(),
            c2.mount_dfs().unwrap(),
            Dfs::connect_mock(m.clone()).unwrap(),
        ];
        let retired = |m: &MemDfs| {
            let r = m.stats().retired;
            (r.pools, r.containers, r.mounts)
        };
        p.retire();
        p.retire();
        assert_eq!(retired(&m), (1, 0, 0));
        c1.retire();
        c2.retire();
        assert_eq!(retired(&m), (1, 2, 0));
        let p2 = Pool::connect_mock(m.clone(), &PoolOptions::new("p")).unwrap();
        p2.retire();
        assert_eq!(retired(&m), (2, 2, 0));
    }

    #[test]
    fn probe_counters() {
        let m = backend();
        let dfs = Dfs::connect_mock(m.clone()).unwrap();
        let cont = dfs.container_handle().unwrap();
        m.evict_container_handles();
        let pause = m.pause_next("daos_cont_query");
        let leader = {
            let c = cont.clone();
            std::thread::spawn(move || c.probe())
        };
        assert!(pause.wait_entered(LIMIT));
        let (joined_tx, joined_rx) = signal();
        let joiner = {
            let c = cont.clone();
            std::thread::spawn(move || {
                testing::set("ProbeJoined", None, move |_| joined_tx.send(()).unwrap());
                c.probe()
            })
        };
        wait(&joined_rx);
        pause.release();
        assert_eq!(leader.join().unwrap().unwrap(), Health::ContainerHandleGone);
        assert_eq!(joiner.join().unwrap().unwrap(), Health::ContainerHandleGone);
        let s = m.stats();
        assert_eq!((s.probes, s.probes_gone), (2, 1));
        let fresh = Dfs::connect_mock(m.clone()).unwrap();
        m.evict_pool_handles();
        assert_eq!(fresh.probe().unwrap(), Health::PoolHandleGone);
        let s = m.stats();
        assert_eq!((s.probes, s.probes_gone), (4, 2));
    }

    #[test]
    fn io_counters_follow_native_results() {
        use crate::array::ArrayRange;
        use crate::obj::{ClassHints, ObjectClass, ObjectType};
        let counts = |calls, errors, bytes_requested, bytes_ok| IoCounts {
            calls,
            errors,
            bytes_requested,
            bytes_ok,
        };
        let m = backend();
        let dfs = Dfs::connect_mock(m.clone()).unwrap();
        let f = dfs.create("/f").unwrap();
        f.write_all_at(b"0123456789", 0).unwrap();
        let mut buf = [0u8; 16];
        // Four bytes are left at offset 6.
        assert_eq!(f.read_at(&mut buf, 6).unwrap(), 4);
        m.fail_next("dfs_read", libc::EIO);
        assert!(f.read_at(&mut buf, 0).is_err());
        // Requests that make no call.
        assert_eq!(f.read_at(&mut [], 0).unwrap(), 0);
        f.write_all_at(&[], 0).unwrap();
        let io = m.stats().io;
        assert_eq!(io.file_write, counts(1, 0, 10, 10));
        assert_eq!(io.file_read, counts(2, 1, 32, 4));
        assert_eq!((io.array_read, io.array_write), Default::default());

        let c = dfs.container_handle().unwrap();
        let oid = c
            .oid_allocator()
            .next(ObjectType::Array, ObjectClass::S1, ClassHints::default())
            .unwrap();
        let a = c.array_create(oid, 4, 64).unwrap();
        a.write_at(None, 0, &[7u8; 12]).unwrap();
        let mut cells = [0u8; 12];
        a.read_at(None, 0, &mut cells).unwrap();
        m.fail_next("daos_array_read", -2001);
        assert!(a.read_at(None, 0, &mut cells).is_err());
        // Refused by a check of the crate: no call, nothing counted.
        assert!(a.read_at(None, 0, &mut [0u8; 5]).is_err());
        assert!(a.write_at(None, 0, &[0u8; 5]).is_err());
        a.write_ranges(None, &[ArrayRange::new(3, 0)], &[]).unwrap();
        let io = m.stats().io;
        assert_eq!(io.array_write, counts(1, 0, 12, 12));
        assert_eq!(io.array_read, counts(2, 1, 24, 12));
        assert_eq!(io.file_write, counts(1, 0, 10, 10));
        assert_eq!(io.file_read, counts(2, 1, 32, 4));

        // Another backend counts for itself.
        let other = backend();
        let d2 = Dfs::connect_mock(other.clone()).unwrap();
        d2.create("/g").unwrap().write_all_at(b"abc", 0).unwrap();
        assert_eq!(other.stats().io.file_write, counts(1, 0, 3, 3));
        assert_eq!(m.stats().io.file_write, counts(1, 0, 10, 10));
    }

    #[test]
    fn stats_take_no_lock_and_no_claim() {
        use crate::fork::{testing::rerun_alone, OwnerView, OWNER};
        if rerun_alone("stats::tests::stats_take_no_lock_and_no_claim") {
            return;
        }
        // A fresh process: nothing is claimed, initialised or made.
        assert_eq!(OWNER.view(), OwnerView::Unclaimed);
        let s = stats();
        assert_eq!(s.open, OpenCounts::default());
        assert!(s.helper_busy.is_none());
        assert!(matches!(
            crate::close_all(T5),
            Err(crate::Error::NotInitialized)
        ));
        let r = crate::shutdown(T5);
        assert_eq!(r.containers_closed + r.pools_closed, 0);
        assert_eq!(OWNER.view(), OwnerView::Unclaimed);
        // With the registry lock and every list lock held elsewhere.
        let m = backend();
        let dfs = Dfs::connect_mock(m.clone()).unwrap();
        let conn = dfs.container_handle().unwrap().conn;
        assert!(m.registry().helper_if_made().is_none());
        std::thread::scope(|s| {
            let (held_tx, held_rx) = signal();
            let (go_tx, go_rx) = signal();
            let (reg, list) = (m.registry(), &conn.mounts);
            s.spawn(move || {
                let a = reg.lock();
                let b = list.lock().unwrap();
                held_tx.send(()).unwrap();
                wait(&go_rx);
                drop((a, b));
            });
            wait(&held_rx);
            let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
            let m2 = m.clone();
            s.spawn(move || done_tx.send(m2.stats().open).unwrap());
            let open = done_rx
                .recv_timeout(LIMIT)
                .expect("stats waited for a lock");
            assert_eq!(open.mounts, 1);
            go_tx.send(()).unwrap();
        });
        assert!(m.registry().helper_if_made().is_none());
    }

    #[test]
    fn helper_busy_is_none_in_a_child() {
        use crate::fork::testing::{rerun_alone, wait_child};
        if rerun_alone("stats::tests::helper_busy_is_none_in_a_child") {
            return;
        }
        let m = backend();
        let c = Container::open_mock(m.clone(), &ContainerOptions::new("p", "c")).unwrap();
        let pause = m.pause_next("daos_cont_close");
        let closer = {
            let m = m.clone();
            std::thread::spawn(move || m.close_all(T5))
        };
        assert!(pause.wait_entered(LIMIT));
        assert!(m.stats().helper_busy.is_some());
        // SAFETY: the child reads atomics and leaves with _exit.
        let pid = unsafe { libc::fork() };
        if pid == 0 {
            // SAFETY: alarm has no preconditions.
            unsafe { libc::alarm(10) };
            let code = i32::from(m.stats().helper_busy.is_some());
            // SAFETY: leave without running anything inherited.
            unsafe { libc::_exit(code) };
        }
        assert!(pid > 0, "fork failed");
        assert_eq!(wait_child(pid, Duration::from_secs(30)), 0);
        assert!(m.stats().helper_busy.is_some());
        pause.release();
        closer.join().unwrap();
        assert!(c.is_closed());
    }
}
