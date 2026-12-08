// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! The helper thread of a backend: it runs the jobs of `close_all`, so that
//! a caller never runs a teardown itself and can stop waiting at its
//! deadline.
//!
//! One thread per backend, started at the first job. The thread owns the
//! queue and the statistics and nothing else, so it never keeps a backend
//! alive; it ends when the helper is dropped. A job that its caller gives up
//! before it started is taken back ([`Helper::withdraw`]), so the queue only
//! holds jobs of calls that still wait.
//!
//! In another process than the one that made the helper (a fork child),
//! nothing of the helper is touched: an inherited lock is neither taken nor
//! destroyed, and no queued job is dropped.

use std::collections::VecDeque;
use std::mem::ManuallyDrop;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Instant;

use crate::fork::Stamp;

/// A job for the helper thread.
pub(crate) type Job = Box<dyn FnOnce() + Send + 'static>;

/// The number of a queued job, for [`Helper::withdraw`].
pub(crate) struct Ticket(u64);

/// Jobs waiting for the thread, and whether the helper is gone.
struct Queue {
    jobs: Mutex<(VecDeque<(u64, Job)>, bool)>,
    ready: Condvar,
    /// Set by the thread when its loop ends.
    #[cfg(all(test, feature = "mock"))]
    ended: (Mutex<bool>, Condvar),
}

/// What the thread reports; shared by the helper and the thread.
pub(crate) struct HelperStats {
    base: Instant,
    /// Nanoseconds after `base` plus 1 at which the running job started; 0
    /// while no job runs.
    busy_since: AtomicU64,
    /// Items of `close_all` whose close panicked.
    pub(crate) panics: AtomicU64,
    /// Jobs given to the thread.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) submitted: AtomicU64,
    /// Calls that made sure the thread runs (one per submit), also those
    /// that failed to start it.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) start_calls: AtomicU64,
}

impl HelperStats {
    /// How long the running job runs; `None` while no job runs.
    pub(crate) fn busy(&self) -> Option<std::time::Duration> {
        match self.busy_since.load(Ordering::SeqCst) {
            0 => None,
            v => {
                let started = self.base + std::time::Duration::from_nanos(v - 1);
                Some(Instant::now().saturating_duration_since(started))
            }
        }
    }

    fn mark_busy(&self) {
        let n = Instant::now()
            .saturating_duration_since(self.base)
            .as_nanos();
        let n = u64::try_from(n).unwrap_or(u64::MAX - 1);
        self.busy_since.store(n + 1, Ordering::SeqCst);
    }
}

#[cfg(all(test, feature = "mock"))]
pub(crate) static QUEUE_DROPS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// The helper of one backend.
pub(crate) struct Helper {
    /// Dropped first among the fields, after `Drop::drop` returned.
    #[cfg(all(test, feature = "mock"))]
    _dropped: crate::gate::testing::DropPoint,
    stamp: Stamp,
    queue: ManuallyDrop<Arc<Queue>>,
    stats: Arc<HelperStats>,
    /// Whether the thread was started. Taken only in the helper's process.
    started: Mutex<bool>,
    next: AtomicU64,
    /// Starts of the thread that fail on purpose.
    #[cfg(all(test, feature = "mock"))]
    fail_starts: Arc<std::sync::atomic::AtomicUsize>,
}

impl Helper {
    /// A helper for the process of `stamp`. No thread is started yet.
    pub(crate) fn new(
        stamp: Stamp,
        #[cfg(all(test, feature = "mock"))] fail_starts: Arc<std::sync::atomic::AtomicUsize>,
    ) -> Helper {
        Helper {
            #[cfg(all(test, feature = "mock"))]
            _dropped: crate::gate::testing::DropPoint("HelperDropReturned"),
            stamp,
            queue: ManuallyDrop::new(Arc::new(Queue {
                jobs: Mutex::new((VecDeque::new(), false)),
                ready: Condvar::new(),
                #[cfg(all(test, feature = "mock"))]
                ended: (Mutex::new(false), Condvar::new()),
            })),
            stats: Arc::new(HelperStats {
                base: Instant::now(),
                busy_since: AtomicU64::new(0),
                panics: AtomicU64::new(0),
                #[cfg(all(test, feature = "mock"))]
                submitted: AtomicU64::new(0),
                #[cfg(all(test, feature = "mock"))]
                start_calls: AtomicU64::new(0),
            }),
            started: Mutex::new(false),
            next: AtomicU64::new(1),
            #[cfg(all(test, feature = "mock"))]
            fail_starts,
        }
    }

    /// Queue `job` for the helper thread ("daos-helper", started at the
    /// first job). `Err(job)` when the thread could not be started (it is
    /// tried again at the next call), or in another process than the
    /// helper's. Never runs `job` on the caller.
    pub(crate) fn submit(&self, job: Job) -> std::result::Result<Ticket, Job> {
        // Before any lock: this may be a fork child.
        if self.stamp.is_foreign() {
            return Err(job);
        }
        if !self.start() {
            return Err(job);
        }
        let id = self.next.fetch_add(1, Ordering::SeqCst);
        {
            let mut q = lock(&self.queue.jobs);
            if q.1 {
                return Err(job);
            }
            q.0.push_back((id, job));
        }
        self.queue.ready.notify_all();
        #[cfg(all(test, feature = "mock"))]
        self.stats.submitted.fetch_add(1, Ordering::SeqCst);
        Ok(Ticket(id))
    }

    /// Take back a job that has not started. `None` once it runs, and in
    /// another process than the helper's.
    pub(crate) fn withdraw(&self, ticket: Ticket) -> Option<Job> {
        if self.stamp.is_foreign() {
            return None;
        }
        let mut q = lock(&self.queue.jobs);
        let i = q.0.iter().position(|(id, _)| *id == ticket.0)?;
        q.0.remove(i).map(|(_, job)| job)
    }

    /// The statistics shared with the thread.
    pub(crate) fn stats(&self) -> &Arc<HelperStats> {
        &self.stats
    }

    /// The stamp of the helper's process.
    pub(crate) fn stamp(&self) -> Stamp {
        self.stamp
    }

    /// Start the thread unless it runs; false when that failed.
    fn start(&self) -> bool {
        #[cfg(all(test, feature = "mock"))]
        self.stats.start_calls.fetch_add(1, Ordering::SeqCst);
        let mut started = lock(&self.started);
        if *started {
            return true;
        }
        #[cfg(all(test, feature = "mock"))]
        {
            // Changed only under the lock held here and by the test.
            let n = self.fail_starts.load(Ordering::SeqCst);
            if n > 0 {
                self.fail_starts.store(n - 1, Ordering::SeqCst);
                return false;
            }
        }
        let queue = Arc::clone(&self.queue);
        let stats = Arc::clone(&self.stats);
        let r = std::thread::Builder::new()
            .name("daos-helper".into())
            .spawn(move || run(queue, stats));
        // The thread is never joined: it ends when the helper is dropped.
        *started = r.is_ok();
        *started
    }

    /// Jobs waiting in the queue.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn queued(&self) -> usize {
        lock(&self.queue.jobs).0.len()
    }

    /// Hold the queue lock on another thread until the returned sender is
    /// used or dropped.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn hold_queue_elsewhere(&self) -> std::sync::mpsc::SyncSender<()> {
        let q = Arc::clone(&self.queue);
        let (held_tx, held_rx) = std::sync::mpsc::sync_channel(1);
        let (go_tx, go_rx) = std::sync::mpsc::sync_channel::<()>(1);
        std::thread::spawn(move || {
            let g = lock(&q.jobs);
            held_tx.send(()).unwrap();
            let _ = go_rx.recv();
            drop(g);
        });
        held_rx.recv().unwrap();
        go_tx
    }

    /// A waiter for the end of the thread's loop.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn end_waiter(&self) -> impl FnOnce(std::time::Duration) -> bool + Send {
        let q = Arc::clone(&self.queue);
        move |limit| {
            let g = lock(&q.ended.0);
            let (g, _) = q
                .ended
                .1
                .wait_timeout_while(g, limit, |ended| !*ended)
                .unwrap_or_else(|e| e.into_inner());
            *g
        }
    }
}

impl Drop for Helper {
    fn drop(&mut self) {
        // Before any lock: in a fork child the queue, its lock and its jobs
        // are left as they are.
        if self.stamp.is_foreign() {
            return;
        }
        lock(&self.queue.jobs).1 = true;
        self.queue.ready.notify_all();
        #[cfg(all(test, feature = "mock"))]
        QUEUE_DROPS.fetch_add(1, Ordering::SeqCst);
        // SAFETY: dropped once, here, and never used again.
        unsafe { ManuallyDrop::drop(&mut self.queue) };
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// The loop of the helper thread.
fn run(queue: Arc<Queue>, stats: Arc<HelperStats>) {
    // Signals the end of the loop, however it ends.
    #[cfg(all(test, feature = "mock"))]
    struct Ended<'a>(&'a Queue);
    #[cfg(all(test, feature = "mock"))]
    impl Drop for Ended<'_> {
        fn drop(&mut self) {
            *lock(&self.0.ended.0) = true;
            self.0.ended.1.notify_all();
        }
    }
    #[cfg(all(test, feature = "mock"))]
    let _ended = Ended(&queue);
    loop {
        let job = {
            let mut q = lock(&queue.jobs);
            loop {
                if q.1 {
                    break None;
                }
                if let Some((_, job)) = q.0.pop_front() {
                    break Some(job);
                }
                q = queue.ready.wait(q).unwrap_or_else(|e| e.into_inner());
            }
        };
        let Some(job) = job else {
            return;
        };
        stats.mark_busy();
        // A job catches the panics of its items itself; this keeps the
        // thread alive for the next job whatever happens.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
        stats.busy_since.store(0, Ordering::SeqCst);
    }
}
