// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! [`EqStats`]: counters of one queue, read without a lock.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// Counters of one event queue ([`Eq::stats`](super::Eq::stats)). The
/// fields are separate atomic reads, not one snapshot.
#[non_exhaustive]
#[derive(Debug, Clone, Default)]
pub struct EqStats {
    /// Operations that used an event of the queue and were accepted as an
    /// `Op`. An operation that completes in the crate (a file or array
    /// operation of length zero) is not counted, and neither is one that
    /// came back as `Rejected`; an operation without a buffer and a size
    /// query are counted.
    pub submitted: u64,
    /// Operations finalised with a success.
    pub completed: u64,
    /// Operations finalised with an error, including a failed
    /// `daos_event_fini`.
    pub failed: u64,
    /// Submits refused with their buffer.
    pub rejected: u64,
    /// Of those, the refusals with `QueueFull`.
    pub queue_full: u64,
    /// Operations submitted and not yet reaped.
    pub in_flight: usize,
    /// Their bytes.
    pub in_flight_bytes: u64,
    /// Operations in flight whose `Op` was dropped or abandoned.
    pub abandoned: usize,
    /// Operations whose `daos_event_fini` failed: they keep their slot and
    /// their buffer for good.
    pub stuck: usize,
    /// The age of the oldest operation in flight; `None` without one, and
    /// in a fork child.
    pub oldest_in_flight: Option<Duration>,
    /// Operations the submitting thread found complete right after its
    /// call.
    pub claimed_at_submit: u64,
    /// Tests of an event at submit whose measured span overlapped the
    /// measured span of a `daos_eq_poll` with a timeout above zero on this
    /// queue. The spans are marked by this crate around the two calls: the
    /// number shows how often a submit ran beside a waiting poll, not how
    /// often both threads were inside the library at one moment.
    pub tests_beside_poll: u64,
    /// Failed `daos_event_test` calls.
    pub event_test_errors: u64,
    /// Failed `daos_eq_poll` calls.
    pub poll_errors: u64,
    /// Failed `daos_event_fini` calls.
    pub fini_errors: u64,
    /// Waits that ended at their deadline before the operation completed.
    pub expired_waits: u64,
    /// Wakers that panicked; the panic was caught.
    pub waker_panics: u64,
    /// Destructors of buffers and blocks that panicked on a reaping thread;
    /// the panic was caught.
    pub drop_panics: u64,
    /// The native destroy of the queue has started and not returned.
    pub destroy_pending: bool,
}

/// The atomics behind [`EqStats`].
#[derive(Default)]
pub(crate) struct Counters {
    pub(crate) submitted: AtomicU64,
    pub(crate) completed: AtomicU64,
    pub(crate) failed: AtomicU64,
    pub(crate) rejected: AtomicU64,
    pub(crate) queue_full: AtomicU64,
    pub(crate) in_flight_bytes: AtomicU64,
    pub(crate) stuck: AtomicUsize,
    /// Start of the oldest operation in flight, in nanoseconds after
    /// `base` plus one; 0 without one. Written under the queue mutex.
    pub(crate) oldest: AtomicU64,
    pub(crate) claimed_at_submit: AtomicU64,
    pub(crate) tests_beside_poll: AtomicU64,
    pub(crate) event_test_errors: AtomicU64,
    pub(crate) poll_errors: AtomicU64,
    pub(crate) fini_errors: AtomicU64,
    pub(crate) expired_waits: AtomicU64,
    pub(crate) waker_panics: AtomicU64,
    pub(crate) drop_panics: AtomicU64,
    /// The native destroy has started and not returned.
    pub(crate) destroy_pending: AtomicBool,
}

impl Counters {
    pub(crate) fn add(a: &AtomicU64) {
        a.fetch_add(1, Ordering::SeqCst);
    }

    /// Record `started` as the start of the oldest operation, or none.
    pub(crate) fn set_oldest(&self, base: Instant, started: Option<Instant>) {
        let v = started.map_or(0, |t| {
            u64::try_from(t.saturating_duration_since(base).as_nanos())
                .unwrap_or(u64::MAX - 1)
                .saturating_add(1)
        });
        self.oldest.store(v, Ordering::SeqCst);
    }

    /// The age of the oldest operation at `now`.
    pub(crate) fn oldest_at(&self, base: Instant, now: Instant) -> Option<Duration> {
        match self.oldest.load(Ordering::SeqCst) {
            0 => None,
            v => {
                let started = base + Duration::from_nanos(v - 1);
                Some(now.saturating_duration_since(started))
            }
        }
    }
}
