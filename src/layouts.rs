// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! When a handle has to read before it writes in a transaction.
//!
//! An open handle of libdaos knows on which targets its object is. This layout is for one
//! version of the pool map, and the map changes when the pool loses or gets a target. A
//! read in a transaction brings the layout up to date, and so does a call for a key without
//! one, because libdaos compares it with the map of this process. A write in a transaction
//! does not: libdaos finds the old layout in the commit, which then asks for a restart.
//! Before that it brings one handle up to date: that of the first write when the transaction
//! has no reads, and otherwise that of the last read, where this changes nothing
//! (`dc_tx_commit_trigger` and `dc_tx_leftmost_req` in `obj_tx.c` of DAOS 2.6.0 to 2.8.1).
//! When another request has an old handle, each run ends in the same way, and a transaction
//! without a limit of restarts never ends.
//!
//! So the crate makes a small read through the handle itself, without the transaction. It
//! adds no conflict, because the servers keep the time of a read only for transactions
//! and for conditions. [`Layouts`] tells when this is needed. It counts rounds: a handle
//! reads once in each, before it writes in a transaction, and again before the next write
//! when the read has failed. Threads that write through one handle at the same time can each
//! make the read. A round begins when a commit asks for a restart and this client has another
//! pool map than at the last one.
//!
//! One round can be too early for an array. libdaos asks the servers for its size without
//! that comparison, and sees no reason to change the layout when they do not have the new
//! map yet. So as long as commits ask for a restart, another round begins each time the map
//! has become twice as old as it was at the last one. Where transactions only meet each
//! other, these are very few reads.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

/// The rounds of one container connection.
#[derive(Debug, Default)]
pub(crate) struct Layouts {
    round: AtomicU64,
    seen: Mutex<Seen>,
}

/// The pool map at the last commit that asked for a restart.
#[derive(Debug, Default)]
struct Seen {
    map: Option<Vec<u64>>,
    /// When a commit first found this map.
    since: Option<Instant>,
    /// The age of the map from which on the next round can begin.
    next: Duration,
}

impl Layouts {
    /// The number of this round.
    pub(crate) fn round(&self) -> u64 {
        self.round.load(Ordering::Acquire)
    }

    /// A commit asked for a restart. `map` is the pool map of this client after it, or
    /// `None` when libdaos did not give it. Then it can be a new one.
    pub(crate) fn sent_back(&self, map: Option<&[u64]>) {
        self.sent_back_at(map, Instant::now());
    }

    pub(crate) fn sent_back_at(&self, map: Option<&[u64]>, now: Instant) {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        let since = match seen.since {
            Some(since) if map.is_some() && map == seen.map.as_deref() => since,
            _ => {
                *seen = Seen {
                    map: map.map(<[u64]>::to_vec),
                    since: Some(now),
                    next: Duration::ZERO,
                };
                now
            }
        };
        let age = now.saturating_duration_since(since);
        if age >= seen.next {
            // Commits of several threads can come here with the same age, or an earlier one.
            seen.next = age.saturating_mul(2).max(Duration::from_nanos(1));
            self.round.fetch_add(1, Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Ages of the map in milliseconds at which a commit asks for a restart, and the
    /// rounds after each of them.
    fn rounds(l: &Layouts, map: Option<&[u64]>, start: Instant, ages: &[u64]) -> Vec<u64> {
        let after = |age: &u64| {
            l.sent_back_at(map, start + Duration::from_millis(*age));
            l.round()
        };
        ages.iter().map(after).collect()
    }

    /// Each new map begins a round. With the same one they become rare.
    #[test]
    fn a_round_begins_with_another_map_and_then_at_twice_the_age() {
        let l = Layouts::default();
        assert_eq!(l.round(), 0);
        let t = Instant::now();
        let ages = [0, 1, 1, 2, 3, 4, 7, 9, 17, 18, 1000, 1999, 2000];
        let want = [1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 7, 7, 8];
        assert_eq!(rounds(&l, Some(&[1, 7]), t, &ages), want);
        // Another map, and the first one again.
        let t = t + Duration::from_secs(3);
        assert_eq!(
            rounds(&l, Some(&[1, 8]), t, &[0, 5, 6, 10]),
            [9, 10, 10, 11]
        );
        assert_eq!(rounds(&l, Some(&[1, 7]), t, &[11]), [12]);
        // One that is not known can be another one each time.
        assert_eq!(rounds(&l, None, t, &[11, 11, 11]), [13, 14, 15]);
        assert_eq!(rounds(&l, Some(&[1, 7]), t, &[11]), [16]);
    }

    /// Commits that end at the same time begin one round, also when the later one comes here
    /// first.
    #[test]
    fn commits_at_the_same_time_begin_one_round() {
        let l = Layouts::default();
        let t = Instant::now() + Duration::from_secs(1);
        for ago in [0, 0, 5, 1, 0] {
            l.sent_back_at(Some(&[1]), t - Duration::from_millis(ago));
            assert_eq!(l.round(), 1, "{ago}");
        }
        l.sent_back_at(Some(&[1]), t + Duration::from_nanos(1));
        assert_eq!(l.round(), 2);
    }

    /// A hundred thousand restarts in a row, one each microsecond, begin few rounds.
    #[test]
    fn many_restarts_begin_few_rounds() {
        let l = Layouts::default();
        let t = Instant::now();
        for n in 0..100_000 {
            l.sent_back_at(Some(&[1]), t + Duration::from_micros(n));
        }
        assert_eq!(l.round(), 18);
    }
}
