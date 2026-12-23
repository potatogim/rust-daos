// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! What a listing keeps in its `daos_anchor_t`.
//!
//! The position, the index of the next key, is in the first 8 bytes of
//! `da_buf`. `da_sub_anchors` is what it is in libdaos: 0, or the memory
//! the library attached for a listing that asks several shards of an
//! erasure-code object. Here it is a token. It is set at the start of a
//! list call, before anything can fail in the servers' answer, stays over
//! failed calls, and is cleared by the call that reaches the end of the
//! listing or the end of one group of the object.

use std::ffi::c_int;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::sys::{daos_anchor_t, DAOS_ANCHOR_TYPE_EOF};

/// The tokens of the unfinished listings of one backend.
#[derive(Default)]
pub(super) struct Listings {
    last: AtomicU64,
    #[cfg(all(test, feature = "mock"))]
    pub(super) watched: std::sync::Mutex<Watched>,
}

/// What the unit tests read and set.
#[cfg(all(test, feature = "mock"))]
#[derive(Default)]
pub(super) struct Watched {
    /// Tokens not cleared.
    pub(super) attached: std::collections::BTreeSet<u64>,
    /// Akey listings of erasure-code objects attach too.
    pub(super) ec_akeys: bool,
    /// Keys of one group.
    pub(super) group_keys: Option<usize>,
    /// Groups without a key before the first key of every listing.
    pub(super) empty_groups: u16,
    /// List calls return no key and move nothing.
    pub(super) stalled: bool,
    /// The result of the next call that starts a listing and attaches.
    pub(super) fail_first: Option<c_int>,
    /// List calls that named a transaction.
    pub(super) in_transaction: u64,
}

pub(super) fn position(anchor: &daos_anchor_t) -> usize {
    let mut at = [0u8; 8];
    at.copy_from_slice(&anchor.da_buf[..8]);
    u64::from_le_bytes(at) as usize
}

impl Listings {
    /// The start of one list call. `attaches`: the listing asks several
    /// shards. `Some` is the injected result of the call, returned with the
    /// memory attached.
    pub(super) fn begin(&self, anchor: &mut daos_anchor_t, attaches: bool) -> Option<c_int> {
        if !attaches || anchor.da_sub_anchors != 0 {
            return None;
        }
        let token = self.last.fetch_add(1, Ordering::Relaxed) + 1;
        anchor.da_sub_anchors = token;
        #[cfg(all(test, feature = "mock"))]
        {
            let mut w = self.watched.lock().unwrap();
            w.attached.insert(token);
            if position(anchor) == 0 {
                return w.fail_first.take();
            }
        }
        None
    }

    /// The next keys of `keys` (all `total` keys of the listing, in order):
    /// at most `max`, in `cap` bytes, and none of a later group. Moves the
    /// anchor past them. `Err` is the length of a first key that does not
    /// fit; the anchor stays where it was.
    ///
    /// With memory attached the client copies the keys itself, and takes a
    /// key that ends exactly at the end of the buffer for one that does not
    /// fit.
    pub(super) fn page<'k>(
        &self,
        anchor: &mut daos_anchor_t,
        keys: impl Iterator<Item = &'k Vec<u8>>,
        total: usize,
        max: usize,
        cap: usize,
    ) -> Result<Vec<&'k [u8]>, u64> {
        let attached = anchor.da_sub_anchors != 0;
        let start = position(anchor);
        #[cfg(all(test, feature = "mock"))]
        if self.watched.lock().unwrap().stalled {
            return Ok(Vec::new());
        }
        if start == 0 && anchor.da_shard < self.empty_groups() {
            // As libdaos ends a group: no key, not the end, and the anchor
            // at a shard of the next group.
            anchor.da_shard += 1;
            if attached {
                self.clear(anchor);
            }
            return Ok(Vec::new());
        }
        let group_end = match self.group_keys() {
            Some(n) if attached => (start / n + 1) * n,
            _ => total,
        };
        let mut page: Vec<&[u8]> = Vec::new();
        let mut used = 0;
        for key in keys
            .skip(start)
            .take(max.min(group_end.saturating_sub(start)))
        {
            let end = used + key.len();
            if end > cap || (attached && end == cap) {
                if page.is_empty() {
                    return Err(key.len() as u64);
                }
                break;
            }
            page.push(key);
            used = end;
        }
        let next = start + page.len();
        anchor.da_buf[..8].copy_from_slice(&(next as u64).to_le_bytes());
        if next >= total {
            anchor.da_type = DAOS_ANCHOR_TYPE_EOF;
        }
        if attached && (next >= total || next == group_end) {
            self.clear(anchor);
        }
        Ok(page)
    }

    fn clear(&self, anchor: &mut daos_anchor_t) {
        #[cfg(all(test, feature = "mock"))]
        self.watched
            .lock()
            .unwrap()
            .attached
            .remove(&anchor.da_sub_anchors);
        anchor.da_sub_anchors = 0;
    }

    /// Keys of one group, when a test set it.
    fn group_keys(&self) -> Option<usize> {
        #[cfg(all(test, feature = "mock"))]
        {
            self.watched.lock().unwrap().group_keys
        }
        #[cfg(not(all(test, feature = "mock")))]
        {
            None
        }
    }

    /// Groups without a key before the first key, when a test set them.
    fn empty_groups(&self) -> u16 {
        #[cfg(all(test, feature = "mock"))]
        {
            self.watched.lock().unwrap().empty_groups
        }
        #[cfg(not(all(test, feature = "mock")))]
        {
            0
        }
    }

    /// True when an akey listing of an erasure-code object asks several
    /// shards: with a full group it asks one parity shard.
    pub(super) fn akeys_attach(&self) -> bool {
        #[cfg(all(test, feature = "mock"))]
        {
            self.watched.lock().unwrap().ec_akeys
        }
        #[cfg(not(all(test, feature = "mock")))]
        {
            false
        }
    }

    /// Count a list call made with transaction handle `th` (0: none).
    pub(super) fn note_transaction(&self, th: u64) {
        #[cfg(all(test, feature = "mock"))]
        if th != 0 {
            self.watched.lock().unwrap().in_transaction += 1;
        }
        #[cfg(not(all(test, feature = "mock")))]
        let _ = th;
    }
}
