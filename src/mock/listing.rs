// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! What a listing keeps in its `daos_anchor_t`.
//!
//! `da_buf` has the number of the keys returned so far and the place of the
//! last of them, see [`place`]: as in DAOS, a listing goes on behind that
//! key, also when it or keys before it have been removed. `da_sub_anchors` is
//! what it is in libdaos: 0, or the memory the library attached for a listing
//! that asks several shards of an
//! erasure-code object. Here it is a token. It is set at the start of a
//! list call, before anything can fail in the servers' answer, stays over
//! failed calls, and is cleared by the call that reaches the end of the
//! listing or the end of one group of the object.

use std::ffi::c_int;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::sys::{self, daos_anchor_t, DAOS_ANCHOR_TYPE_EOF};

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

/// The number of the keys that the listing has returned.
fn returned(anchor: &daos_anchor_t) -> usize {
    word(anchor, 0) as usize
}

fn word(anchor: &daos_anchor_t, i: usize) -> u64 {
    let mut at = [0u8; 8];
    at.copy_from_slice(&anchor.da_buf[i * 8..][..8]);
    u64::from_le_bytes(at)
}

/// Bytes of a key that the anchor has room for, next to the number of the
/// keys returned, the length of the last one and its hash, 8 bytes each.
const HEAD: usize = sys::DAOS_ANCHOR_BUF_MAX - 24;

fn hash(key: &[u8]) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    key.hash(&mut h);
    h.finish()
}

/// Where a key is in a listing: keys are listed in the order of their first
/// [`HEAD`] bytes, and longer ones with the same head in the order of their
/// hashes. The anchor has room for the place of every key, so it tells what
/// comes next also when the key itself is gone.
fn place(key: &[u8]) -> (&[u8], Option<u64>) {
    match key.get(..HEAD) {
        Some(head) if key.len() > HEAD => (head, Some(hash(key))),
        _ => (key, None),
    }
}

/// Put `last` into the anchor as the last of `returned` keys.
fn set_last(anchor: &mut daos_anchor_t, returned: usize, last: &[u8]) {
    let words = [returned as u64, last.len() as u64, hash(last)];
    for (i, v) in words.iter().enumerate() {
        anchor.da_buf[i * 8..][..8].copy_from_slice(&v.to_le_bytes());
    }
    let head = last.len().min(HEAD);
    anchor.da_buf[24..][..head].copy_from_slice(&last[..head]);
}

/// `keys`, which are sorted, in the order of a listing.
fn in_order<'k>(keys: impl Iterator<Item = &'k Vec<u8>>) -> Vec<&'k Vec<u8>> {
    let mut keys: Vec<_> = keys.collect();
    if keys.iter().any(|k| k.len() > HEAD) {
        keys.sort_by_cached_key(|k| place(k));
    }
    keys
}

/// How many of `keys`, which are in the order of a listing, it has passed.
fn passed(anchor: &daos_anchor_t, keys: &[&Vec<u8>]) -> usize {
    if returned(anchor) == 0 {
        return 0;
    }
    let len = word(anchor, 1) as usize;
    let last = (
        &anchor.da_buf[24..][..len.min(HEAD)],
        (len > HEAD).then(|| word(anchor, 2)),
    );
    keys.partition_point(|k| place(k) <= last)
}

/// The key of `keys`, which are sorted, that the listing returns next.
pub(super) fn next_key<'k>(
    anchor: &daos_anchor_t,
    keys: impl Iterator<Item = &'k Vec<u8>>,
) -> Option<&'k Vec<u8>> {
    let keys = in_order(keys);
    keys.get(passed(anchor, &keys)).copied()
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
            if returned(anchor) == 0 {
                return w.fail_first.take();
            }
        }
        None
    }

    /// The next keys of `keys` (all keys that there are now, sorted): at
    /// most `max`, in `cap` bytes, and none of a later group. Moves the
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
        max: usize,
        cap: usize,
    ) -> Result<Vec<&'k [u8]>, u64> {
        let attached = anchor.da_sub_anchors != 0;
        let start = returned(anchor);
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
        let in_group = match self.group_keys() {
            Some(n) if attached => n - start % n,
            _ => usize::MAX,
        };
        let keys = in_order(keys);
        let mut rest = keys[passed(anchor, &keys)..].iter().copied().peekable();
        let mut page: Vec<&[u8]> = Vec::new();
        let mut used = 0;
        while page.len() < max.min(in_group) {
            let Some(&key) = rest.peek() else { break };
            let end = used + key.len();
            if end > cap || (attached && end == cap) {
                if page.is_empty() {
                    return Err(key.len() as u64);
                }
                break;
            }
            page.push(key);
            used = end;
            rest.next();
        }
        if let Some(last) = page.last() {
            set_last(anchor, start + page.len(), last);
        }
        let ended = rest.peek().is_none();
        if ended {
            anchor.da_type = DAOS_ANCHOR_TYPE_EOF;
        }
        if attached && (ended || page.len() == in_group) {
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

#[cfg(all(test, feature = "mock"))]
mod tests {
    use super::*;

    fn next(l: &Listings, a: &mut daos_anchor_t, keys: &[Vec<u8>], max: usize) -> Vec<Vec<u8>> {
        let page = l.page(a, keys.iter(), max, 1 << 20).unwrap();
        page.into_iter().map(<[u8]>::to_vec).collect()
    }

    /// Keys that go or come between two calls do not move the listing, also
    /// when the last one returned goes and those before it stay.
    #[test]
    fn a_listing_goes_on_behind_its_last_key() {
        let short = |i: u8| vec![b'k', i];
        let long = |i: u8| [vec![b'k'; HEAD], vec![i]].concat();
        for key in [&short as &dyn Fn(u8) -> Vec<u8>, &long] {
            let l = Listings::default();
            let all: Vec<_> = (1..=7).map(key).collect();
            let order = next(&l, &mut daos_anchor_t::new(), &all, 9);
            let without = |gone: &[Vec<u8>]| -> Vec<Vec<u8>> {
                let stay = all.iter().filter(|k| !gone.contains(k));
                stay.cloned().collect()
            };
            assert_eq!(without(&order), Vec::<Vec<u8>>::new());

            let mut a = daos_anchor_t::new();
            assert_eq!(next(&l, &mut a, &without(&order[..1]), 2), order[1..3]);
            assert_eq!(next(&l, &mut a, &without(&order[2..3]), 1), order[3..4]);
            assert_eq!(next(&l, &mut a, &all, 1), order[4..5]);
            assert_eq!(a.da_type, 0);
            assert_eq!(next(&l, &mut a, &without(&order[..5]), 9), order[5..]);
            assert_eq!(a.da_type, DAOS_ANCHOR_TYPE_EOF);
        }
    }

    /// A key that is as long as the head comes before the longer ones.
    #[test]
    fn keys_around_the_length_of_the_head() {
        let l = Listings::default();
        let keys: Vec<_> = (HEAD - 1..HEAD + 2).map(|n| vec![b'k'; n]).collect();
        let mut a = daos_anchor_t::new();
        for i in 0..keys.len() {
            assert_eq!(next(&l, &mut a, &keys, 1), keys[i..=i]);
        }
        assert_eq!(a.da_type, DAOS_ANCHOR_TYPE_EOF);
    }
}
