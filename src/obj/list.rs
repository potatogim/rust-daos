// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Key enumeration: [`KeyIter`] and [`TxKeyIter`].
//!
//! Each refill is one `daos_obj_list_dkey` (or `_akey`, or `daos_kv_list`)
//! call with an anchor owned by the iterator. The order of keys is
//! unspecified (for classes with several groups the client lists group after
//! group, so even integer keys are not sorted): do not paginate by "last key
//! seen" and do not stop a prefix scan at the first key that does not match;
//! collect and sort when order matters. `query_key` finds the largest or
//! smallest integer key.
//!
//! For an object of an erasure-code class libdaos attaches memory to the
//! anchor and frees it when the listing reaches its end, or the end of one
//! group of an object with several. No public call frees it earlier, so the
//! drop of an iterator, and `finish`, continue the listing without returning
//! keys until nothing is attached. Which listings of such objects are
//! offered is in [`check_listing`].
//!
//! An iterator inside a transaction borrows it and cannot leave its thread:
//!
//! ```compile_fail,E0277
//! fn send<T: Send>(_: T) {}
//! fn f(c: &daos::Container, o: &daos::obj::Object) {
//!     let tx = c.tx(daos::tx::TxMode::ReadOnly).unwrap();
//!     send(o.dkeys_in(&tx).unwrap());
//! }
//! ```
//!
//! ```compile_fail,E0505
//! fn f(c: &daos::Container, o: &daos::obj::Object) {
//!     let tx = c.tx(daos::tx::TxMode::ReadOnly).unwrap();
//!     let it = o.dkeys_in(&tx).unwrap();
//!     tx.close().unwrap();
//!     drop(it);
//! }
//! ```

use std::sync::Arc;

use super::handle::ObjInner;
use super::key::OwnedKey;
use crate::drain::{self, Budget, Listing};
use crate::error::{Error, Result};
use crate::fork::Stamp;
use crate::gate::Pass;
use crate::stats::Gauges;
use crate::sys::{
    d_iov_t, d_sg_list_t, daos_anchor_t, daos_handle_t, daos_key_desc_t, DAOS_TX_NONE,
};
use crate::tx::{self, Tx};

/// Default keys per refill.
pub const DEFAULT_BATCH_KEYS: u32 = 128;
/// Default key buffer per refill.
pub const DEFAULT_BATCH_BYTES: usize = 64 << 10;
/// Default limit of the key buffer when a key does not fit.
pub const DEFAULT_MAX_KEY_BUFFER: usize = 16 << 20;
/// Consecutive `DER_KEY2BIG` results without progress before giving up.
const MAX_KEY2BIG_ROUNDS: u32 = 8;
/// Consecutive empty refills in one group of the object before giving up.
const MAX_EMPTY_ROUNDS: u32 = 64;
const KEY2BIG: i32 = -2012;
const DER_IO: i32 = -2001;

/// What a cursor lists.
pub(crate) enum ListKind {
    Dkeys,
    Akeys(OwnedKey),
    KvKeys,
}

impl ListKind {
    fn op(&self) -> &'static str {
        match self {
            ListKind::Dkeys => "daos_obj_list_dkey",
            ListKind::Akeys(_) => "daos_obj_list_akey",
            ListKind::KvKeys => "daos_kv_list",
        }
    }
}

/// Whether the keys of `kind` of this object can be listed. Always for an
/// object without an erasure code. For one with it, on the DAOS releases
/// where the crate offers that, and for the key types that libdaos merges
/// from several shards as the servers list them. The type of `Kv` objects is
/// checked like that of dkeys, which their keys are.
fn check_listing(obj: &ObjInner, kind: &ListKind) -> Result<()> {
    if !obj.oid.is_erasure_coded() {
        return Ok(());
    }
    if !obj.cont.backend.line().offers_ec_listing() {
        return Err(Error::Unsupported {
            what: "key enumeration of objects of an erasure-code class on this DAOS release",
        });
    }
    let akeys = matches!(kind, ListKind::Akeys(_));
    match obj.oid.object_type() {
        Some(ty) if ty.ec_listing_merges(akeys) => Ok(()),
        _ => Err(Error::Unsupported {
            what: "enumeration of keys of this type on objects of an erasure-code class",
        }),
    }
}

/// The native list call for `kind` of `obj`, whose gate `_pass` holds.
/// `one`: ask for one key only. Returns the raw rc and the number of keys.
#[allow(clippy::too_many_arguments)]
fn list(
    obj: &ObjInner,
    _pass: &Pass<'_>,
    kind: &ListKind,
    th: daos_handle_t,
    kds: &mut [daos_key_desc_t],
    buf: &mut [u8],
    anchor: &mut daos_anchor_t,
    one: bool,
) -> (i32, u32) {
    // No more keys than bytes. For many keys of an erasure-code object libdaos
    // gives each shard a part of the buffer, and ends the process when a
    // buffer of a few bytes makes that part empty.
    let mut nr = if one {
        1
    } else {
        kds.len().min(buf.len()) as u32
    };
    let mut iov = d_iov_t {
        iov_buf: buf.as_mut_ptr().cast(),
        iov_buf_len: buf.len(),
        iov_len: buf.len(),
    };
    let mut sgl = d_sg_list_t {
        sg_nr: 1,
        sg_nr_out: 0,
        sg_iovs: &mut iov,
    };
    let backend = obj.cont.backend.as_ref();
    // SAFETY: live handle (gate held); nr, kds, sgl and the buffer describe
    // memory of the calling cursor, alive for the blocking call; the anchor
    // is owned by the cursor and used for one enumeration only; ev NULL.
    let rc = unsafe {
        match kind {
            ListKind::Dkeys => backend.daos_obj_list_dkey(
                obj.oh,
                th,
                &mut nr,
                kds.as_mut_ptr(),
                &mut sgl,
                anchor,
                std::ptr::null_mut(),
            ),
            ListKind::Akeys(dkey) => {
                let mut d = dkey.iov();
                backend.daos_obj_list_akey(
                    obj.oh,
                    th,
                    &mut d,
                    &mut nr,
                    kds.as_mut_ptr(),
                    &mut sgl,
                    anchor,
                    std::ptr::null_mut(),
                )
            }
            ListKind::KvKeys => backend.daos_kv_list(
                obj.oh,
                th,
                &mut nr,
                kds.as_mut_ptr(),
                &mut sgl,
                anchor,
                std::ptr::null_mut(),
            ),
        }
    };
    (rc, nr)
}

/// Refill logic shared by the iterator types.
pub(crate) struct Cursor {
    obj: Arc<ObjInner>,
    kind: ListKind,
    anchor: Box<daos_anchor_t>,
    kds: Vec<daos_key_desc_t>,
    buf: Vec<u8>,
    pub(crate) max_key_buffer: usize,
    /// Byte ranges of the keys of the current batch in `buf`.
    batch: Vec<(usize, usize)>,
    /// Batch sizes set after the iteration started, applied at the next
    /// refill (the current batch still points into `buf`).
    pending_batch: Option<(u32, usize)>,
    next: usize,
    /// The anchor reached the end of the listing.
    ended: bool,
    /// An error was returned; the iterator yields nothing from now on.
    failed: bool,
}

impl Cursor {
    /// The cursor of a listing that the public API makes.
    pub(crate) fn open(obj: Arc<ObjInner>, kind: ListKind) -> Result<Cursor> {
        obj.cont.stamp.check()?;
        check_listing(&obj, &kind)?;
        Cursor::new(obj, kind)
    }

    /// A cursor over any object, without the check of [`Cursor::open`].
    pub(crate) fn new(obj: Arc<ObjInner>, kind: ListKind) -> Result<Cursor> {
        obj.cont.stamp.check()?;
        Ok(Cursor {
            obj,
            kind,
            anchor: Box::new(daos_anchor_t::new()),
            kds: vec![daos_key_desc_t::default(); DEFAULT_BATCH_KEYS as usize],
            buf: vec![0; DEFAULT_BATCH_BYTES],
            max_key_buffer: DEFAULT_MAX_KEY_BUFFER,
            batch: Vec::new(),
            pending_batch: None,
            next: 0,
            ended: false,
            failed: false,
        })
    }

    /// New batch sizes. They take effect at the next refill, so keys of a
    /// batch already fetched are still returned from the buffer they are in.
    pub(crate) fn set_batch(&mut self, keys: u32, bytes: usize) {
        self.pending_batch = Some((keys.max(1), bytes.max(1)));
    }

    fn apply_batch(&mut self) {
        if let Some((keys, bytes)) = self.pending_batch.take() {
            self.kds = vec![daos_key_desc_t::default(); keys as usize];
            self.buf = vec![0; bytes];
        }
    }

    /// One list call. Returns the raw rc and the number of keys.
    fn call(&mut self, th: daos_handle_t, one: bool) -> Result<(i32, u32)> {
        let pass = self.obj.enter()?;
        Ok(list(
            &self.obj,
            &pass,
            &self.kind,
            th,
            &mut self.kds,
            &mut self.buf,
            &mut self.anchor,
            one,
        ))
    }

    /// A larger buffer after `DER_KEY2BIG`, up to the limit. At the limit
    /// `one` is set for a listing that asks several shards: asked for one key,
    /// libdaos does not divide the buffer between them. `rounds` counts these
    /// results since the last progress.
    fn grow(&mut self, rounds: &mut u32, one: &mut bool) -> Result<()> {
        let op = self.kind.op();
        *rounds += 1;
        if *rounds > MAX_KEY2BIG_ROUNDS {
            return Err(self.obj.cont.noted(Error::daos(op, KEY2BIG)));
        }
        // The reported size is a hint only; the new capacity is larger than
        // the old one, and than the hint where the limit allows it.
        let needed = self.kds[0].kd_key_len;
        let (len, limit) = (self.buf.len() as u64, self.max_key_buffer as u64);
        let several_shards = self.anchor.da_sub_anchors != 0;
        if needed <= limit.max(len) {
            let cap = len.max(needed).saturating_mul(2).min(limit);
            if cap > len {
                self.buf = vec![0; cap as usize];
                return Ok(());
            }
            if !*one && several_shards {
                *one = true;
                return Ok(());
            }
        }
        // The client merges the keys of several shards itself, and does not
        // take one that fills the buffer exactly.
        Err(Error::BufferTooSmall {
            op,
            needed: needed.saturating_add(several_shards.into()).max(len + 1),
        })
    }

    /// Refill until a batch with at least one key arrives or the end is
    /// reached. Returns false at the end.
    fn refill(&mut self, tx: Option<&Tx<'_>>) -> Result<bool> {
        self.batch.clear();
        self.next = 0;
        self.apply_batch();
        if self.ended || self.failed {
            return Ok(false);
        }
        let th = tx::th(tx, &self.obj.cont, false)?;
        let op = self.kind.op();
        let mut key2big = 0;
        let mut one = false;
        let mut empty = 0;
        // libdaos lists one group of the object after another. A group
        // without a key ends in an empty batch with the anchor at a shard of
        // the next group, which is progress; the numbers only rise, so an
        // object of any number of groups comes to an end here.
        let mut shard = self.anchor.da_shard;
        loop {
            let (rc, nr) = self.call(th, one)?;
            tx::read(tx, &self.obj, rc);
            if rc == KEY2BIG {
                self.grow(&mut key2big, &mut one)?;
                continue;
            }
            if rc != 0 {
                return Err(self.obj.cont.noted(Error::daos(op, rc)));
            }
            let nr = (nr as usize).min(self.kds.len());
            let mut off = 0usize;
            for kd in &self.kds[..nr] {
                let len = usize::try_from(kd.kd_key_len).unwrap_or(usize::MAX);
                let end = off.checked_add(len).filter(|e| *e <= self.buf.len());
                match end {
                    Some(end) => {
                        self.batch.push((off, end));
                        off = end;
                    }
                    None => return Err(Error::daos(op, DER_IO)),
                }
            }
            if self.anchor.is_eof() {
                self.ended = true;
            }
            if !self.batch.is_empty() {
                return Ok(true);
            }
            if self.ended {
                return Ok(false);
            }
            if self.anchor.da_shard > shard {
                shard = self.anchor.da_shard;
                empty = 0;
                continue;
            }
            empty += 1;
            if empty >= MAX_EMPTY_ROUNDS {
                return Err(Error::daos(op, DER_IO));
            }
        }
    }

    pub(crate) fn next_key(&mut self, tx: Option<&Tx<'_>>) -> Option<Result<Vec<u8>>> {
        if self.next >= self.batch.len() {
            match self.refill(tx) {
                Ok(true) => {}
                Ok(false) => return None,
                Err(e) => {
                    self.failed = true;
                    return Some(Err(e));
                }
            }
        }
        let (a, b) = self.batch[self.next];
        self.next += 1;
        Some(Ok(self.buf[a..b].to_vec()))
    }

    pub(crate) fn next_batch(&mut self, tx: Option<&Tx<'_>>) -> Result<Option<KeyBatch<'_>>> {
        // Keys of a partly consumed batch are returned first.
        if self.next >= self.batch.len() {
            match self.refill(tx) {
                Ok(true) => {}
                Ok(false) => return Ok(None),
                Err(e) => {
                    self.failed = true;
                    return Err(e);
                }
            }
        }
        let start = self.next;
        self.next = self.batch.len();
        Ok(Some(KeyBatch {
            buf: &self.buf,
            ranges: &self.batch[start..],
            pos: 0,
        }))
    }

    /// `finish(self)` of the iterator types.
    pub(crate) fn finish(mut self) -> Result<()> {
        drain::finish(&mut self)
    }
}

impl Listing for Cursor {
    fn stamp(&self) -> Stamp {
        self.obj.cont.stamp
    }

    fn gauges(&self) -> &Gauges {
        &self.obj.cont.gauges
    }

    fn holds_memory(&self) -> bool {
        !self.ended && self.anchor.da_sub_anchors != 0
    }

    fn forget_memory(&mut self) {
        self.anchor.da_sub_anchors = 0;
    }

    /// Outside a transaction also for a listing in one: the keys are thrown
    /// away, and the calls would add reads to the transaction or make it
    /// need a restart. With the batch sizes in use: libdaos keeps buffers of
    /// that size for every shard, and larger ones would be larger memory to
    /// leave behind.
    fn run_out(&mut self, budget: &mut Budget) -> Result<()> {
        let op = self.kind.op();
        let mut key2big = 0;
        let mut one = false;
        let mut empty = 0;
        while self.holds_memory() && budget.take() {
            let pass = self.obj.enter()?;
            if budget.expired() {
                return Ok(());
            }
            let (rc, nr) = list(
                &self.obj,
                &pass,
                &self.kind,
                DAOS_TX_NONE,
                &mut self.kds,
                &mut self.buf,
                &mut self.anchor,
                one,
            );
            drop(pass);
            if rc == KEY2BIG {
                self.grow(&mut key2big, &mut one)?;
                continue;
            }
            if rc != 0 {
                return Err(self.obj.cont.noted(Error::daos(op, rc)));
            }
            key2big = 0;
            one = false;
            self.ended = self.anchor.is_eof();
            if nr > 0 {
                empty = 0;
                continue;
            }
            empty += 1;
            if empty >= MAX_EMPTY_ROUNDS && self.holds_memory() {
                return Err(Error::daos(op, DER_IO));
            }
        }
        Ok(())
    }
}

impl Drop for Cursor {
    fn drop(&mut self) {
        drain::on_drop(self);
    }
}

/// The keys of one refill, borrowed from the iterator's buffer.
#[derive(Debug)]
pub struct KeyBatch<'a> {
    buf: &'a [u8],
    ranges: &'a [(usize, usize)],
    pos: usize,
}

impl<'a> Iterator for KeyBatch<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<&'a [u8]> {
        let (a, b) = *self.ranges.get(self.pos)?;
        self.pos += 1;
        Some(&self.buf[a..b])
    }
}

impl KeyBatch<'_> {
    /// Keys left in this batch.
    pub fn remaining(&self) -> usize {
        self.ranges.len() - self.pos
    }
}

/// Iterator over keys without a transaction: owns its object handle, so it
/// is `'static` and `Send`. See the [module docs](crate::obj).
///
/// ```no_run
/// # fn f(obj: &daos::Object) -> daos::Result<()> {
/// let mut keys = obj.dkeys()?;
/// let first = keys.next().transpose()?;
/// println!("{first:?}");
/// keys.finish()?; // the rest of the listing is not wanted
/// # Ok(()) }
/// ```
///
/// Dropping the iterator before its end while libdaos keeps memory for it
/// continues the listing for at most 64 calls, starting no call after 2
/// seconds; a call that has started is not interrupted, so the drop is
/// bounded in calls, not in time. Memory still attached after that, or when
/// the container is closed, stays allocated until the process exits and is
/// counted in [`Stats::enumerations_leaked`](crate::Stats::enumerations_leaked).
/// In a fork child the drop makes no call. Use `finish` to run the cleanup
/// to completion.
pub struct KeyIter {
    pub(crate) cur: Cursor,
}

/// Iterator over keys inside a transaction: borrows it, so it stays on the
/// transaction's thread and cannot outlive it.
///
/// Dropping the iterator before its end while libdaos keeps memory for it
/// continues the listing for at most 64 calls, starting no call after 2
/// seconds; a call that has started is not interrupted, so the drop is
/// bounded in calls, not in time. Memory still attached after that, or when
/// the container is closed, stays allocated until the process exits and is
/// counted in [`Stats::enumerations_leaked`](crate::Stats::enumerations_leaked).
/// In a fork child the drop makes no call. Use `finish` to run the cleanup
/// to completion.
/// The calls of the drop are made outside the transaction.
pub struct TxKeyIter<'tx> {
    pub(crate) cur: Cursor,
    pub(crate) tx: &'tx Tx<'tx>,
}

macro_rules! iter_common {
    ($t:ty) => {
        impl $t {
            /// Keys and buffer bytes per refill (defaults 128 and 64 KiB).
            /// Set after the iteration started, the sizes apply from the
            /// next refill on.
            ///
            /// On an object of class `SX` with 100,000 keys, 512 keys and
            /// 256 KiB listed 1.6 times as many keys per second as the
            /// defaults; 1,024 keys and 1 MiB were no faster than that.
            pub fn batch_size(mut self, keys: u32, bytes: usize) -> Self {
                self.cur.set_batch(keys, bytes);
                self
            }

            /// Limit of the key buffer when a key does not fit (default
            /// 16 MiB); beyond it the iteration ends with
            /// [`Error::BufferTooSmall`].
            pub fn max_key_buffer(mut self, bytes: usize) -> Self {
                self.cur.max_key_buffer = bytes;
                self
            }

            /// Stop this listing and let libdaos free what it keeps for it.
            ///
            /// A listing of an erasure-code object can make libdaos keep
            /// memory attached to the listing position until the listing
            /// reaches its end, or the end of one group of an object with
            /// several groups. This call continues the listing without
            /// returning keys until no such memory is left, with no limit on
            /// the number of calls. When none is attached it returns at once.
            /// If an error leaves memory attached, the listing is counted in
            /// [`Stats::enumerations_leaked`](crate::Stats::enumerations_leaked).
            /// The calls are made outside any transaction.
            pub fn finish(self) -> Result<()> {
                self.cur.finish()
            }
        }
    };
}

iter_common!(KeyIter);
iter_common!(TxKeyIter<'_>);

impl KeyIter {
    /// Visit the keys of the next refill without allocating per key.
    /// `Ok(None)` at the end.
    pub fn next_batch(&mut self) -> Result<Option<KeyBatch<'_>>> {
        self.cur.next_batch(None)
    }
}

impl TxKeyIter<'_> {
    /// Visit the keys of the next refill without allocating per key.
    /// `Ok(None)` at the end.
    pub fn next_batch(&mut self) -> Result<Option<KeyBatch<'_>>> {
        let tx = self.tx;
        self.cur.next_batch(Some(tx))
    }
}

impl Iterator for KeyIter {
    type Item = Result<Vec<u8>>;

    fn next(&mut self) -> Option<Self::Item> {
        self.cur.next_key(None)
    }
}

impl Iterator for TxKeyIter<'_> {
    type Item = Result<Vec<u8>>;

    fn next(&mut self) -> Option<Self::Item> {
        let tx = self.tx;
        self.cur.next_key(Some(tx))
    }
}

impl std::fmt::Debug for KeyIter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyIter")
            .field("oid", &self.cur.obj.oid)
            .finish()
    }
}

impl std::fmt::Debug for TxKeyIter<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TxKeyIter")
            .field("oid", &self.cur.obj.oid)
            .finish()
    }
}

#[cfg(all(test, feature = "mock"))]
mod tests {
    use super::*;
    use crate::cont::{Container, ContainerOptions};
    use crate::fork::testing::{fork_child, wait_child};
    use crate::gate::testing;
    use crate::mock::MemDfs;
    use crate::obj::{ClassHints, Key, Object, ObjectClass, ObjectType, OpenMode};
    use crate::sys::Line;
    use crate::tx::TxMode;
    use std::time::{Duration, Instant};

    /// Keys of a listing that 64 calls after the first do not end, and the
    /// keys per call. Miri needs too long for the larger figures.
    const MANY: usize = if cfg!(miri) { 600 } else { 9000 };
    const BATCH: u32 = if cfg!(miri) { 8 } else { DEFAULT_BATCH_KEYS };
    const T: Duration = Duration::from_secs(5);

    struct Fixture {
        mem: Arc<MemDfs>,
        cont: Container,
        obj: Object,
    }

    /// An object of `class` with `n` dkeys.
    fn fixture(class: ObjectClass, n: usize) -> Fixture {
        let mem = Arc::new(MemDfs::new());
        let cont = Container::open_mock(mem.clone(), &ContainerOptions::new("pool", "c")).unwrap();
        let obj = object(&cont, ObjectType::MultiHashed, class);
        for i in 0..n {
            obj.put_single(None, format!("key-{i:05}").as_bytes(), b"a", b"v")
                .unwrap();
        }
        Fixture { mem, cont, obj }
    }

    fn object(cont: &Container, ty: ObjectType, class: ObjectClass) -> Object {
        let oid = cont
            .oid_allocator()
            .next(ty, class, ClassHints::default())
            .unwrap();
        cont.object(oid, OpenMode::ReadWrite).unwrap()
    }

    impl Fixture {
        /// A listing of the dkeys, below the check of the class.
        fn cursor(&self) -> Cursor {
            Cursor::new(self.obj.inner.clone(), ListKind::Dkeys).unwrap()
        }

        fn keys(&self) -> KeyIter {
            KeyIter { cur: self.cursor() }.batch_size(BATCH, DEFAULT_BATCH_BYTES)
        }

        /// The same with one batch read.
        fn started(&self) -> KeyIter {
            let mut it = self.keys();
            let batch = it.next_batch().unwrap().unwrap();
            assert_eq!(batch.count(), BATCH as usize);
            it
        }

        fn calls(&self) -> u64 {
            self.mem.calls("daos_obj_list_dkey")
        }

        fn leaked(&self) -> u64 {
            self.mem.stats().enumerations_leaked
        }

        /// Tokens left and leaks counted.
        fn left(&self) -> (usize, u64) {
            (self.mem.attached_listings(), self.leaked())
        }
    }

    #[test]
    fn dropped_listing_runs_to_the_end_when_attached() {
        let f = fixture(ObjectClass::EC_2P1G1, 1000);
        let mut it = f.keys().batch_size(128, DEFAULT_BATCH_BYTES);
        assert_eq!(it.next_batch().unwrap().unwrap().count(), 128);
        assert_eq!((f.calls(), f.left()), (1, (1, 0)));
        drop(it);
        assert_eq!((f.calls(), f.left()), (1 + 7, (0, 0)));
        // Read to its end, a listing leaves nothing to a drop.
        assert_eq!(f.keys().map(Result::unwrap).count(), 1000);
        assert_eq!(f.left(), (0, 0));
        let calls = f.calls();
        drop(f.keys());
        assert_eq!((f.calls(), f.left()), (calls, (0, 0)));
    }

    #[test]
    fn dropped_listing_makes_no_call_when_not_attached() {
        let f = fixture(ObjectClass::RP_2G1, 1000);
        drop(f.started());
        assert_eq!((f.calls(), f.left()), (1, (0, 0)));
    }

    #[test]
    fn drain_stops_after_64_calls_and_counts_one_leak() {
        let f = fixture(ObjectClass::EC_2P1G1, MANY);
        drop(f.started());
        assert_eq!((f.calls(), f.left()), (1 + 64, (1, 1)));
    }

    #[test]
    fn drain_stops_when_the_attachment_clears() {
        let f = fixture(ObjectClass::EC_2P1G1, 1000);
        f.mem.set_ec_group_keys(Some(500));
        let mut it = f.keys().batch_size(128, DEFAULT_BATCH_BYTES);
        assert_eq!(it.next_batch().unwrap().unwrap().count(), 128);
        drop(it);
        assert_eq!((f.calls(), f.left()), (1 + 3, (0, 0)));
    }

    #[test]
    fn drain_counts_key2big_retries_as_calls() {
        let f = fixture(ObjectClass::EC_2P1G1, MANY);
        let it = f.started();
        f.mem.inject_key2big(3, None);
        drop(it);
        assert_eq!((f.calls(), f.left()), (1 + 64, (1, 1)));
    }

    #[test]
    #[cfg_attr(miri, ignore = "the deadline is longer there")]
    fn drain_starts_no_call_after_the_deadline() {
        let f = fixture(ObjectClass::EC_2P1G1, MANY);
        let it = f.started();
        f.mem
            .latency("daos_obj_list_dkey", Duration::from_millis(100));
        let start = Instant::now();
        drop(it);
        assert!(start.elapsed() >= Duration::from_secs(2));
        let drained = f.calls() - 1;
        assert!((1..=21).contains(&drained), "{drained} calls");
        assert_eq!(f.left(), (1, 1));
    }

    #[test]
    fn drain_that_waited_for_the_gate_too_long_makes_no_call() {
        let f = fixture(ObjectClass::EC_2P1G1, 300);
        // The time runs out between the first check of it and the gate.
        let late = || {
            testing::set("BeforeSharedLock", None, |_| {
                testing::set_clock(Some(Instant::now() + Duration::from_secs(3600)));
            });
        };
        let (dropped, finished) = (f.started(), f.started());
        assert_eq!((f.calls(), f.left()), (2, (2, 0)));
        late();
        drop(dropped);
        assert_eq!((f.calls(), f.left()), (2, (2, 1)));
        // finish has no limit.
        testing::clear();
        late();
        finished.finish().unwrap();
        testing::clear();
        assert!(f.calls() > 2);
        assert_eq!(f.left(), (1, 1));
    }

    #[test]
    fn failed_first_call_that_attached_is_drained() {
        let f = fixture(ObjectClass::EC_2P1G1, 1000);
        // A failed request, then a key said to be larger than the limit of
        // the buffer.
        for too_big in [false, true] {
            if too_big {
                f.mem.inject_key2big(1, Some(1 << 40));
            } else {
                f.mem.fail_first_list_attached(DER_IO);
            }
            let mut it = f.keys().batch_size(128, DEFAULT_BATCH_BYTES);
            match it.next() {
                Some(Err(Error::BufferTooSmall { .. })) if too_big => {}
                Some(Err(Error::Daos { code, .. })) if !too_big => {
                    assert_eq!(code.value(), -DER_IO)
                }
                other => panic!("{other:?}"),
            }
            assert!(it.next().is_none());
            assert_eq!(f.left(), (1, 0));
            drop(it);
            assert_eq!(f.left(), (0, 0));
        }
    }

    #[test]
    fn failing_drain_call_counts_one_leak() {
        let f = fixture(ObjectClass::EC_2P1G1, 1000);
        let it = f.started();
        f.mem.fail_next("daos_obj_list_dkey", DER_IO);
        drop(it);
        assert_eq!((f.calls(), f.left()), (1 + 1, (1, 1)));
    }

    #[test]
    fn finish_runs_until_the_memory_is_freed() {
        let f = fixture(ObjectClass::EC_2P1G1, MANY);
        let it = f.started();
        assert_eq!(f.left(), (1, 0));
        it.finish().unwrap();
        assert!(f.calls() > 1 + 64, "{} calls", f.calls());
        assert_eq!(f.left(), (0, 0));
        // Nothing attached: not started, at the end, a replicated object.
        let calls = f.calls();
        f.keys().finish().unwrap();
        assert_eq!(f.calls(), calls);
        let mut it = f.keys().batch_size(MANY as u32, 1 << 20);
        while it.next_batch().unwrap().is_some() {}
        let calls = f.calls();
        it.finish().unwrap();
        assert_eq!((f.calls(), f.left()), (calls, (0, 0)));
        let f = fixture(ObjectClass::RP_2G1, 1000);
        f.started().finish().unwrap();
        assert_eq!((f.calls(), f.left()), (1, (0, 0)));
    }

    #[test]
    fn failed_finish_counts_once_and_drop_makes_no_call() {
        let f = fixture(ObjectClass::EC_2P1G1, 1000);
        let it = f.started();
        f.mem.fail_next("daos_obj_list_dkey", DER_IO);
        let e = it.finish().unwrap_err();
        assert!(
            matches!(
                e,
                Error::Daos {
                    op: "daos_obj_list_dkey",
                    ..
                }
            ),
            "{e:?}"
        );
        assert_eq!((f.calls(), f.left()), (1 + 1, (1, 1)));
    }

    #[test]
    fn transaction_listing_drains_outside_the_transaction() {
        let f = fixture(ObjectClass::EC_2P1G1, 1000);
        for finish in [false, true] {
            let (calls, inside) = (f.calls(), f.mem.list_calls_in_transaction());
            let mut tx = f.cont.tx(TxMode::ReadWrite).unwrap();
            let mut it = TxKeyIter {
                cur: f.cursor(),
                tx: &tx,
            };
            assert_eq!(it.next_batch().unwrap().unwrap().count(), 128);
            assert_eq!(f.left(), (1, 0));
            if finish {
                it.finish().unwrap();
            } else {
                drop(it);
            }
            assert_eq!(f.mem.list_calls_in_transaction() - inside, 1);
            assert_eq!(f.calls() - calls, 1 + 7);
            assert_eq!(f.left(), (0, 0));
            f.obj.put_single(Some(&tx), b"new", b"a", b"v").unwrap();
            tx.commit().unwrap();
            f.obj.punch_dkeys(None, &[b"new"]).unwrap();
        }
    }

    #[test]
    fn closed_container_counts_a_leak_without_a_call() {
        let f = fixture(ObjectClass::EC_2P1G1, 1000);
        let (dropped, finished) = (f.started(), f.started());
        let Fixture { mem, cont, obj } = f;
        cont.close(T).unwrap();
        let calls = mem.calls("daos_obj_list_dkey");
        drop(dropped);
        assert_eq!(mem.stats().enumerations_leaked, 1);
        assert!(matches!(finished.finish(), Err(Error::Closed)));
        assert_eq!(mem.stats().enumerations_leaked, 2);
        assert_eq!(mem.calls("daos_obj_list_dkey"), calls);
        drop(obj);
    }

    #[test]
    fn drop_during_a_panic_counts_without_a_call() {
        let f = fixture(ObjectClass::EC_2P1G1, 1000);
        let it = f.started();
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _it = it;
            // Unwinds as a panic does, without its message.
            std::panic::resume_unwind(Box::new(()));
        }));
        assert!(r.is_err());
        assert_eq!((f.calls(), f.left()), (1, (1, 1)));
    }

    #[test]
    fn akey_listing_attaches_only_when_the_group_is_degraded() {
        let f = fixture(ObjectClass::EC_2P1G1, 0);
        for i in 0..300 {
            f.obj
                .put_single(None, b"d", format!("a{i:03}").as_bytes(), b"v")
                .unwrap();
        }
        let calls = || f.mem.calls("daos_obj_list_akey");
        for (degraded, drained) in [(false, 0), (true, 2)] {
            f.mem.set_ec_akey_listing_attaches(degraded);
            let dkey = Key::new(b"d", false).unwrap().to_owned_key();
            let cur = Cursor::new(f.obj.inner.clone(), ListKind::Akeys(dkey)).unwrap();
            let mut it = KeyIter { cur };
            let before = calls();
            assert_eq!(it.next_batch().unwrap().unwrap().count(), 128);
            assert_eq!(f.left(), (usize::from(degraded), 0));
            drop(it);
            assert_eq!(calls() - before, 1 + drained);
            assert_eq!(f.left(), (0, 0));
        }
    }

    #[test]
    fn groups_without_keys_are_passed() {
        for class in [ObjectClass::EC_2P1G1, ObjectClass::SX] {
            for n in [0, 3] {
                let f = fixture(class, n);
                f.mem.set_empty_groups(200);
                let got: Result<Vec<_>> = f.keys().collect();
                assert_eq!(got.unwrap().len(), n);
                assert_eq!((f.calls(), f.left()), (201, (0, 0)));
            }
        }
    }

    #[test]
    fn whole_buffer_limit_is_used() {
        let (ec5, ec3) = (ObjectClass::EC_4P1G1, ObjectClass::EC_2P1G1);
        // Class, key length, batch size, limit; the last one needs a request
        // for one key.
        for (class, len, batch, limit) in [
            (ObjectClass::RP_2G1, 100, (4, 16), 100),
            (ec3, 64, (4, 64), 96),
            (ec5, 100, (128, 128), 192),
            (ec5, 100, (128, 128), 128),
        ] {
            let f = fixture(class, 0);
            for i in 0..5 {
                let key = vec![b'a' + i; len];
                f.obj.put_single(None, &key, b"a", b"v").unwrap();
            }
            let keys = || {
                let it = f.keys().batch_size(batch.0, batch.1);
                it.max_key_buffer(limit)
            };
            let got: Result<Vec<_>> = keys().collect();
            assert_eq!(got.unwrap().len(), 5, "{class:?} {limit}");
            for finish in [false, true] {
                let mut it = keys();
                assert_eq!(it.next().unwrap().unwrap().len(), len);
                if finish {
                    it.finish().unwrap();
                } else {
                    drop(it);
                }
                assert_eq!(f.left(), (0, 0), "{class:?} {limit}");
            }
        }
    }

    #[test]
    fn key_over_the_buffer_limit_names_a_size_that_is_enough() {
        for (class, enough) in [(ObjectClass::RP_2G1, 100), (ObjectClass::EC_4P1G1, 101)] {
            let f = fixture(class, 0);
            f.obj.put_single(None, &[b'x'; 100], b"a", b"v").unwrap();
            let first = |limit| {
                let it = f.keys().batch_size(128, 16);
                it.max_key_buffer(limit).next().unwrap()
            };
            for limit in [16, 99, enough - 1] {
                match first(limit) {
                    Err(Error::BufferTooSmall { needed, .. }) => {
                        assert_eq!(needed, enough as u64, "{class:?} {limit}")
                    }
                    other => panic!("{class:?} {limit}: {other:?}"),
                }
            }
            assert_eq!(first(enough).unwrap().len(), 100);
        }
        // Akeys of an erasure-code object come from one shard, or from
        // several when its group has lost one.
        let f = fixture(ObjectClass::EC_2P1G1, 0);
        f.obj.put_single(None, b"d", &[b'x'; 100], b"v").unwrap();
        for (degraded, enough) in [(false, 100), (true, 101)] {
            f.mem.set_ec_akey_listing_attaches(degraded);
            let first = |limit| {
                let dkey = Key::new(b"d", false).unwrap().to_owned_key();
                let cur = Cursor::new(f.obj.inner.clone(), ListKind::Akeys(dkey)).unwrap();
                let it = KeyIter { cur }.batch_size(4, 16);
                it.max_key_buffer(limit).next().unwrap()
            };
            match first(99) {
                Err(Error::BufferTooSmall { needed, .. }) => assert_eq!(needed, enough),
                other => panic!("{other:?}"),
            }
            assert_eq!(first(enough as usize).unwrap().len(), 100);
        }
    }

    #[test]
    fn listing_without_progress_fails_after_64_calls() {
        let io = |r: Result<()>| match r {
            Err(Error::Daos { code, .. }) => assert_eq!(code.value(), -DER_IO),
            other => panic!("{other:?}"),
        };
        for (class, attached) in [(ObjectClass::EC_2P1G1, 1), (ObjectClass::SX, 0)] {
            let f = fixture(class, 1000);
            f.mem.set_empty_groups(3);
            // The groups passed first do not count.
            let mut it = f.keys();
            it.next().unwrap().unwrap();
            assert_eq!(f.calls(), 4);
            f.mem.stall_listings(true);
            let rest: Result<Vec<_>> = it.by_ref().collect();
            io(rest.map(drop));
            assert_eq!((f.calls(), f.left()), (4 + 64, (attached, 0)));
            // Nor does finish go on for ever.
            let done = it.finish();
            if attached == 1 {
                io(done);
                assert_eq!((f.calls(), f.left()), (4 + 128, (1, 1)));
            } else {
                done.unwrap();
                assert_eq!(f.calls(), 4 + 64);
            }
        }
    }

    #[test]
    fn ec_listing_refused_on_other_lines() {
        let f = fixture(ObjectClass::EC_2P1G1, 1);
        f.mem.set_line(Line::Other);
        let kv = object(&f.cont, ObjectType::KvHashed, ObjectClass::EC_2P1G1).id();
        let kv = f.cont.kv(kv, OpenMode::ReadWrite).unwrap();
        let tx = f.cont.tx(TxMode::ReadOnly).unwrap();
        let refused = [
            f.obj.dkeys().err(),
            f.obj.akeys(b"key-00000").err(),
            f.obj.dkeys_in(&tx).err(),
            f.obj.akeys_in(&tx, b"key-00000").err(),
            kv.keys().err(),
            kv.keys_in(&tx).err(),
        ];
        for (i, e) in refused.into_iter().enumerate() {
            match e {
                Some(Error::Unsupported { what }) => {
                    assert!(what.ends_with("on this DAOS release"), "{i}: {what}")
                }
                other => panic!("{i}: {other:?}"),
            }
        }
        for op in ["daos_obj_list_dkey", "daos_obj_list_akey", "daos_kv_list"] {
            assert_eq!(f.mem.calls(op), 0);
        }
        // Other classes are listed on every line.
        let plain = object(&f.cont, ObjectType::DkeyLexical, ObjectClass::RP_2G1);
        assert_eq!(plain.dkeys().unwrap().count(), 0);
    }

    #[test]
    fn fork_child_makes_no_call_for_an_attached_listing() {
        let f = fixture(ObjectClass::EC_2P1G1, 1000);
        let mut its = Some((f.started(), f.started()));
        let calls = f.calls();
        let child = fork_child(|| {
            let (dropped, finished) = its.take().unwrap();
            drop(dropped);
            if !matches!(finished.finish(), Err(Error::Forked { .. })) {
                return 1;
            }
            if f.calls() != calls {
                return 2;
            }
            if f.left() != (2, 0) {
                return 3;
            }
            0
        });
        assert_eq!(wait_child(child, Duration::from_secs(30)), 0);
        let (dropped, finished) = its.take().unwrap();
        drop(dropped);
        finished.finish().unwrap();
        assert_eq!(f.left(), (0, 0));
    }
}
