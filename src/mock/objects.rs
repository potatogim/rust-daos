// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! The object side of the in-memory backend: objects, key-value objects,
//! arrays, transactions and snapshots.
//!
//! Model: per container a map from object id to dkeys, akeys and values
//! (single values, or records by index). Transactions keep their changes and
//! make them at the commit, over what other writers stored meanwhile. The
//! commit asks for a restart when a key that a conditional fetch of the
//! transaction looked for came or went; any other conflict is simulated with
//! fault injection on `daos_tx_commit`. A
//! snapshot is a copy of the container's objects. Arrays keep cells by index;
//! byte arrays zero holes and fill the read counters, other arrays leave
//! holes untouched and write garbage into the counters, so a crate that
//! interprets them fails a test.

#![allow(clippy::too_many_arguments)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::{c_char, c_int, CStr};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;

use super::daos::{DaosInner, DER_EXIST, DER_INVAL, DER_NONEXIST, DER_NO_HDL, DER_NO_PERM};
use super::listing::{self, Listings};
use crate::obj::ObjectId;
use crate::sys::{
    self, d_iov_t, d_sg_list_t, daos_anchor_t, daos_array_iod_t, daos_handle_t, daos_iod_t,
    daos_key_desc_t, daos_obj_id_t, daos_recx_t,
};

pub(super) const DER_KEY2BIG: c_int = 2012;
pub(super) const DER_REC2BIG: c_int = 2013;
const OBJ_BASE: u64 = 0x3000_0000_0000;
const TX_BASE: u64 = 0x4000_0000_0000;
/// Counter value written into the counters of ordinary arrays.
pub(super) const GARBAGE: u64 = 0xDEAD_BEEF_DEAD_BEEF;

#[derive(Clone, Debug)]
pub(super) enum Value {
    Single(Vec<u8>),
    Records(u64, BTreeMap<u64, Vec<u8>>),
}

#[derive(Clone, Debug, Default)]
pub(super) struct ObjData {
    pub(super) dkeys: BTreeMap<Vec<u8>, BTreeMap<Vec<u8>, Value>>,
    /// (cell size, chunk size) of an array made by daos_array_create.
    pub(super) array_meta: Option<(u64, u64)>,
    /// Cells of an array (cell index -> bytes), and its size in cells.
    pub(super) cells: BTreeMap<u64, Vec<u8>>,
    pub(super) size: u64,
    /// Chunks of an array (index / chunk size) whose dkey a listing shows:
    /// written once and not punched as a whole, also when every cell in
    /// them was punched.
    pub(super) chunks: BTreeSet<u64>,
    pub(super) epoch: u64,
}

impl ObjData {
    /// Whether libdaos takes this read of a byte array as complete without a
    /// look at the size: the highest cell of every fetch from the highest
    /// chunk holds data. A fetch is what follows each other in the list and
    /// lies in one chunk; a range as long as the rest of the chunk, counted
    /// from the start of the range before it, begins a new one.
    fn complete(&self, rgs: &[sys::daos_range_t], chunk: u64) -> bool {
        // The chunk of each fetch and its highest cell.
        let mut fetches: Vec<(u64, u64)> = Vec::new();
        // The chunk of the piece before, and the cells from its start on.
        let mut before = None;
        for r in rgs {
            let (mut idx, mut len) = (r.rg_idx, r.rg_len);
            while len > 0 {
                let (c, rest) = (idx / chunk, chunk - idx % chunk);
                let n = len.min(rest);
                let last = idx + (n - 1);
                let joins =
                    idx == r.rg_idx && before.is_some_and(|(b, cells)| b == c && cells != r.rg_len);
                match fetches.last_mut() {
                    Some(f) if joins => f.1 = f.1.max(last),
                    _ => fetches.push((c, last)),
                }
                before = Some((c, rest));
                len -= n;
                idx = idx.saturating_add(n);
            }
        }
        let top = fetches.iter().map(|f| f.0).max();
        top.is_some_and(|top| {
            fetches
                .iter()
                .filter(|f| f.0 == top)
                .all(|f| self.cells.contains_key(&f.1))
        })
    }
}

pub(super) type Store = HashMap<(u64, u64), ObjData>;

#[derive(Default)]
pub(super) struct ContStore {
    pub(super) objects: Store,
    pub(super) snapshots: BTreeMap<u64, Store>,
    pub(super) next_oid: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum ObjKind {
    Obj,
    Kv,
    Array,
}

pub(super) struct ObjHandle {
    pub(super) coh: u64,
    pub(super) cont: [u8; 16],
    pub(super) oid: (u64, u64),
    pub(super) read_only: bool,
    pub(super) kind: ObjKind,
    pub(super) cell: u64,
    pub(super) chunk: u64,
    layout: Layout,
}

/// The layout of an open object: it is for the pool map after so many changes. The handle
/// has it, and each transaction with a request of this handle, also when the handle was
/// closed meanwhile.
type Layout = Arc<AtomicU32>;

/// What a commit needs to know of the pool map and the layouts.
#[derive(Default)]
struct Requests {
    /// The pool map at the first request.
    map: Option<u32>,
    reads: Vec<Layout>,
    writes: Vec<Layout>,
}

/// libdaos transaction states (`obj_tx.c`), as far as the mock needs them.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum TxStatus {
    Open,
    Committed,
    Aborted,
    /// After `DER_TX_RESTART`: only restart or close.
    Failed,
}

const DER_ALREADY: c_int = 1008;
const DER_NOMEM: c_int = 1009;
const DER_TX_RESTART: c_int = 2025;

/// A change to an object. It returns 0, or the error with which the servers
/// refuse it, and then has changed nothing.
type Change = Box<dyn Fn(&mut ObjData) -> c_int + Send>;

/// What a transaction wrote to one object.
pub(super) struct Staged {
    /// The object as it was at the first write, with the changes.
    copy: ObjData,
    /// The epoch the object had then.
    base: Option<u64>,
    changes: Vec<Change>,
    /// The error of the first change that was refused, or 0. The commit fails
    /// with it.
    refused: c_int,
}

/// A key that a conditional fetch looks for.
pub(super) struct Look {
    oid: (u64, u64),
    dkey: Vec<u8>,
    akey: Vec<u8>,
    /// Whether the condition is on the dkey, and not on the akey.
    on_dkey: bool,
    /// The kind of value that is asked for (`DAOS_IOD_*`).
    kind: u32,
}

impl Look {
    /// Whether the key is in `o`. An akey with a value of the other kind is not
    /// found, nor is a dkey that has one value and holds the other kind.
    ///
    /// On an object of an erasure-code class a request for records goes to one
    /// data shard. It is taken here for one without the key, and then a shard
    /// is asked that looks for the akey too, but not at the kind of its value.
    fn finds(&self, o: Option<&ObjData>) -> bool {
        let Some(akeys) = o.and_then(|o| o.dkeys.get(&self.dkey)) else {
            return false;
        };
        let of_kind = |v: &Value| match v {
            Value::Single(_) => self.kind == sys::DAOS_IOD_SINGLE,
            Value::Records(..) => self.kind == sys::DAOS_IOD_ARRAY,
        };
        let ec = crate::obj::ObjectId::new(self.oid.0, self.oid.1).is_erasure_coded();
        match (one_value(self.oid), ec && self.kind == sys::DAOS_IOD_ARRAY) {
            (true, _) => akeys.values().any(of_kind),
            (_, true) => akeys.contains_key(&self.akey),
            _ if self.on_dkey => true,
            _ => akeys.get(&self.akey).is_some_and(of_kind),
        }
    }
}

pub(super) struct TxHandle {
    pub(super) cont: [u8; 16],
    /// The container handle it was opened with.
    pub(super) coh: u64,
    pub(super) status: TxStatus,
    pub(super) read_only: bool,
    pub(super) snapshot: Option<u64>,
    /// What this transaction wrote, by object.
    pub(super) writes: HashMap<(u64, u64), Staged>,
    /// What its conditional fetches looked for, and whether it was there.
    pub(super) looks: Vec<(Look, bool)>,
    pub(super) epoch: u64,
    requests: Requests,
}

/// Object-side state, kept inside `DaosInner`.
#[derive(Default)]
pub(super) struct Objects {
    pub(super) conts: HashMap<[u8; 16], ContStore>,
    pub(super) handles: HashMap<u64, ObjHandle>,
    pub(super) txs: HashMap<u64, TxHandle>,
    pub(super) epoch: u64,
    /// Bytes copied into callers' buffers and stored from them by the
    /// object, key-value and array calls.
    pub(super) bytes_read: AtomicU64,
    pub(super) bytes_written: AtomicU64,
    /// Pending partial failures of the array data calls, by "is a write":
    /// the bytes to handle and the result.
    pub(super) partial: HashMap<bool, (u64, c_int)>,
    /// Remaining forced KEY2BIG results of list calls, and the size to
    /// report (`None`: the buffer's own capacity, an exact fit).
    pub(super) key2big: (u32, Option<u64>),
    /// The last `daos_obj_update` that named an object and a dkey.
    #[cfg(all(test, feature = "mock"))]
    pub(super) last_update: Option<Update>,
}

/// The arguments of a `daos_obj_update` (of several akeys the first).
#[cfg(all(test, feature = "mock"))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Update {
    pub(crate) oid: crate::obj::ObjectId,
    pub(crate) flags: u64,
    pub(crate) dkey: Vec<u8>,
    pub(crate) iod_type: sys::daos_iod_type_t,
    pub(crate) iod_size: u64,
    /// First index and count of each range.
    pub(crate) recxs: Vec<(u64, u64)>,
}

/// Where an array data call finds its pending partial failure.
pub(super) enum Partial {
    /// In the shared state, taken by the call once its checks passed: a
    /// blocking call.
    Shared,
    /// Taken from the shared state when the call was submitted: a call
    /// with an event, whose body and checks run at completion. A failed
    /// check drops it.
    #[cfg_attr(not(feature = "eq"), allow(dead_code))]
    Taken(Option<(u64, c_int)>),
}

impl Partial {
    fn take(self, objs: &mut Objects, write: bool) -> Option<(u64, c_int)> {
        match self {
            Partial::Shared => objs.partial.remove(&write),
            Partial::Taken(p) => p,
        }
    }
}

fn otype(oid: (u64, u64)) -> u32 {
    (oid.1 >> 56) as u32
}

fn dkey_int(oid: (u64, u64)) -> bool {
    matches!(otype(oid), 2 | 4 | 9 | 11 | 12 | 13)
}

fn akey_int(oid: (u64, u64)) -> bool {
    matches!(otype(oid), 3 | 4)
}

/// The types that have one value for a dkey, a listing shows its akey as "0".
fn one_value(oid: (u64, u64)) -> bool {
    matches!(otype(oid), 8..=13)
}

/// Whether a listing shows the value of a dkey: the servers look for records on
/// the array types and for a single value on the key-value types.
fn listed(oid: (u64, u64), akeys: &BTreeMap<Vec<u8>, Value>) -> bool {
    let array = matches!(otype(oid), 11..=13);
    let of_type = |v: &Value| matches!(v, Value::Records(..)) == array;
    !one_value(oid) || akeys.values().all(of_type)
}

/// The name under which a value is kept.
fn kept_akey(oid: (u64, u64), akey: Vec<u8>) -> Vec<u8> {
    match one_value(oid) {
        true => b"0".to_vec(),
        false => akey,
    }
}

/// Bytes of a key iov. Integer keys must be 8 bytes at an aligned address.
unsafe fn key_bytes(iov: *const d_iov_t, int: bool) -> Result<Vec<u8>, c_int> {
    if iov.is_null() {
        return Err(-DER_INVAL);
    }
    // SAFETY: an iov from the caller.
    let iov = unsafe { &*iov };
    if iov.iov_buf.is_null() || iov.iov_len == 0 || iov.iov_len > iov.iov_buf_len {
        return Err(-DER_INVAL);
    }
    if int {
        if iov.iov_len != 8 {
            return Err(-DER_INVAL);
        }
        // libdaos reads *(uint64_t *)iov_buf: insist on alignment.
        assert_eq!(
            iov.iov_buf as usize % 8,
            0,
            "integer key passed at an unaligned address"
        );
    }
    // SAFETY: iov_len readable bytes.
    Ok(unsafe { std::slice::from_raw_parts(iov.iov_buf as *const u8, iov.iov_len) }.to_vec())
}

fn le_u64(k: &[u8]) -> u64 {
    u64::from_ne_bytes(k.try_into().unwrap_or([0; 8]))
}

impl DaosInner {
    fn obj_handle(&self, oh: daos_handle_t) -> Result<&ObjHandle, c_int> {
        let h = self.objs.handles.get(&oh.cookie).ok_or(-DER_NO_HDL)?;
        // An object of a container handle the servers forgot.
        if !self.cont_live(h.coh) {
            return Err(-DER_NO_HDL);
        }
        Ok(h)
    }

    /// Check a transaction handle for an object handle; returns
    /// (is_tx, read_only, snapshot).
    fn tx_check(
        &self,
        th: daos_handle_t,
        h_cont: [u8; 16],
    ) -> Result<Option<(bool, Option<u64>)>, c_int> {
        if th.cookie == 0 {
            return Ok(None);
        }
        let t = self.objs.txs.get(&th.cookie).ok_or(-DER_NO_HDL)?;
        if t.cont != h_cont {
            return Err(-DER_INVAL);
        }
        // libdaos refuses I/O in a transaction that is not open.
        if t.status != TxStatus::Open {
            return Err(-DER_NO_PERM);
        }
        Ok(Some((t.read_only, t.snapshot)))
    }

    /// The object as a read sees it, also in a transaction: the snapshot of
    /// a snapshot transaction, else the committed object. As in DAOS, a
    /// transaction does not read back the changes staged in it; those
    /// reach the object at the commit.
    fn read_view(&self, th: daos_handle_t, cont: [u8; 16], oid: (u64, u64)) -> Option<&ObjData> {
        let store = self.objs.conts.get(&cont)?;
        match self.objs.txs.get(&th.cookie).and_then(|t| t.snapshot) {
            Some(e) => store.snapshots.get(&e)?.get(&oid),
            None => store.objects.get(&oid),
        }
    }

    /// Change an object: in the transaction, or for good.
    fn change(
        &mut self,
        th: daos_handle_t,
        cont: [u8; 16],
        oid: (u64, u64),
        f: impl Fn(&mut ObjData) + Send + 'static,
    ) {
        self.try_change(th, cont, oid, move |o| {
            f(o);
            0
        });
    }

    /// [`change`](Self::change) with one that can be refused: at once, or in a
    /// transaction at its commit.
    fn try_change(
        &mut self,
        th: daos_handle_t,
        cont: [u8; 16],
        oid: (u64, u64),
        f: impl Fn(&mut ObjData) -> c_int + Send + 'static,
    ) -> c_int {
        self.objs.epoch += 1;
        let epoch = self.objs.epoch;
        let objects = &mut self.objs.conts.entry(cont).or_default().objects;
        if th.cookie == 0 {
            let o = objects.entry(oid).or_default();
            let rc = f(o);
            if rc != 0 {
                return rc;
            }
            o.epoch = epoch;
            return 0;
        }
        let t = self
            .objs
            .txs
            .get_mut(&th.cookie)
            .expect("checked by tx_check");
        let s = t.writes.entry(oid).or_insert_with(|| {
            let current = objects.get(&oid);
            Staged {
                copy: current.cloned().unwrap_or_default(),
                base: current.map(|o| o.epoch),
                changes: Vec::new(),
                refused: 0,
            }
        });
        let rc = f(&mut s.copy);
        if s.refused == 0 {
            s.refused = rc;
        }
        s.copy.epoch = epoch;
        s.changes.push(Box::new(f));
        0
    }

    /// The object as a write in `th` builds on it.
    fn written(&self, th: daos_handle_t, cont: [u8; 16], oid: (u64, u64)) -> Option<&ObjData> {
        let staged = self
            .objs
            .txs
            .get(&th.cookie)
            .and_then(|t| t.writes.get(&oid));
        match staged {
            Some(s) => Some(&s.copy),
            None => self.objs.conts.get(&cont)?.objects.get(&oid),
        }
    }

    /// Look for a key as a conditional fetch does. A transaction keeps the
    /// answer for its commit.
    fn look(&mut self, th: daos_handle_t, cont: [u8; 16], look: Look) -> bool {
        let found = look.finds(self.read_view(th, cont, look.oid));
        if let Some(t) = self.objs.txs.get_mut(&th.cookie) {
            if t.snapshot.is_none() {
                t.looks.push((look, found));
            }
        }
        found
    }

    /// The container of a handle the servers know.
    pub(super) fn cont_uuid(&self, coh: daos_handle_t) -> Result<[u8; 16], c_int> {
        if !self.cont_live(coh.cookie) {
            return Err(-DER_NO_HDL);
        }
        Ok(self.conts.get(&coh.cookie).ok_or(-DER_NO_HDL)?.container)
    }

    /// The local record of a container handle exists.
    pub(super) fn cont_known(&self, coh: daos_handle_t) -> bool {
        self.conts.contains_key(&coh.cookie)
    }

    pub(super) fn obj_open(
        &mut self,
        coh: daos_handle_t,
        oid: daos_obj_id_t,
        mode: u32,
        oh: *mut daos_handle_t,
        kind: ObjKind,
        attr: Option<(u64, u64)>,
    ) -> c_int {
        // A local call, which does not notice that the servers forgot the handle.
        let (cont, cont_ro) = match self.conts.get(&coh.cookie) {
            None => return -DER_NO_HDL,
            Some(c) => (c.container, c.read_only),
        };
        let read_only = mode & sys::DAOS_OO_RW == 0;
        if cont_ro && !read_only {
            return -DER_NO_PERM;
        }
        let key = (oid.lo, oid.hi);
        let (mut cell, mut chunk) = attr.unwrap_or((0, 0));
        if kind == ObjKind::Array && attr.is_none() {
            // This one reads the attributes of the array.
            if !self.cont_live(coh.cookie) {
                return -DER_NO_HDL;
            }
            match self
                .objs
                .conts
                .get(&cont)
                .and_then(|c| c.objects.get(&key))
                .and_then(|o| o.array_meta)
            {
                Some((c, k)) => {
                    cell = c;
                    chunk = k;
                }
                None => return -DER_NONEXIST,
            }
        }
        let cookie = self.cookie(OBJ_BASE);
        self.objs.handles.insert(
            cookie,
            ObjHandle {
                coh: coh.cookie,
                cont,
                oid: key,
                read_only,
                kind,
                cell,
                chunk,
                layout: Arc::new(AtomicU32::new(self.map_changes)),
            },
        );
        if let Some(c) = self.conts.get_mut(&coh.cookie) {
            c.users += 1;
        }
        // SAFETY: out-pointer from the caller.
        unsafe { *oh = daos_handle_t { cookie } };
        0
    }

    pub(super) fn obj_close(&mut self, oh: daos_handle_t, kind: ObjKind) -> c_int {
        match self.objs.handles.get(&oh.cookie) {
            Some(h) if h.kind == kind => {}
            Some(_) => return -DER_INVAL,
            None => return -DER_NO_HDL,
        }
        let h = self.objs.handles.remove(&oh.cookie).expect("checked above");
        if let Some(c) = self.conts.get_mut(&h.coh) {
            c.users -= 1;
        }
        0
    }

    /// Common checks of a data call: handle, transaction, write permission. A call
    /// without a transaction and a read in one bring the layout of the handle up to date.
    fn data_call(
        &mut self,
        oh: daos_handle_t,
        th: daos_handle_t,
        write: bool,
    ) -> Result<([u8; 16], (u64, u64)), c_int> {
        let h = self.obj_handle(oh)?;
        let tx = self.tx_check(th, h.cont)?;
        if write {
            if h.read_only {
                return Err(-DER_NO_PERM);
            }
            if let Some((ro, _)) = tx {
                if ro {
                    return Err(-DER_NO_PERM);
                }
            }
        }
        let (found, layout) = ((h.cont, h.oid), h.layout.clone());
        let now = self.map_changes;
        // The reads of a snapshot are not a part of the transaction in libdaos.
        let tx = self.objs.txs.get_mut(&th.cookie);
        if let Some(t) = tx.filter(|t| t.snapshot.is_none()) {
            let r = &mut t.requests;
            // libdaos compares the map with that of the first request.
            if r.map.is_some_and(|map| map != now) {
                self.tx_commit_failed(th, -DER_TX_RESTART);
                return Err(-DER_TX_RESTART);
            }
            r.map = Some(now);
            if write {
                r.writes.push(layout);
                return Ok(found);
            }
            r.reads.push(layout.clone());
        }
        layout.store(now, Ordering::Relaxed);
        Ok(found)
    }

    /// Whether the commit of `th` asks for a restart because the pool map has changed, or
    /// a layout is not for this map. With reads, another map than that of the first request
    /// is enough, and no handle gets a new layout. Otherwise one does, as in libdaos: that
    /// of the last read, or of the first write when there is no read.
    fn old_layout(&mut self, th: daos_handle_t) -> bool {
        let now = self.map_changes;
        let r = match self.objs.txs.get(&th.cookie) {
            Some(t) if t.status == TxStatus::Open && self.cont_live(t.coh) => &t.requests,
            _ => return false,
        };
        let other_map = r.map.is_some_and(|map| map != now);
        if other_map && !r.reads.is_empty() {
            return true;
        }
        let old = |l: &Layout| l.load(Ordering::Relaxed) != now;
        if !other_map && !r.reads.iter().chain(&r.writes).any(old) {
            return false;
        }
        if let Some(l) = r.reads.last().or(r.writes.first()) {
            l.store(now, Ordering::Relaxed);
        }
        true
    }

    pub(super) unsafe fn obj_update(
        &mut self,
        oh: daos_handle_t,
        th: daos_handle_t,
        flags: u64,
        dkey: *mut d_iov_t,
        nr: u32,
        iods: *mut daos_iod_t,
        sgls: *mut d_sg_list_t,
    ) -> c_int {
        let (cont, oid) = match self.data_call(oh, th, true) {
            Ok(v) => v,
            Err(rc) => return rc,
        };
        // libdaos refuses the punch condition on an update.
        if nr == 0 || iods.is_null() || sgls.is_null() || flags & sys::DAOS_COND_PUNCH != 0 {
            return -DER_INVAL;
        }
        // SAFETY: the caller's descriptors.
        let d = match unsafe { key_bytes(dkey, dkey_int(oid)) } {
            Ok(d) => d,
            Err(rc) => return rc,
        };
        #[cfg(all(test, feature = "mock"))]
        {
            // SAFETY: at least one iod, with its ranges, from the caller.
            let (iod, recxs) = unsafe {
                let iod = &*iods;
                let recxs = if iod.iod_recxs.is_null() {
                    &[][..]
                } else {
                    std::slice::from_raw_parts(iod.iod_recxs, iod.iod_nr as usize)
                };
                (iod, recxs)
            };
            self.objs.last_update = Some(Update {
                oid: crate::obj::ObjectId::new(oid.0, oid.1),
                flags,
                dkey: d.clone(),
                iod_type: iod.iod_type,
                iod_size: iod.iod_size,
                recxs: recxs.iter().map(|r| (r.rx_idx, r.rx_nr)).collect(),
            });
        }
        let aint = matches!(otype(oid), 3 | 4);
        let exists_d = self
            .read_view(th, cont, oid)
            .is_some_and(|o| o.dkeys.contains_key(&d));
        // A dkey with one value: the servers look at its kind first, and refuse the
        // other kind (below).
        // SAFETY: at least one iod from the caller.
        let single = unsafe { (*iods).iod_type } == sys::DAOS_IOD_SINGLE;
        let other = one_value(oid) && self.other_kind(th, cont, oid, &d, single);
        if flags & sys::DAOS_COND_DKEY_INSERT != 0 && exists_d && !other {
            return -DER_EXIST;
        }
        if flags & sys::DAOS_COND_DKEY_UPDATE != 0 && !exists_d {
            return -DER_NONEXIST;
        }
        // Collect first, then apply (all or nothing).
        let mut puts = Vec::new();
        for i in 0..nr as usize {
            // SAFETY: nr iods and sgls from the caller.
            let (iod, sgl) = unsafe { (&*iods.add(i), &*sgls.add(i)) };
            let a = match unsafe { key_bytes(&iod.iod_name, aint) } {
                Ok(a) => a,
                Err(rc) => return rc,
            };
            let a = kept_akey(oid, a);
            let exists_a = self
                .read_view(th, cont, oid)
                .and_then(|o| o.dkeys.get(&d))
                .is_some_and(|m| m.contains_key(&a));
            if flags & sys::DAOS_COND_AKEY_INSERT != 0 && exists_a && !other {
                return -DER_EXIST;
            }
            if flags & sys::DAOS_COND_AKEY_UPDATE != 0 && !exists_a {
                return -DER_NONEXIST;
            }
            let data = match unsafe { sgl_bytes(sgl) } {
                Ok(b) => b,
                Err(rc) => return rc,
            };
            match iod.iod_type {
                sys::DAOS_IOD_SINGLE => {
                    if iod.iod_size as usize != data.len() {
                        return -DER_INVAL;
                    }
                    puts.push((a, None, data));
                }
                sys::DAOS_IOD_ARRAY => {
                    // SAFETY: iod_nr extents from the caller.
                    let recxs = unsafe { recx_list(iod) };
                    let total: u64 = recxs.iter().map(|r| r.rx_nr).sum();
                    if iod.iod_size == 0 || total * iod.iod_size != data.len() as u64 {
                        return -DER_INVAL;
                    }
                    puts.push((a, Some((iod.iod_size, recxs)), data));
                }
                _ => return -DER_INVAL,
            }
        }
        let stored: usize = puts.iter().map(|p| p.2.len()).sum();
        self.objs
            .bytes_written
            .fetch_add(stored as u64, Ordering::Relaxed);
        self.try_change(th, cont, oid, move |o| {
            // The servers refuse an akey that is named twice, one kind of value
            // in the place of the other, and records of another size.
            let there = o.dkeys.get(&d);
            for (i, (a, recs, _)) in puts.iter().enumerate() {
                if puts[..i].iter().any(|(b, ..)| a == b) {
                    return -DER_NO_PERM;
                }
                match (there.and_then(|m| m.get(a)), recs) {
                    (None, _) | (Some(Value::Single(_)), None) => {}
                    (Some(Value::Records(old, _)), Some((new, _))) if old == new => {}
                    (Some(Value::Records(..)), Some(_)) => return -DER_INVAL,
                    _ => return -DER_NO_PERM,
                }
            }
            let akeys = o.dkeys.entry(d.clone()).or_default();
            for (a, recs, data) in &puts {
                let Some((size, recxs)) = recs else {
                    akeys.insert(a.clone(), Value::Single(data.clone()));
                    continue;
                };
                let v = akeys
                    .entry(a.clone())
                    .or_insert_with(|| Value::Records(*size, BTreeMap::new()));
                if let Value::Records(_, m) = v {
                    let mut records = data.chunks_exact(*size as usize);
                    for r in recxs {
                        for (k, record) in (r.rx_idx..r.rx_idx + r.rx_nr).zip(&mut records) {
                            m.insert(k, record.to_vec());
                        }
                    }
                }
            }
            0
        })
    }

    pub(super) unsafe fn obj_fetch(
        &mut self,
        oh: daos_handle_t,
        th: daos_handle_t,
        flags: u64,
        dkey: *mut d_iov_t,
        nr: u32,
        iods: *mut daos_iod_t,
        sgls: *mut d_sg_list_t,
    ) -> c_int {
        let (cont, oid) = match self.data_call(oh, th, false) {
            Ok(v) => v,
            Err(rc) => return rc,
        };
        // libdaos refuses the punch condition on a fetch.
        if nr == 0 || iods.is_null() || flags & sys::DAOS_COND_PUNCH != 0 {
            return -DER_INVAL;
        }
        // SAFETY: the caller's descriptors.
        let d = match unsafe { key_bytes(dkey, dkey_int(oid)) } {
            Ok(d) => d,
            Err(rc) => return rc,
        };
        let aint = matches!(otype(oid), 3 | 4);
        let akeys = self
            .read_view(th, cont, oid)
            .and_then(|o| o.dkeys.get(&d))
            .cloned();
        if flags & sys::DAOS_COND_DKEY_FETCH != 0 {
            // SAFETY: at least one iod from the caller.
            let iod = unsafe { &*iods };
            let name = match unsafe { key_bytes(&iod.iod_name, aint) } {
                Ok(a) => a,
                Err(e) => return e,
            };
            let look = Look {
                oid,
                dkey: d.clone(),
                akey: kept_akey(oid, name),
                on_dkey: true,
                kind: iod.iod_type,
            };
            if !self.look(th, cont, look) {
                return -DER_NONEXIST;
            }
        }
        let mut rc = 0;
        // Bytes are counted as they are copied: a later key of the same
        // call can still fail it.
        for i in 0..nr as usize {
            // SAFETY: nr iods (and sgls when not NULL) from the caller.
            let iod = unsafe { &mut *iods.add(i) };
            let a = match unsafe { key_bytes(&iod.iod_name, aint) } {
                Ok(a) => a,
                Err(e) => return e,
            };
            let a = kept_akey(oid, a);
            if flags & sys::DAOS_COND_AKEY_FETCH != 0 {
                let look = Look {
                    oid,
                    dkey: d.clone(),
                    akey: a.clone(),
                    on_dkey: false,
                    kind: iod.iod_type,
                };
                if !self.look(th, cont, look) {
                    return -DER_NONEXIST;
                }
            }
            let v = akeys.as_ref().and_then(|m| m.get(&a));
            let count = |n: usize| {
                self.objs.bytes_read.fetch_add(n as u64, Ordering::Relaxed);
            };
            match iod.iod_type {
                sys::DAOS_IOD_SINGLE => {
                    let value: &[u8] = match v {
                        Some(Value::Single(b)) => b,
                        _ => &[],
                    };
                    iod.iod_size = value.len() as u64;
                    if !sgls.is_null() && !value.is_empty() {
                        // SAFETY: sgl i from the caller.
                        let sgl = unsafe { &mut *sgls.add(i) };
                        match unsafe { sgl_capacity(sgl) } {
                            Ok(cap) if cap >= value.len() => {
                                count(value.len());
                                unsafe { sgl_write(sgl, value) }
                            }
                            Ok(_) => rc = -DER_REC2BIG,
                            Err(e) => return e,
                        }
                    }
                }
                sys::DAOS_IOD_ARRAY => {
                    // SAFETY: iod_nr extents from the caller.
                    let recxs = unsafe { recx_list(iod) };
                    let (size, m) = match v {
                        Some(Value::Records(s, m)) => (*s, Some(m)),
                        _ => (iod.iod_size, None),
                    };
                    if m.is_none() {
                        iod.iod_size = 0;
                    } else if iod.iod_size != 0 && iod.iod_size != size {
                        return -DER_INVAL;
                    } else {
                        iod.iod_size = size;
                    }
                    if sgls.is_null() || m.is_none() {
                        continue;
                    }
                    let m = m.expect("checked");
                    // SAFETY: sgl i from the caller.
                    let sgl = unsafe { &mut *sgls.add(i) };
                    let mut off = 0usize;
                    for r in recxs {
                        for k in 0..r.rx_nr {
                            if let Some(rec) = m.get(&(r.rx_idx + k)) {
                                // Absent records leave the buffer untouched.
                                count(rec.len());
                                unsafe { sgl_write_at(sgl, off, rec) };
                            }
                            off += size as usize;
                        }
                    }
                }
                _ => return -DER_INVAL,
            }
        }
        rc
    }

    pub(super) unsafe fn obj_punch(
        &mut self,
        oh: daos_handle_t,
        th: daos_handle_t,
        dkeys: Option<&[d_iov_t]>,
        dkey_for_akeys: Option<*mut d_iov_t>,
        akeys: Option<&[d_iov_t]>,
        flags: u64,
    ) -> c_int {
        let (cont, oid) = match self.data_call(oh, th, true) {
            Ok(v) => v,
            Err(rc) => return rc,
        };
        let dint = dkey_int(oid);
        let aint = matches!(otype(oid), 3 | 4);
        let mut dk = Vec::new();
        for k in dkeys.unwrap_or(&[]) {
            match unsafe { key_bytes(k, dint) } {
                Ok(b) => dk.push(b),
                Err(rc) => return rc,
            }
        }
        let parent = match dkey_for_akeys {
            Some(p) => match unsafe { key_bytes(p, dint) } {
                Ok(b) => Some(b),
                Err(rc) => return rc,
            },
            None => None,
        };
        let mut ak = Vec::new();
        for k in akeys.unwrap_or(&[]) {
            match unsafe { key_bytes(k, aint) } {
                Ok(b) => ak.push(b),
                Err(rc) => return rc,
            }
        }
        // Where the servers have no akeys, they punch none.
        if akeys.is_some() && one_value(oid) {
            return self.try_change(th, cont, oid, |_| -DER_INVAL);
        }
        // A conditional punch needs every key to exist. As in libdaos the
        // check reads committed data, never the writes staged in the same
        // transaction; a missing key changes nothing.
        if flags & sys::DAOS_COND_PUNCH != 0 {
            let committed = self.read_view(th, cont, oid);
            let has_dkey = |d: &Vec<u8>| committed.is_some_and(|o| o.dkeys.contains_key(d));
            let missing = match &parent {
                None => !dk.iter().all(has_dkey),
                Some(p) => {
                    let akeys = committed.and_then(|o| o.dkeys.get(p));
                    !ak.iter().all(|a| akeys.is_some_and(|m| m.contains_key(a)))
                }
            };
            if missing {
                return -DER_NONEXIST;
            }
        }
        let whole = dkeys.is_none();
        self.change(th, cont, oid, move |o| match &parent {
            None if whole => {
                o.dkeys.clear();
                o.cells.clear();
                o.chunks.clear();
                o.size = 0;
            }
            Some(p) if whole => {
                if let Some(m) = o.dkeys.get_mut(p) {
                    for a in &ak {
                        m.remove(a);
                    }
                    if m.is_empty() {
                        o.dkeys.remove(p);
                    }
                }
            }
            _ => {
                for d in &dk {
                    o.dkeys.remove(d);
                }
            }
        });
        0
    }

    /// List dkeys (`akeys_of: None`), akeys of a dkey, or KV keys.
    pub(super) unsafe fn obj_list(
        &mut self,
        listings: &Listings,
        oh: daos_handle_t,
        th: daos_handle_t,
        akeys_of: Option<*mut d_iov_t>,
        nr: *mut u32,
        kds: *mut daos_key_desc_t,
        sgl: *mut d_sg_list_t,
        anchor: *mut daos_anchor_t,
    ) -> c_int {
        let (cont, oid) = match self.data_call(oh, th, false) {
            Ok(v) => v,
            Err(rc) => return rc,
        };
        if nr.is_null() || kds.is_null() || sgl.is_null() || anchor.is_null() {
            return -DER_INVAL;
        }
        listings.note_transaction(th.cookie);
        let dkey = match akeys_of {
            None => None,
            // SAFETY: the dkey of the caller.
            Some(d) => match unsafe { key_bytes(d, dkey_int(oid)) } {
                Ok(d) => Some(d),
                Err(rc) => return rc,
            },
        };
        // SAFETY: in/out pointers and buffers from the caller.
        let (nr, anchor, sgl) = unsafe { (&mut *nr, &mut *anchor, &mut *sgl) };
        let cap = match unsafe { sgl_capacity(sgl) } {
            Ok(c) => c,
            Err(rc) => return rc,
        };
        let (lo, hi) = oid;
        let attaches =
            ObjectId::new(lo, hi).is_erasure_coded() && (dkey.is_none() || listings.akeys_attach());
        if let Some(rc) = listings.begin(anchor, attaches) {
            return rc;
        }
        if self.objs.key2big.0 > 0 {
            self.objs.key2big.0 -= 1;
            let report = self.objs.key2big.1.unwrap_or(cap as u64);
            // SAFETY: at least one descriptor.
            unsafe { (*kds).kd_key_len = report };
            *nr = 0;
            return -DER_KEY2BIG;
        }
        let max = *nr as usize;
        let view = self.read_view(th, cont, oid);
        let akeys = dkey.as_ref().and_then(|d| view?.dkeys.get(d));
        let akeys = akeys.filter(|m| listed(oid, m));
        // Of many keys libdaos asks each shard for a part, with a part of
        // the buffer. It ends the process in an assertion when that part has
        // no bytes, and a key that does not fit it is too big.
        let shards = ObjectId::new(lo, hi)
            .geometry()
            .map_or(1, |g| g.shards_per_group as usize);
        if attaches && shards > 2 && max >= shards * 4 {
            let part = (cap / (shards / 2)).next_multiple_of(64);
            assert!(part > 0, "{cap} bytes for {shards} shards");
            let first = match &dkey {
                None => view.and_then(|o| listing::next_key(anchor, o.dkeys.keys())),
                Some(_) => akeys.and_then(|m| listing::next_key(anchor, m.keys())),
            };
            if let Some(key) = first.filter(|k| k.len() > part) {
                // SAFETY: at least one descriptor.
                unsafe { (*kds).kd_key_len = key.len() as u64 };
                *nr = 0;
                return -DER_KEY2BIG;
            }
        }
        let page = match &dkey {
            None => match view.map(|o| &o.dkeys) {
                Some(m) => listings.page(anchor, m.keys(), max, cap),
                None => listings.page(anchor, std::iter::empty(), max, cap),
            },
            Some(_) => match akeys {
                Some(m) => listings.page(anchor, m.keys(), max, cap),
                None => listings.page(anchor, std::iter::empty(), max, cap),
            },
        };
        let page = match page {
            Ok(page) => page,
            Err(len) => {
                // SAFETY: at least one descriptor.
                unsafe { (*kds).kd_key_len = len };
                *nr = 0;
                return -DER_KEY2BIG;
            }
        };
        let mut off = 0usize;
        for (n, k) in page.iter().enumerate() {
            // SAFETY: descriptor n < *nr; the key fits the buffer.
            unsafe {
                (*kds.add(n)).kd_key_len = k.len() as u64;
                sgl_write_at(sgl, off, k);
            }
            off += k.len();
        }
        *nr = page.len() as u32;
        0
    }

    /// `daos_obj_query_key`, answered as libdaos answers a replicated object
    /// that is asked shard by shard.
    ///
    /// Nothing found is success: a dkey that was looked for keeps length
    /// 0, an extent that was asked for stays zero, and no key storage is
    /// written. A found dkey is written with length 8. A given akey is
    /// looked at only when the akey or the extent is queried. An akey that
    /// is looked for under a given dkey is not written back.
    ///
    /// In a transaction the query reads what is committed, or the snapshot
    /// of a snapshot transaction, never the writes staged in it.
    ///
    /// Not modelled: the collective request of a large object (no dkey 0
    /// for a target without a result), the flat dkeys of array and flat KV
    /// types (the akey is always looked at here), and the shards of an
    /// erasure-code object (the whole extent comes back). An akey exists
    /// here only while it holds a value or a record, so the case of an
    /// akey with an extent tree and no visible record does not occur.
    pub(super) unsafe fn obj_query_key(
        &mut self,
        oh: daos_handle_t,
        th: daos_handle_t,
        flags: u64,
        dkey: *mut d_iov_t,
        akey: *mut d_iov_t,
        recx: *mut daos_recx_t,
    ) -> c_int {
        let (cont, oid) = match self.data_call(oh, th, false) {
            Ok(v) => v,
            Err(rc) => return rc,
        };
        let max = flags & sys::DAOS_GET_MAX != 0;
        let (qd, qa, qr) = (
            flags & sys::DAOS_GET_DKEY != 0,
            flags & sys::DAOS_GET_AKEY != 0,
            flags & sys::DAOS_GET_RECX != 0,
        );
        // The checks libdaos makes before it sends anything.
        if dkey.is_null()
            || max == (flags & sys::DAOS_GET_MIN != 0)
            || !(qd || qa || qr)
            || ((qa || qr) && akey.is_null())
            || (qr && recx.is_null())
            || (qd && !dkey_int(oid))
            || (qa && !akey_int(oid))
        {
            return -DER_INVAL;
        }
        // SAFETY: iovs from the caller; a level that is looked for needs
        // room for an integer key.
        let room =
            |iov: *mut d_iov_t| unsafe { !(*iov).iov_buf.is_null() && (*iov).iov_buf_len >= 8 };
        if (qd && !room(dkey)) || (qa && !room(akey)) {
            return -DER_INVAL;
        }
        // Keys that are given are only read.
        let given_dkey = if qd {
            None
        } else {
            // SAFETY: a key iov from the caller.
            match unsafe { key_bytes(dkey, dkey_int(oid)) } {
                Ok(k) => Some(k),
                Err(rc) => return rc,
            }
        };
        let given_akey = if qr && !qa {
            // SAFETY: as above.
            match unsafe { key_bytes(akey, akey_int(oid)) } {
                Ok(k) => Some(k),
                Err(rc) => return rc,
            }
        } else {
            None
        };
        if qr {
            // SAFETY: checked non-null above.
            unsafe { *recx = daos_recx_t::default() };
        }
        if qd {
            // SAFETY: the caller's iov; libdaos sets the length to 0 before
            // it looks for the dkey.
            unsafe { (*dkey).iov_len = 0 };
        }
        let o = self.read_view(th, cont, oid).cloned().unwrap_or_default();
        // The run of consecutive record indices around the extreme one. It
        // joins extents written by separate calls; VOS returns the extent
        // of one stored write.
        let extent = |v: &Value| -> Option<daos_recx_t> {
            let Value::Records(_, m) = v else { return None };
            let (mut lo, mut hi) = if max {
                let top = *m.keys().next_back()?;
                (top, top)
            } else {
                let low = *m.keys().next()?;
                (low, low)
            };
            while lo > 0 && m.contains_key(&(lo - 1)) {
                lo -= 1;
            }
            while hi < u64::MAX && m.contains_key(&(hi + 1)) {
                hi += 1;
            }
            Some(daos_recx_t {
                rx_idx: lo,
                rx_nr: hi - lo + 1,
            })
        };
        // What one dkey answers below the dkey level: the akey that was
        // found (when one is looked for) and the extent (when asked), or
        // `None` when the dkey does not qualify.
        let below = |akeys: &BTreeMap<Vec<u8>, Value>| -> Option<(Option<u64>, daos_recx_t)> {
            let none = daos_recx_t::default();
            if qa {
                let mut ints: Vec<u64> = akeys.keys().map(|k| le_u64(k)).collect();
                ints.sort_unstable();
                let a = if max { *ints.last()? } else { *ints.first()? };
                if !qr {
                    return Some((Some(a), none));
                }
                // Only the extreme akey is tried: one that holds a single
                // value ends the search in this dkey.
                let r = extent(akeys.get(a.to_ne_bytes().as_slice())?)?;
                return Some((Some(a), r));
            }
            if qr {
                let r = extent(akeys.get(given_akey.as_deref()?)?)?;
                return Some((None, r));
            }
            Some((None, none))
        };
        let (found_dkey, found) = match &given_dkey {
            Some(d) => (None, o.dkeys.get(d).and_then(below)),
            None => {
                let mut ints: Vec<u64> = o.dkeys.keys().map(|k| le_u64(k)).collect();
                ints.sort_unstable();
                if max {
                    ints.reverse();
                }
                let mut hit = None;
                for d in ints {
                    let akeys = &o.dkeys[d.to_ne_bytes().as_slice()];
                    if let Some(f) = below(akeys) {
                        hit = Some((d, f));
                        break;
                    }
                }
                match hit {
                    Some((d, f)) => (Some(d), Some(f)),
                    None => (None, None),
                }
            }
        };
        let Some((found_akey, r)) = found else {
            return 0;
        };
        // SAFETY: storage of the levels that were looked for, checked
        // above; an integer key goes to aligned storage.
        unsafe {
            if let Some(d) = found_dkey {
                assert_eq!((*dkey).iov_buf as usize % 8, 0, "unaligned dkey storage");
                *((*dkey).iov_buf as *mut u64) = d;
                (*dkey).iov_len = 8;
                if let Some(a) = found_akey {
                    assert_eq!((*akey).iov_buf as usize % 8, 0, "unaligned akey storage");
                    *((*akey).iov_buf as *mut u64) = a;
                    (*akey).iov_len = 8;
                }
            }
            if qr {
                *recx = r;
            }
        }
        0
    }

    // -- KV ------------------------------------------------------------------

    pub(super) unsafe fn kv_put(
        &mut self,
        oh: daos_handle_t,
        th: daos_handle_t,
        flags: u64,
        key: *const c_char,
        size: u64,
        buf: *const u8,
    ) -> c_int {
        let (cont, oid) = match self.data_call(oh, th, true) {
            Ok(v) => v,
            Err(rc) => return rc,
        };
        if key.is_null() || (size > 0 && buf.is_null()) {
            return -DER_INVAL;
        }
        // SAFETY: NUL-terminated key and `size` bytes from the caller.
        let k = unsafe { CStr::from_ptr(key) }.to_bytes().to_vec();
        let v = unsafe { std::slice::from_raw_parts(buf, size as usize) }.to_vec();
        let exists = self
            .read_view(th, cont, oid)
            .is_some_and(|o| o.dkeys.contains_key(&k));
        // As for an update.
        let other = self.other_kind(th, cont, oid, &k, true);
        if flags & sys::DAOS_COND_KEY_INSERT != 0 && exists && !other {
            return -DER_EXIST;
        }
        self.objs
            .bytes_written
            .fetch_add(v.len() as u64, Ordering::Relaxed);
        self.try_change(th, cont, oid, move |o| {
            let akeys = o.dkeys.entry(k.clone()).or_default();
            // As for an update.
            if let Some(Value::Records(..)) = akeys.get(&b"0"[..]) {
                return -DER_NO_PERM;
            }
            akeys.insert(b"0".to_vec(), Value::Single(v.clone()));
            0
        })
    }

    /// Whether `dkey` holds a value that is not of the kind `single`.
    fn other_kind(
        &self,
        th: daos_handle_t,
        cont: [u8; 16],
        oid: (u64, u64),
        dkey: &[u8],
        single: bool,
    ) -> bool {
        let other = |v: &Value| matches!(v, Value::Single(_)) != single;
        self.read_view(th, cont, oid)
            .and_then(|o| o.dkeys.get(dkey))
            .is_some_and(|akeys| akeys.values().any(other))
    }

    pub(super) unsafe fn kv_get(
        &mut self,
        oh: daos_handle_t,
        th: daos_handle_t,
        flags: u64,
        key: *const c_char,
        size: *mut u64,
        buf: *mut u8,
    ) -> c_int {
        let (cont, oid) = match self.data_call(oh, th, false) {
            Ok(v) => v,
            Err(rc) => return rc,
        };
        if key.is_null() || size.is_null() {
            return -DER_INVAL;
        }
        // SAFETY: from the caller.
        let k = unsafe { CStr::from_ptr(key) }.to_bytes().to_vec();
        let akeys = self
            .read_view(th, cont, oid)
            .and_then(|o| o.dkeys.get(&k))
            .cloned();
        // `DAOS_COND_KEY_GET`.
        if flags & sys::DAOS_COND_DKEY_FETCH != 0 {
            let look = Look {
                oid,
                dkey: k.clone(),
                akey: b"0".to_vec(),
                on_dkey: true,
                kind: sys::DAOS_IOD_SINGLE,
            };
            if !self.look(th, cont, look) {
                return -DER_NONEXIST;
            }
        }
        let v = match akeys.and_then(|mut m| m.remove(&b"0"[..])) {
            Some(Value::Single(v)) => v,
            _ => Vec::new(),
        };
        // SAFETY: in/out size and a buffer of *size bytes.
        unsafe {
            let cap = *size;
            *size = v.len() as u64;
            if buf.is_null() || cap == 0 {
                return 0;
            }
            if (v.len() as u64) > cap {
                return -DER_REC2BIG;
            }
            std::ptr::copy_nonoverlapping(v.as_ptr(), buf, v.len());
        }
        self.objs
            .bytes_read
            .fetch_add(v.len() as u64, Ordering::Relaxed);
        0
    }

    pub(super) unsafe fn kv_remove(
        &mut self,
        oh: daos_handle_t,
        th: daos_handle_t,
        key: *const c_char,
    ) -> c_int {
        let (cont, oid) = match self.data_call(oh, th, true) {
            Ok(v) => v,
            Err(rc) => return rc,
        };
        if key.is_null() {
            return -DER_INVAL;
        }
        // SAFETY: from the caller.
        let k = unsafe { CStr::from_ptr(key) }.to_bytes().to_vec();
        self.change(th, cont, oid, move |o| {
            o.dkeys.remove(&k);
        });
        0
    }

    pub(super) fn obj_destroy(&mut self, oh: daos_handle_t, th: daos_handle_t) -> c_int {
        let (cont, oid) = match self.data_call(oh, th, true) {
            Ok(v) => v,
            Err(rc) => return rc,
        };
        self.change(th, cont, oid, |o| *o = ObjData::default());
        0
    }

    // -- arrays --------------------------------------------------------------

    pub(super) fn array_create(
        &mut self,
        coh: daos_handle_t,
        oid: daos_obj_id_t,
        th: daos_handle_t,
        cell: u64,
        chunk: u64,
        oh: *mut daos_handle_t,
    ) -> c_int {
        let cont = match self.cont_uuid(coh) {
            Ok(c) => c,
            Err(rc) => return rc,
        };
        if otype((oid.lo, oid.hi)) != 11 || cell == 0 || chunk == 0 {
            return -DER_INVAL;
        }
        match self.tx_check(th, cont) {
            Ok(Some((true, _))) => return -DER_NO_PERM,
            Ok(_) => {}
            Err(rc) => return rc,
        }
        let id = (oid.lo, oid.hi);
        if self
            .read_view(th, cont, id)
            .is_some_and(|o| o.array_meta.is_some())
        {
            return -DER_EXIST;
        }
        let rc = self.obj_open(
            coh,
            oid,
            sys::DAOS_OO_RW,
            oh,
            ObjKind::Array,
            Some((cell, chunk)),
        );
        if rc != 0 {
            return rc;
        }
        self.try_change(th, cont, id, move |o| {
            // Made by another call before the commit.
            if o.array_meta.is_some() {
                return -DER_TX_RESTART;
            }
            o.array_meta = Some((cell, chunk));
            0
        })
    }

    fn array_handle(&self, oh: daos_handle_t) -> Result<(u64, bool), c_int> {
        let h = self.obj_handle(oh)?;
        if h.kind != ObjKind::Array {
            return Err(-DER_INVAL);
        }
        Ok((h.cell, otype(h.oid) == 13))
    }

    pub(super) unsafe fn array_io(
        &mut self,
        oh: daos_handle_t,
        th: daos_handle_t,
        iod: *mut daos_array_iod_t,
        sgl: *mut d_sg_list_t,
        write: bool,
        partial: Partial,
    ) -> c_int {
        let (cell, byte) = match self.array_handle(oh) {
            Ok(v) => v,
            Err(rc) => return rc,
        };
        let (cont, oid) = match self.data_call(oh, th, write) {
            Ok(v) => v,
            Err(rc) => return rc,
        };
        // SAFETY: the caller's descriptors.
        let iod = unsafe { &mut *iod };
        assert!(
            iod.arr_nr > 0,
            "array call with zero ranges reached the backend"
        );
        let rgs = unsafe { std::slice::from_raw_parts(iod.arr_rgs, iod.arr_nr as usize) }.to_vec();
        let sgl = unsafe { &mut *sgl };
        let cs = cell as usize;
        // A cell keeps the size of the handle that wrote it. A handle opened
        // with another cell size is refused before a byte is moved: the
        // object as a write in this transaction builds on it, or as a read
        // sees it.
        let held = if write {
            self.written(th, cont, oid)
        } else {
            self.read_view(th, cont, oid)
        };
        let other_size = held.is_some_and(|o| {
            rgs.iter().any(|r| {
                o.cells
                    .range(r.rg_idx..r.rg_idx.saturating_add(r.rg_len))
                    .any(|(_, c)| c.len() != cs)
            })
        });
        if other_size {
            return -DER_INVAL;
        }
        if write {
            let data = match unsafe { sgl_bytes(sgl) } {
                Ok(d) => d,
                Err(rc) => return rc,
            };
            let chunk = match self.obj_handle(oh) {
                Ok(h) => h.chunk.max(1),
                Err(rc) => return rc,
            };
            // A pending partial failure: only the leading bytes are stored.
            let partial = partial.take(&mut self.objs, true);
            let limit = partial.map_or(data.len(), |(bytes, _)| {
                data.len().min(usize::try_from(bytes).unwrap_or(usize::MAX))
            });
            self.objs
                .bytes_written
                .fetch_add(limit as u64, Ordering::Relaxed);
            self.change(th, cont, oid, move |o| {
                let mut off = 0usize;
                'cells: for r in &rgs {
                    for k in 0..r.rg_len {
                        let take = cs.min(limit.saturating_sub(off));
                        if take == 0 {
                            break 'cells;
                        }
                        o.chunks.insert((r.rg_idx + k) / chunk);
                        // A cell that gets only some of its bytes keeps the
                        // others: what it held, or zero.
                        let c = o.cells.entry(r.rg_idx + k).or_default();
                        c.resize(cs, 0);
                        c[..take].copy_from_slice(&data[off..off + take]);
                        off += cs;
                        o.size = o.size.max(r.rg_idx + k + 1);
                    }
                }
            });
            let rc = partial.map_or(0, |(_, rc)| rc);
            self.partial_failed(th, rc);
            return rc;
        }
        // A pending partial failure: only the leading bytes of the
        // destination are filled.
        let partial = partial.take(&mut self.objs, false);
        let limit = partial.map_or(usize::MAX, |(bytes, _)| {
            usize::try_from(bytes).unwrap_or(usize::MAX)
        });
        let o = self.read_view(th, cont, oid).cloned().unwrap_or_default();
        // Byte arrays: a read that is not complete is compared with the size,
        // which libdaos asks for without the transaction.
        let chunk = match self.obj_handle(oh) {
            Ok(h) => h.chunk.max(1),
            Err(rc) => return rc,
        };
        let size = if byte && o.complete(&rgs, chunk) {
            u64::MAX
        } else if byte {
            self.objs
                .conts
                .get(&cont)
                .and_then(|c| c.objects.get(&oid))
                .map_or(0, |o| o.size)
        } else {
            o.size
        };
        let (mut read, mut short) = (0u64, 0u64);
        let mut copied = 0u64;
        let mut off = 0usize;
        let zeros = vec![0u8; cs];
        'cells: for r in rgs {
            for k in 0..r.rg_len {
                let take = cs.min(limit.saturating_sub(off));
                if take == 0 {
                    break 'cells;
                }
                let idx = r.rg_idx + k;
                // What a read puts there: the cell, zeros for a hole of a
                // byte array below its size, nothing otherwise.
                let fill = match o.cells.get(&idx) {
                    Some(c) => Some(&c[..]),
                    None if byte && idx < size => Some(&zeros[..]),
                    None => None,
                };
                if let Some(bytes) = fill {
                    copied += take as u64;
                    unsafe { sgl_write_at(sgl, off, &bytes[..take]) };
                }
                if idx < size {
                    read += 1;
                } else {
                    short += 1;
                }
                off += cs;
            }
        }
        self.objs.bytes_read.fetch_add(copied, Ordering::Relaxed);
        if let Some((_, rc)) = partial {
            // The counters of a failed read are not written.
            self.partial_failed(th, rc);
            return rc;
        }
        if byte {
            iod.arr_nr_read = read;
            iod.arr_nr_short_read = short;
        } else {
            iod.arr_nr_read = GARBAGE;
            iod.arr_nr_short_read = GARBAGE;
        }
        0
    }

    pub(super) fn array_size(
        &mut self,
        oh: daos_handle_t,
        th: daos_handle_t,
        set: Option<u64>,
    ) -> Result<(u64, u64), c_int> {
        self.array_handle(oh)?;
        let layout = self.obj_handle(oh)?.layout.clone();
        let had = layout.load(Ordering::Relaxed);
        let (cont, oid) = self.data_call(oh, th, set.is_some())?;
        if set.is_none() && th.cookie == 0 && self.old_servers > 0 {
            self.old_servers -= 1;
            layout.store(had, Ordering::Relaxed);
        }
        match set {
            Some(n) => {
                let (cell, chunk) = {
                    let h = self.obj_handle(oh)?;
                    (h.cell, h.chunk.max(1))
                };
                // As libdaos does it: it lists the chunks (dkeys) a read
                // sees. The first chunk and the chunk of the new end lose
                // their cells from the new end on and stay listed; every
                // listed chunk after them is punched as a whole. A zero cell
                // is written at the new end unless a read finds one there. A
                // chunk only this transaction wrote is not listed and keeps
                // its cells.
                let committed = self.read_view(th, cont, oid);
                let listed: BTreeSet<u64> = committed.map(|o| o.chunks.clone()).unwrap_or_default();
                let has_end = n > 0 && committed.is_some_and(|o| o.cells.contains_key(&(n - 1)));
                // The zero cell for a new end that a read does not find is
                // made before anything changes; libdaos fails such an
                // allocation with DER_NOMEM.
                let mut zero = Vec::new();
                if n > 0 && !has_end {
                    let len = usize::try_from(cell).map_err(|_| -DER_NOMEM)?;
                    zero.try_reserve_exact(len).map_err(|_| -DER_NOMEM)?;
                    zero.resize(len, 0);
                }
                let last = n.checked_sub(1).map(|i| i / chunk);
                self.change(th, cont, oid, move |o| {
                    let stays =
                        |c: &u64| !listed.contains(c) || *c == 0 || last.is_some_and(|l| *c <= l);
                    o.cells
                        .retain(|k, _| *k < n || !listed.contains(&(k / chunk)));
                    o.chunks.retain(stays);
                    if let (Some(l), false) = (last, has_end) {
                        o.cells.insert(n - 1, zero.clone());
                        o.chunks.insert(l);
                    }
                    o.size = o.cells.keys().next_back().map_or(0, |k| k + 1);
                });
                Ok(self
                    .written(th, cont, oid)
                    .map_or((0, 0), |o| (o.size, o.epoch)))
            }
            None => Ok(self
                .read_view(th, cont, oid)
                .map_or((0, 0), |o| (o.size, o.epoch))),
        }
    }

    pub(super) unsafe fn array_punch(
        &mut self,
        oh: daos_handle_t,
        th: daos_handle_t,
        iod: *mut daos_array_iod_t,
    ) -> c_int {
        if let Err(rc) = self.array_handle(oh) {
            return rc;
        }
        let (cont, oid) = match self.data_call(oh, th, true) {
            Ok(v) => v,
            Err(rc) => return rc,
        };
        // SAFETY: from the caller.
        let iod = unsafe { &*iod };
        assert!(
            iod.arr_nr > 0,
            "array punch with zero ranges reached the backend"
        );
        let rgs = unsafe { std::slice::from_raw_parts(iod.arr_rgs, iod.arr_nr as usize) }.to_vec();
        self.change(th, cont, oid, move |o| {
            for r in &rgs {
                let gone: Vec<u64> = o
                    .cells
                    .range(r.rg_idx..r.rg_idx.saturating_add(r.rg_len))
                    .map(|(k, _)| *k)
                    .collect();
                for k in gone {
                    o.cells.remove(&k);
                }
            }
            // The size ends with the last cell that is left: libdaos reads it
            // from the extents a key query sees, which passes over holes.
            o.size = o.cells.keys().next_back().map_or(0, |k| k + 1);
        });
        0
    }

    // -- ids -------------------------------------------------------------------

    pub(super) fn alloc_oids(&mut self, coh: daos_handle_t, num: u64, out: *mut u64) -> c_int {
        let cont = match self.container_of(coh) {
            Ok(c) => c.uuid,
            Err(rc) => return rc,
        };
        let s = self.objs.conts.entry(cont).or_default();
        // From 0, as DAOS does.
        let first = s.next_oid;
        s.next_oid = first + num;
        // SAFETY: out-pointer from the caller.
        unsafe { *out = first };
        0
    }

    // -- transactions ------------------------------------------------------------

    pub(super) fn tx_open(
        &mut self,
        coh: daos_handle_t,
        flags: u64,
        snapshot: Option<u64>,
        th: *mut daos_handle_t,
    ) -> c_int {
        assert_eq!(
            flags & sys::DAOS_TF_ZERO_COPY,
            0,
            "DAOS_TF_ZERO_COPY must never be passed"
        );
        // A local call, which does not notice that the servers forgot the handle.
        let cont = match self.conts.get(&coh.cookie) {
            Some(c) => c.container,
            None => return -DER_NO_HDL,
        };
        if let Some(e) = snapshot {
            let has = self
                .objs
                .conts
                .get(&cont)
                .is_some_and(|c| c.snapshots.contains_key(&e));
            if !has {
                return -DER_NONEXIST;
            }
        }
        self.objs.epoch += 1;
        let epoch = self.objs.epoch;
        let cookie = self.cookie(TX_BASE);
        self.objs.txs.insert(
            cookie,
            TxHandle {
                cont,
                coh: coh.cookie,
                status: TxStatus::Open,
                read_only: flags & sys::DAOS_TF_RDONLY != 0 || snapshot.is_some(),
                snapshot,
                writes: HashMap::new(),
                looks: Vec::new(),
                epoch,
                requests: Requests::default(),
            },
        );
        // SAFETY: out-pointer from the caller.
        unsafe { *th = daos_handle_t { cookie } };
        0
    }

    /// What a commit makes of the objects that others changed meanwhile, or
    /// the error of one that the servers refuse.
    ///
    /// An open transaction with reads or changes sends them at the commit: through a
    /// container handle the servers forgot that fails. One without changes is
    /// taken as committed after that; DAOS checks the reads of such a one as well.
    fn commit_check(&self, th: daos_handle_t) -> Result<Store, c_int> {
        let t = match self.objs.txs.get(&th.cookie) {
            Some(t) if t.status == TxStatus::Open && t.requests.map.is_some() => t,
            _ => return Ok(Store::new()),
        };
        if !self.cont_live(t.coh) {
            return Err(-DER_NO_HDL);
        }
        if t.writes.is_empty() {
            return Ok(Store::new());
        }
        let objects = self.objs.conts.get(&t.cont).map(|c| &c.objects);
        let now = |oid: &(u64, u64)| objects.and_then(|m| m.get(oid));
        if t.looks
            .iter()
            .any(|(l, found)| l.finds(now(&l.oid)) != *found)
        {
            return Err(-DER_TX_RESTART);
        }
        let mut merged = Store::new();
        for (oid, s) in &t.writes {
            let there = now(oid);
            if there.map(|o| o.epoch) == s.base {
                if s.refused != 0 {
                    return Err(s.refused);
                }
                continue;
            }
            // Another writer was there: change what it left.
            let mut o = there.cloned().unwrap_or_default();
            for f in &s.changes {
                let rc = f(&mut o);
                if rc != 0 {
                    return Err(rc);
                }
            }
            merged.insert(*oid, o);
        }
        Ok(merged)
    }

    pub(super) fn tx_end(&mut self, th: daos_handle_t, op: &str) -> c_int {
        let mut merged = Store::new();
        if op == "commit" {
            if self.old_layout(th) {
                self.tx_commit_failed(th, -DER_TX_RESTART);
                return -DER_TX_RESTART;
            }
            merged = match self.commit_check(th) {
                Ok(m) => m,
                Err(rc) => {
                    self.tx_commit_failed(th, rc);
                    return rc;
                }
            };
        }
        let t = match self.objs.txs.get_mut(&th.cookie) {
            Some(t) => t,
            None => return -DER_NO_HDL,
        };
        // State rules of libdaos (dc_tx_commit, dc_tx_abort,
        // dc_tx_restart_begin; the same in 2.6.4 and 2.8.1).
        match (op, t.status) {
            ("commit", TxStatus::Committed) | ("abort", TxStatus::Aborted) => return -DER_ALREADY,
            ("commit" | "abort", s) if s != TxStatus::Open => return -DER_NO_PERM,
            ("restart", s) if s != TxStatus::Failed => return -DER_NO_PERM,
            _ => {}
        }
        match op {
            "commit" => {
                t.status = TxStatus::Committed;
                let writes = std::mem::take(&mut t.writes);
                if writes.is_empty() {
                    return 0;
                }
                let objs = &mut self.objs.conts.entry(t.cont).or_default().objects;
                objs.extend(writes.into_iter().map(|(oid, s)| (oid, s.copy)));
                for (oid, mut o) in merged {
                    self.objs.epoch += 1;
                    o.epoch = self.objs.epoch;
                    objs.insert(oid, o);
                }
            }
            "abort" => {
                t.status = TxStatus::Aborted;
                t.writes.clear();
                t.looks.clear();
            }
            "restart" => {
                t.status = TxStatus::Open;
                t.writes.clear();
                t.looks.clear();
                t.requests = Requests::default();
            }
            "close" => {
                self.objs.txs.remove(&th.cookie);
            }
            _ => return -DER_INVAL,
        }
        0
    }

    /// An injected commit result `rc`: the state change libdaos makes for
    /// it (`DER_TX_RESTART`: may restart; other errors: aborted).
    pub(super) fn tx_commit_failed(&mut self, th: daos_handle_t, rc: c_int) {
        if let Some(t) = self.objs.txs.get_mut(&th.cookie) {
            if rc != 0 && t.status == TxStatus::Open {
                t.writes.clear();
                t.looks.clear();
                t.status = if rc == -DER_TX_RESTART {
                    TxStatus::Failed
                } else {
                    TxStatus::Aborted
                };
            }
        }
    }

    /// An injected partial failure: `DER_TX_RESTART` leaves the transaction
    /// waiting for a restart, as an injected result of the whole call does.
    fn partial_failed(&mut self, th: daos_handle_t, rc: c_int) {
        if th.cookie != 0 && rc == -DER_TX_RESTART {
            self.tx_restart_needed(th);
        }
    }

    /// A call of transaction `th` returned `DER_TX_RESTART`.
    pub(super) fn tx_restart_needed(&mut self, th: daos_handle_t) {
        if let Some(t) = self.objs.txs.get_mut(&th.cookie) {
            if t.status == TxStatus::Open {
                t.status = TxStatus::Failed;
            }
        }
    }

    pub(super) fn tx_epoch(&self, th: daos_handle_t, epoch: *mut u64) -> c_int {
        match self.objs.txs.get(&th.cookie) {
            None => -DER_NO_HDL,
            Some(t) => {
                // SAFETY: out-pointer from the caller.
                unsafe { *epoch = t.snapshot.unwrap_or(t.epoch) };
                0
            }
        }
    }

    /// A snapshot copies the container's objects.
    pub(super) fn snapshot_objects(&mut self, cont: [u8; 16], epoch: u64) {
        let s = self.objs.conts.entry(cont).or_default();
        let copy = s.objects.clone();
        s.snapshots.insert(epoch, copy);
    }

    pub(super) fn drop_snapshots(&mut self, cont: [u8; 16], lo: u64, hi: u64) {
        if let Some(s) = self.objs.conts.get_mut(&cont) {
            s.snapshots.retain(|e, _| !(lo..=hi).contains(e));
        }
    }
}

unsafe fn recx_list(iod: &daos_iod_t) -> Vec<daos_recx_t> {
    if iod.iod_recxs.is_null() || iod.iod_nr == 0 {
        return Vec::new();
    }
    // SAFETY: iod_nr extents from the caller.
    unsafe { std::slice::from_raw_parts(iod.iod_recxs, iod.iod_nr as usize) }.to_vec()
}

unsafe fn sgl_capacity(sgl: &d_sg_list_t) -> Result<usize, c_int> {
    if sgl.sg_iovs.is_null() {
        return Err(-DER_INVAL);
    }
    let mut cap = 0;
    for i in 0..sgl.sg_nr as usize {
        // SAFETY: sg_nr iovs.
        let iov = unsafe { &*sgl.sg_iovs.add(i) };
        if iov.iov_len > iov.iov_buf_len {
            return Err(-DER_INVAL);
        }
        cap += iov.iov_buf_len;
    }
    Ok(cap)
}

unsafe fn sgl_bytes(sgl: &d_sg_list_t) -> Result<Vec<u8>, c_int> {
    if sgl.sg_iovs.is_null() {
        return Err(-DER_INVAL);
    }
    let mut v = Vec::new();
    for i in 0..sgl.sg_nr as usize {
        // SAFETY: sg_nr iovs with iov_len readable bytes.
        let iov = unsafe { &*sgl.sg_iovs.add(i) };
        if iov.iov_len > iov.iov_buf_len {
            return Err(-DER_INVAL);
        }
        v.extend_from_slice(unsafe {
            std::slice::from_raw_parts(iov.iov_buf as *const u8, iov.iov_len)
        });
    }
    Ok(v)
}

unsafe fn sgl_write(sgl: &mut d_sg_list_t, data: &[u8]) {
    // SAFETY: capacity checked by the caller.
    unsafe { sgl_write_at(sgl, 0, data) };
    sgl.sg_nr_out = sgl.sg_nr;
}

/// Write `data` at byte `off` of the concatenated iovs.
unsafe fn sgl_write_at(sgl: &mut d_sg_list_t, mut off: usize, data: &[u8]) {
    let mut src = data;
    for i in 0..sgl.sg_nr as usize {
        if src.is_empty() {
            break;
        }
        // SAFETY: sg_nr iovs with iov_buf_len writable bytes.
        let iov = unsafe { &mut *sgl.sg_iovs.add(i) };
        if off >= iov.iov_buf_len {
            off -= iov.iov_buf_len;
            continue;
        }
        let n = (iov.iov_buf_len - off).min(src.len());
        unsafe {
            std::ptr::copy_nonoverlapping(src.as_ptr(), (iov.iov_buf as *mut u8).add(off), n)
        };
        src = &src[n..];
        off = 0;
    }
}

#[cfg(all(test, feature = "mock"))]
mod tests {
    use super::*;
    use crate::cont::{Container, ContainerOptions};
    use crate::mock::MemDfs;
    use crate::obj::{ClassHints, ObjectClass, ObjectType, OpenMode};
    use crate::pool::{Pool, PoolOptions};

    #[derive(Clone, Copy, Debug)]
    enum Step {
        Read(usize),
        Write(usize),
        /// A read without the transaction.
        Look(usize),
        Close(usize),
        /// The pool map changes.
        Change,
    }

    /// With a handle from before a change of the pool map, or after a change within the
    /// run, a commit asks for a restart. It gives a new layout to one handle at most.
    #[test]
    fn a_commit_looks_at_the_pool_map_and_the_layouts() {
        use Step::*;
        const AGAIN: c_int = -DER_TX_RESTART;
        let mem = Arc::new(MemDfs::new());
        let c = Container::open_mock(mem.clone(), &ContainerOptions::new("pool", "c")).unwrap();
        // The steps, the result of the last one or else of the commit, and which of the two
        // handles has the new layout after it.
        for (steps, want, new) in [
            (&[Write(0), Write(1)][..], Ok(AGAIN), [true, false]),
            (&[Write(1), Write(0)], Ok(AGAIN), [false, true]),
            (&[Write(0)], Ok(AGAIN), [true, false]),
            (&[Read(0), Write(1)], Ok(AGAIN), [true, false]),
            (&[Write(1), Read(0)], Ok(AGAIN), [true, false]),
            (&[Read(0), Look(1), Write(1)], Ok(0), [true, true]),
            (&[Read(0), Read(1), Write(0), Write(1)], Ok(0), [true, true]),
            (&[Write(0), Write(1), Close(1)], Ok(AGAIN), [true, false]),
            (&[Read(0), Write(1), Close(1)], Ok(AGAIN), [true, false]),
            (&[Read(0), Write(0), Close(0)], Ok(0), [true, false]),
            (&[Read(0), Read(1), Change], Ok(AGAIN), [false, false]),
            (&[Read(0), Write(0), Change], Ok(AGAIN), [false, false]),
            (
                &[Read(0), Write(0), Change, Look(0)],
                Ok(AGAIN),
                [true, false],
            ),
            (&[Write(0), Write(1), Change], Ok(AGAIN), [true, false]),
            (&[Read(0), Change, Write(0)], Err(AGAIN), [false, false]),
            (&[Write(0), Change, Write(1)], Err(AGAIN), [false, false]),
            (&[Write(0), Change, Read(1)], Err(AGAIN), [false, false]),
        ] {
            let ids = c.oid_allocator();
            let handles = [0, 1].map(|_| {
                let id = ids.next(
                    ObjectType::MultiHashed,
                    ObjectClass::S1,
                    ClassHints::default(),
                );
                c.object(id.unwrap(), OpenMode::ReadWrite).unwrap()
            });
            let mut d = mem.daos.lock();
            let oh = [0, 1].map(|n| daos_handle_t {
                cookie: handles[n].as_raw(),
            });
            let layouts = oh.map(|oh| d.objs.handles[&oh.cookie].layout.clone());
            d.map_changes += 1;
            let mut th = daos_handle_t::default();
            assert_eq!(d.tx_open(c.coh(), 0, None, &mut th), 0);
            let mut made = Ok(());
            for step in steps {
                assert_eq!(made, Ok(()), "{steps:?}: before {step:?}");
                made = match *step {
                    Read(n) => d.data_call(oh[n], th, false).map(drop),
                    Write(n) => d.data_call(oh[n], th, true).map(drop),
                    Look(n) => d.data_call(oh[n], sys::DAOS_TX_NONE, false).map(drop),
                    Close(n) => {
                        assert_eq!(d.obj_close(oh[n], ObjKind::Obj), 0);
                        Ok(())
                    }
                    Change => {
                        d.map_changes += 1;
                        Ok(())
                    }
                };
            }
            let got = made.map(|()| d.tx_end(th, "commit"));
            assert_eq!(got, want, "{steps:?}");
            let now = d.map_changes;
            let got = layouts.map(|l| l.load(Ordering::Relaxed) == now);
            assert_eq!(got, new, "{steps:?}");
            if want != Ok(0) {
                // The next run begins without the requests of this one.
                assert_eq!(d.tx_end(th, "restart"), 0);
                assert_eq!(d.tx_end(th, "commit"), 0, "{steps:?}");
            }
            assert_eq!(d.tx_end(th, "close"), 0);
        }
    }

    /// The create of an array finds that the container has gone. The crate looks for the
    /// sizes of the array first, so it does not come this far.
    #[test]
    fn an_array_is_not_created_in_a_destroyed_container() {
        let mem = Arc::new(MemDfs::new());
        let pool = Pool::connect_mock(mem.clone(), &PoolOptions::new("pool")).unwrap();
        let c = Container::open_mock(mem.clone(), &ContainerOptions::new("pool", "c")).unwrap();
        let ids = c.oid_allocator();
        let id = ids.next(ObjectType::Array, ObjectClass::S1, ClassHints::default());
        let id = id.unwrap();
        let create = || {
            let (none, mut oh) = (daos_handle_t::default(), daos_handle_t::default());
            let id = daos_obj_id_t {
                lo: id.lo,
                hi: id.hi,
            };
            let mut d = mem.daos.lock();
            let rc = d.array_create(c.coh(), id, none, 1, 64, &mut oh);
            (rc, d.objs.handles.len())
        };
        let uuid = c.uuid().to_string();
        pool.destroy_container(&uuid, true).unwrap();
        assert_eq!(create(), (-DER_NO_HDL, 0));
    }

    /// A container is destroyed with force while it is mounted and unmounted again and
    /// again. Each mount fails, or it is a user of the container handle.
    #[test]
    fn a_mount_during_a_forced_destroy_fails_or_has_a_user() {
        use crate::sys::api::Raw;
        for _ in 0..500 {
            let mem = Arc::new(MemDfs::new());
            let pool = Pool::connect_mock(mem.clone(), &PoolOptions::new("pool")).unwrap();
            let c = Container::open_mock(mem.clone(), &ContainerOptions::new("pool", "c")).unwrap();
            // SAFETY: starts the stand-in.
            assert_eq!(unsafe { mem.dfs_init() }, 0);
            let (uuid, coh) = (c.uuid().to_string(), c.coh());
            let poh = mem.daos.lock().conts[&coh.cookie].pool;
            let users = || mem.daos.lock().conts[&coh.cookie].users;
            let mounted = std::sync::Barrier::new(2);
            std::thread::scope(|s| {
                let mounts = s.spawn(|| {
                    let mut users_of_a_mount = Vec::new();
                    for n in 0.. {
                        let mut dfs = std::ptr::null_mut();
                        let poh = daos_handle_t { cookie: poh };
                        // SAFETY: an out-pointer to a local.
                        let rc = unsafe { mem.dfs_mount(poh, coh, libc::O_RDWR, &mut dfs) };
                        if n == 0 {
                            mounted.wait();
                            assert_eq!(rc, 0);
                        }
                        if rc != 0 {
                            return (rc, users_of_a_mount);
                        }
                        users_of_a_mount.push(users());
                        // SAFETY: the mount from above.
                        assert_eq!(unsafe { mem.dfs_umount(dfs) }, 0);
                    }
                    unreachable!("the container is destroyed")
                });
                mounted.wait();
                pool.destroy_container(&uuid, true).unwrap();
                let (rc, users_of_a_mount) = mounts.join().unwrap();
                assert_eq!(rc, libc::ENOENT);
                assert!(
                    users_of_a_mount.iter().all(|&n| n == 1),
                    "{users_of_a_mount:?}"
                );
            });
            assert_eq!(users(), 0);
        }
    }

    /// A snapshot transaction goes on with another pool map, and its commit has nothing to
    /// send.
    #[test]
    fn a_snapshot_transaction_does_not_look_at_the_pool_map() {
        let mem = Arc::new(MemDfs::new());
        let c = Container::open_mock(mem.clone(), &ContainerOptions::new("pool", "c")).unwrap();
        let id = c.oid_allocator().next(
            ObjectType::MultiHashed,
            ObjectClass::S1,
            ClassHints::default(),
        );
        let o = c.object(id.unwrap(), OpenMode::ReadOnly).unwrap();
        let oh = daos_handle_t { cookie: o.as_raw() };
        let snapshot = c.create_snapshot().unwrap();
        let mut d = mem.daos.lock();
        let mut th = daos_handle_t::default();
        assert_eq!(d.tx_open(c.coh(), 0, Some(snapshot.epoch), &mut th), 0);
        for _ in 0..2 {
            assert!(d.data_call(oh, th, false).is_ok());
            d.map_changes += 1;
        }
        assert_eq!(d.tx_end(th, "commit"), 0);
        assert_eq!(d.tx_end(th, "close"), 0);
    }
}
