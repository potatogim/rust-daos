// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! What the writes of a transaction leave behind in libdaos when
//! `daos_tx_restart` starts it again.
//!
//! libdaos keeps the writes of a transaction in a list, one slot for each
//! request, and sends the list with the commit. `daos_tx_restart` empties the
//! list, but does not clear the slots (DAOS-20224; `tx_req_cache` in `obj_tx.c` of
//! DAOS 2.6.0 to 2.8.1). The next write in a slot sets most of its fields and not
//! all of them. What goes wrong then depends on what was there and what comes:
//!
//! | left by | what stays | next write in the slot | result |
//! |---|---|---|---|
//! | update, punch of akeys | the number of akeys | punch of a dkey or an object | the commit does not end |
//! | update sent by RDMA | the flag for RDMA | update sent in the request | the process crashes |
//! | punch of array cells, without erasure code | the flag for no data | update sent in the request | the data is not sent, and the servers store something else |
//! | update of an object with erasure code | the flag for erasure code | update of an object without it | the process crashes |
//!
//! The last line is from the source, the others were measured on DAOS 2.6.4 and
//! 2.8.1. A punch of cells counts as an update here. On an object with erasure code it
//! is one without bytes, which can set the flag for RDMA too. [`Writes`] therefore
//! follows which write goes to which slot, and tells which ones can be made.
//!
//! libdaos reads the flag for RDMA also when it empties the list. For an update in a
//! slot that has this flag from before, the commit must first prepare the request, or
//! the process crashes too. A commit can ask for a restart without having done so for
//! every slot:
//!
//! - When the pool map has changed, it prepares none.
//! - It goes through the reads and then through the slots in their order, and stops at an
//!   object handle that has the layout for another map, or in DAOS 2.8.1 has none. When this
//!   is the handle of a read, it has prepared no slot. An update in the slot where it stops
//!   is prepared before the handle is looked at, but this commit prepares nothing in the
//!   slots after it.
//!
//! [`Writes`] lets libdaos go on only when no slot can be left with the flag and without
//! the request in this way. By the source, a handle can have a wrong layout in two more
//! cases, which the crate does not see: libdaos had no memory for a new one, or the process
//! has a second connection to the pool, which learns of a change first, while two threads
//! use the handle.
//!
//! libdaos counts the bytes of a request in an `int`. One that does not fit looks like
//! an error, which can be any and ends the commit at this slot, or like a small request.

use std::collections::HashSet;

use crate::obj::{ObjectId, Recx};
use crate::sys::daos_range_t;

/// What can stay in a slot.
mod stays {
    /// The number of akeys (`dcsr_nr`).
    pub(super) const AKEYS: u8 = 1;
    /// The data goes by RDMA (`ORF_CPD_BULK`).
    pub(super) const RDMA: u8 = 2;
    /// There is no data (`ORF_EMPTY_SGL`).
    pub(super) const NO_DATA: u8 = 4;
    /// The object has erasure code (`ORF_EC`).
    pub(super) const CODED: u8 = 8;
}
use stays::{AKEYS, CODED, NO_DATA, RDMA};

/// Largest update that libdaos sends in the request of a commit
/// (`DAOS_BULK_LIMIT >> 2`), and what each akey with one buffer adds to its data
/// (`daos_sgls_packed_size`).
const IN_REQUEST: u64 = 4864;
const PER_AKEY: u64 = 24;

/// Largest request that libdaos can count.
const COUNTED: u64 = i32::MAX as u64;

/// Largest single value that every erasure-code class keeps on one data shard
/// (`OBJ_EC_SINGV_EVENDIST_SZ`).
const ON_ONE_SHARD: u64 = 4096;

/// One writing call of a transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Write {
    /// What it leaves in its slots.
    leaves: u8,
    /// What must not be in its slots.
    spoiled_by: u8,
    /// It takes one slot. Otherwise the crate does not know how many.
    one: bool,
    /// An update, which libdaos empties by the flags of the slot.
    update: bool,
    /// Bytes of its largest request, without what erasure code adds.
    size: u64,
    /// libdaos perhaps cannot count them after it has added this.
    uncounted: bool,
    /// The object, the sizes and the extents, where these decide how many requests
    /// there are or how they are sent. Calls with the same ones fill the same slots in
    /// the same way.
    shape: Option<Vec<u64>>,
}

impl Write {
    /// An update of one dkey: the length of each single value, and of the records
    /// of each akey with their extents.
    pub(crate) fn update<'a>(
        oid: ObjectId,
        akeys: impl Iterator<Item = (usize, Option<(u64, &'a [Recx])>)> + Clone,
    ) -> Write {
        let size = akeys.clone().fold(0u64, |sum, (len, _)| {
            sum.saturating_add(len as u64).saturating_add(PER_AKEY)
        });
        let small =
            |(len, records): (usize, Option<_>)| records.is_none() && len as u64 <= ON_ONE_SHARD;
        if !oid.is_erasure_coded() || (size <= IN_REQUEST && akeys.clone().all(small)) {
            return Write::data(oid, size, None);
        }
        let mut shape = vec![0, oid.lo, oid.hi];
        for (len, records) in akeys {
            shape.push(len as u64);
            match records {
                None => shape.push(0),
                Some((size, recxs)) => {
                    shape.extend([1, size, recxs.len() as u64]);
                    shape.extend(recxs.iter().flat_map(|r| [r.index, r.count]));
                }
            }
        }
        Write::data(oid, size, Some(shape))
    }

    /// An update with requests of up to `size` bytes, with what belongs to them.
    /// `shape` is set when more than the size decides how it is sent.
    fn data(oid: ObjectId, size: u64, shape: Option<Vec<u64>>) -> Write {
        let coded = oid.is_erasure_coded();
        let uncounted = coded && can_be_uncounted(size, shape.as_ref().map_or(0, Vec::len));
        let (leaves, spoiled_by) = match size > IN_REQUEST {
            // A size that was not counted rightly can look small.
            true if !uncounted => (RDMA, 0),
            false if shape.is_none() => (0, RDMA | NO_DATA),
            // Parity and data for several shards go by RDMA at any size.
            _ => (RDMA, RDMA | NO_DATA),
        };
        let coded = if coded { CODED } else { 0 };
        Write {
            leaves: AKEYS | coded | leaves,
            spoiled_by: (CODED & !coded) | spoiled_by,
            one: true,
            update: true,
            size,
            uncounted,
            shape,
        }
    }

    /// Cells of an array written, or punched when there is no `data`.
    pub(crate) fn cells(
        oid: ObjectId,
        cell: u64,
        chunk: u64,
        ranges: &[daos_range_t],
        data: bool,
    ) -> Write {
        let shape = || {
            let mut shape = vec![1, oid.lo, oid.hi, cell, chunk, data.into()];
            shape.extend(ranges.iter().flat_map(|r| [r.rg_idx, r.rg_len]));
            shape
        };
        let coded = oid.is_erasure_coded();
        let mut w = if data || coded {
            let cells = if data { largest_part(chunk, ranges) } else { 0 };
            let size = cells.saturating_mul(cell).saturating_add(PER_AKEY);
            Write::data(oid, size, coded.then(shape))
        } else {
            Write {
                leaves: AKEYS | NO_DATA,
                spoiled_by: RDMA | CODED,
                one: true,
                update: true,
                size: 0,
                uncounted: false,
                shape: None,
            }
        };
        // libdaos makes a request for each chunk, and can make one for several ranges.
        let in_one_chunk =
            |r: &daos_range_t| r.rg_idx / chunk == (r.rg_idx + (r.rg_len - 1)) / chunk;
        if !matches!(ranges, [r] if in_one_chunk(r)) {
            w.one = false;
            w.shape = Some(shape());
        }
        w
    }

    /// A punch of akeys: the only write that sets every field it uses.
    pub(crate) fn punch_akeys() -> Write {
        Write {
            leaves: AKEYS,
            spoiled_by: 0,
            one: true,
            update: false,
            size: 0,
            uncounted: false,
            shape: None,
        }
    }

    /// A punch of a dkey or of a whole object.
    pub(crate) fn punch() -> Write {
        Write {
            leaves: 0,
            spoiled_by: AKEYS,
            one: true,
            update: false,
            size: 0,
            uncounted: false,
            shape: None,
        }
    }

    /// A change of the size of an array with cells of `cell` bytes
    /// (`daos_array_set_size`). Its requests depend on what is stored. The largest one
    /// writes a cell.
    pub(crate) fn set_size(oid: ObjectId, cell: u64) -> Write {
        let size = cell.saturating_add(PER_AKEY);
        Write {
            leaves: AKEYS | RDMA | NO_DATA | CODED,
            spoiled_by: AKEYS | RDMA | NO_DATA | CODED,
            one: false,
            update: true,
            size,
            uncounted: oid.is_erasure_coded() && can_be_uncounted(size, 0),
            shape: None,
        }
    }

    /// True when libdaos cannot count the bytes of a request, without what erasure code
    /// adds.
    pub(crate) fn too_large(&self) -> bool {
        self.size > COUNTED
    }

    /// True when a call that fails can have made a part of its requests.
    pub(crate) fn can_be_made_in_part(&self) -> bool {
        !self.one
    }
}

/// True when libdaos perhaps cannot count `size` bytes on an object with erasure code. It
/// adds parity, up to three copies of the data, and a descriptor for each part of an
/// extent. `numbers` is the length of [`Write::shape`], which has all extents.
fn can_be_uncounted(size: u64, numbers: usize) -> bool {
    size.saturating_mul(5).saturating_add(512 * numbers as u64) > COUNTED
}

/// The cells of the largest request of an array call. As `dc_array_io` does, ranges that
/// follow each other in one chunk go together, but not when the second one is as long as
/// the chunk is from the start of the first one on, and not in a chunk that ends at 2^64,
/// which libdaos takes for 0.
fn largest_part(chunk: u64, ranges: &[daos_range_t]) -> u64 {
    let (mut largest, mut part) = (0, 0u64);
    // The last chunk so far, and its cells from the start of the last range on.
    let mut before = None;
    for r in ranges {
        let at = r.rg_idx / chunk;
        let space = chunk - r.rg_idx % chunk;
        let first = space.min(r.rg_len);
        part = match before {
            Some((c, left))
                if c == at && left != r.rg_len && r.rg_idx.checked_add(space).is_some() =>
            {
                part.saturating_add(first)
            }
            _ => first,
        };
        largest = part.max(largest);
        before = Some((at, space));
        let rest = r.rg_len - first;
        if rest > 0 {
            largest = rest.min(chunk).max(largest);
            part = (rest - 1) % chunk + 1;
            before = Some(((r.rg_idx + (r.rg_len - 1)) / chunk, chunk));
        }
    }
    largest
}

/// What the runs of a transaction left in the slots of one call.
#[derive(Debug)]
struct Mark {
    left: u8,
    one: bool,
    /// Set while the calls of all runs had the same one.
    shape: Option<Vec<u64>>,
    /// Set while the calls of all runs used the same handle.
    handle: Option<u64>,
}

/// The writing calls of a transaction, over all its runs on one native handle.
#[derive(Debug, Default)]
pub(crate) struct Writes {
    /// By the position of the call in its run.
    marks: Vec<Mark>,
    /// Position of the next call.
    next: usize,
    /// From this position on the crate does not know which slot a call gets.
    lost: Option<usize>,
    /// `daos_tx_restart` started the transaction again.
    again: bool,
    /// libdaos would crash when it empties the slots of this run before a commit has
    /// prepared them.
    stuck: bool,
    /// [`Writes::start`] was called.
    started: bool,
    /// The pool map of this client before the first write that can go by RDMA, when
    /// libdaos gave it.
    map: Option<Vec<u64>>,
    /// The handles that this run wrote with in the place of other ones.
    others: HashSet<u64>,
    /// The handles that this run has read with.
    read: HashSet<u64>,
    /// The answer to the commit of this run does not tell what it has prepared.
    unclear: bool,
}

impl Writes {
    /// True when `w` can be the next write.
    pub(crate) fn allow(&self, w: &Write) -> bool {
        // A punch of akeys fits everywhere. An update does not, also when nothing in
        // the slot can spoil it, because `made` has to know the flags that it meets.
        if !self.again || (w.spoiled_by == 0 && !w.update) {
            return true;
        }
        if self.lost.is_some_and(|l| self.next >= l) {
            return false;
        }
        match self.marks.get(self.next) {
            // No run came this far: the slots are new.
            None => true,
            Some(m) => {
                (m.shape.is_some() && m.shape == w.shape)
                    || (m.one && w.one && m.left & w.spoiled_by == 0)
            }
        }
    }

    /// True when [`Writes::start`] has to be called before `w` is made.
    pub(crate) fn needs_start(&self, w: &Write) -> bool {
        !self.started && w.leaves & RDMA != 0
    }

    /// The pool map of this client.
    pub(crate) fn start(&mut self, map: Option<Vec<u64>>) {
        self.started = true;
        self.map = map;
    }

    /// The handle of this number has read in the transaction. This succeeds only when the
    /// handle has the layout for the pool map that the transaction uses. For a write
    /// libdaos does not look at this before the commit.
    pub(crate) fn read(&mut self, handle: u64) {
        if self.again {
            self.read.insert(handle);
        }
    }

    /// `w` was made with the handle of this number.
    pub(crate) fn made(&mut self, w: Write, handle: u64) {
        let at = self.next;
        self.next += 1;
        self.unclear |= w.uncounted;
        if self.lost.is_some_and(|l| at >= l) {
            if self.again {
                self.others.insert(handle);
            }
            return;
        }
        match self.marks.get_mut(at) {
            None => self.marks.push(Mark {
                left: w.leaves,
                one: w.one,
                shape: w.shape,
                handle: Some(handle),
            }),
            Some(m) => {
                // Before the commit prepares the request, the flag stands for
                // memory that is not there.
                self.stuck |= w.update && m.left & RDMA != 0;
                if m.handle != Some(handle) {
                    m.handle = None;
                    self.others.insert(handle);
                }
                if m.shape != w.shape {
                    m.shape = None;
                }
                if !(m.one && w.one) && m.shape.is_none() {
                    self.lost = Some(at);
                }
                m.left |= w.leaves;
            }
        }
    }

    /// `w` failed. A call that makes one request then leaves its slot free, and one
    /// that makes several can have made some of them.
    pub(crate) fn failed(&mut self, w: &Write) {
        if w.can_be_made_in_part() {
            let left = self.marks.get(self.next).map_or(0, |m| m.left);
            self.stuck |= w.update && left & RDMA != 0;
            self.unclear = true;
            self.lost = Some(self.lost.map_or(self.next, |l| l.min(self.next)));
        }
    }

    /// The commit succeeded: libdaos has prepared the slots, and emptied them.
    pub(crate) fn committed(&mut self) {
        self.stuck = false;
    }

    /// The commit asked for a restart. Can libdaos empty the list now?
    ///
    /// It can when the pool map is the same as at the start and each handle has the layout
    /// for it, because then the commit has prepared every slot. A handle that has read in
    /// this run has this layout. One that all runs before used in the same slot may not have
    /// it, and then the commit has stopped there. This does no harm either: the update in this
    /// slot was prepared first, and the slots after it do not have the flag, because the
    /// commits of the runs before stopped here too, or earlier. After an update whose
    /// bytes may not fit an `int` none of this is known.
    pub(crate) fn sent_back(&mut self, map_now: Option<&[u64]>) {
        if self.stuck && !self.unclear && self.others.is_subset(&self.read) {
            self.stuck = map_now.is_none() || map_now != self.map.as_deref();
        }
    }

    /// True when libdaos cannot empty the list now: no restart, no close.
    pub(crate) fn stuck(&self) -> bool {
        self.stuck
    }

    /// `daos_tx_restart` has emptied the list.
    pub(crate) fn start_again(&mut self) {
        self.next = 0;
        self.again = true;
        self.others.clear();
        self.read.clear();
        self.unclear = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Redundancy value of classes like `S1`.
    const ONE_SHARD: u32 = 1;
    const MAP: &[u64] = &[1, 7];

    fn oid(redundancy: u32) -> ObjectId {
        ObjectId::encode(7, 0, 0, redundancy, 1)
    }

    fn coded() -> ObjectId {
        let o = oid(crate::sys::OR_RS_2P1);
        assert!(o.is_erasure_coded());
        o
    }

    fn value(oid: ObjectId, len: usize) -> Write {
        Write::update(oid, std::iter::once((len, None)))
    }

    fn range(at: u64, cells: u64) -> daos_range_t {
        daos_range_t {
            rg_idx: at,
            rg_len: cells,
        }
    }

    /// Cells of one byte, 65,536 in a chunk.
    fn cells(oid: ObjectId, ranges: &[daos_range_t], write: bool) -> Write {
        Write::cells(oid, 1, 1 << 16, ranges, write)
    }

    /// The writes that `tests/real_daos_obj.rs` makes on DAOS under the same names.
    fn named(name: &str) -> Write {
        let o = oid(ONE_SHARD);
        match name {
            "small" | "kvput" => value(o, 16),
            "4k" => value(o, 4096),
            "8k" => value(o, 8192),
            "large" => value(o, 1 << 20),
            "akey" => Write::punch_akeys(),
            "dkey" | "object" | "kvrm" => Write::punch(),
            "apunch" => cells(o, &[range(0, 16)], false),
            "asmall" => cells(o, &[range(0, 16)], true),
            "alarge" => cells(o, &[range(0, 1 << 16)], true),
            _ => panic!("{name}"),
        }
    }

    /// Make `run`; the position of the first write that is refused.
    fn make(ws: &mut Writes, run: &[&Write]) -> Option<usize> {
        for (i, &w) in run.iter().enumerate() {
            if !ws.allow(w) {
                return Some(i);
            }
            if ws.needs_start(w) {
                ws.start(Some(MAP.to_vec()));
            }
            ws.made(w.clone(), 1);
        }
        None
    }

    /// The commit asks for a restart, and nothing else has changed.
    fn sent_back(ws: &mut Writes) {
        ws.sent_back(Some(MAP));
    }

    /// `w` in two runs: libdaos cannot empty its list before the second commit.
    fn stuck_again(w: &Write) -> bool {
        let mut ws = Writes::default();
        assert_eq!(make(&mut ws, &[w]), None);
        sent_back(&mut ws);
        ws.start_again();
        assert_eq!(make(&mut ws, &[w]), None);
        ws.stuck()
    }

    /// Runs that all reach their commit. The run and the position of the first write
    /// that is refused.
    fn commits(runs: &[&[&Write]]) -> Option<(usize, usize)> {
        let mut ws = Writes::default();
        for (n, run) in runs.iter().enumerate() {
            if let Some(i) = make(&mut ws, run) {
                return Some((n, i));
            }
            sent_back(&mut ws);
            assert!(!ws.stuck());
            ws.start_again();
        }
        None
    }

    /// One write in each run, with what DAOS 2.6.4 and 2.8.1 did.
    #[test]
    fn what_daos_stores_wrongly_is_refused() {
        let right = [
            "small/small",
            "kvput/kvput",
            "kvrm/kvput",
            "small/large",
            "4k/small",
            "large/large",
            "large/8k",
            "alarge/alarge",
            "small/akey",
            "large/akey",
            "akey/akey",
            "akey/small",
            "dkey/small",
            "dkey/akey",
            "dkey/dkey",
            "small/apunch",
            "apunch/apunch",
            "apunch/akey",
            "apunch/alarge",
            "apunch/large",
        ];
        // The servers store something else.
        let wrong = [
            "apunch/asmall",
            "apunch/small",
            "apunch/kvput",
            "apunch/akey/small",
        ];
        // The commit does not end.
        let endless = [
            "small/dkey",
            "small/object",
            "kvput/kvrm",
            "akey/dkey",
            "akey/object",
            "large/dkey",
            "apunch/dkey",
        ];
        // The process crashes.
        let crash = [
            "large/4k",
            "8k/small",
            "alarge/asmall",
            "large/apunch",
            "large/akey/small",
        ];
        for (cases, good) in [
            (&right[..], true),
            (&wrong, false),
            (&endless, false),
            (&crash, false),
        ] {
            for case in cases {
                let writes: Vec<Write> = case.split('/').map(named).collect();
                let runs: Vec<[&Write; 1]> = writes.iter().map(|w| [w]).collect();
                let runs: Vec<&[&Write]> = runs.iter().map(|r| &r[..]).collect();
                let refused = (!good).then(|| (runs.len() - 1, 0));
                assert_eq!(commits(&runs), refused, "{case}");
            }
        }
    }

    /// A run is compared with all runs before it, write by write.
    #[test]
    fn each_place_is_judged_on_its_own() {
        let writes = ["small", "large", "dkey", "akey"].map(named);
        let [small, large, dkey, akey] = &writes;
        assert_eq!(commits(&[&[small, dkey], &[small, dkey]]), None);
        assert_eq!(commits(&[&[small, dkey], &[dkey, small]]), Some((1, 0)));
        assert_eq!(commits(&[&[dkey, small], &[small, small]]), None);
        assert_eq!(commits(&[&[dkey, small], &[small, dkey]]), Some((1, 1)));
        // A place that no run has used is new.
        assert_eq!(commits(&[&[small], &[small, dkey]]), None);
        assert_eq!(commits(&[&[], &[dkey], &[dkey, dkey]]), None);
        // What the first run left is there in the third one too.
        assert_eq!(commits(&[&[large], &[], &[small]]), Some((2, 0)));
        assert_eq!(commits(&[&[small], &[akey], &[dkey]]), Some((2, 0)));
        // And what the second one left, also when the first one was like the third.
        assert_eq!(commits(&[&[small], &[large], &[small]]), Some((2, 0)));
        let (either, by_rdma) = (&value(coded(), 4097), &value(coded(), 1 << 20));
        assert_eq!(commits(&[&[either], &[either], &[either]]), None);
        assert_eq!(commits(&[&[either], &[by_rdma], &[either]]), Some((2, 0)));
    }

    #[test]
    fn the_size_decides_how_data_is_sent() {
        let o = oid(ONE_SHARD);
        let two = |a, b| Write::update(o, [(a, None), (b, None)].into_iter());
        let large = value(o, 1 << 20);
        for (w, by_rdma) in [
            (value(o, 4840), false),
            (value(o, 4841), true),
            (two(4000, 816), false),
            (two(4000, 817), true),
            (cells(o, &[range(100, 4840)], true), false),
            (cells(o, &[range(100, 4841)], true), true),
        ] {
            let refused = (!by_rdma).then_some((1, 0));
            assert_eq!(commits(&[&[&large], &[&w]]), refused, "{w:?}");
        }
        // The length of records counts, not their number.
        let records = |n: u64| {
            let recxs = [Recx::new(0, n), Recx::new(5000, 1)];
            let len = 4 * (n as usize + 1);
            Write::update(o, std::iter::once((len, Some((4, &recxs[..])))))
        };
        assert_eq!(commits(&[&[&large], &[&records(1209)]]), Some((1, 0)));
        assert_eq!(commits(&[&[&large], &[&records(1210)]]), None);
    }

    /// Each chunk that one range covers has a request of its own.
    #[test]
    fn the_largest_part_of_a_range_counts() {
        const CHUNK: u64 = 1 << 16;
        const LAST: u64 = u64::MAX - (CHUNK - 1);
        for (ranges, largest) in [
            (&[range(CHUNK - 4096, 8192)][..], 4096),
            (&[range(CHUNK - 4840, 9680)], 4840),
            (&[range(CHUNK - 4841, 9000)], 4841),
            (&[range(CHUNK - 1, 4842)], 4841),
            (&[range(CHUNK - 1, CHUNK + 2)], CHUNK),
            (&[range(0, 2 * CHUNK)], CHUNK),
            // Ranges that follow each other in one chunk count together.
            (&[range(0, 4839), range(5000, 1)], 4840),
            (&[range(0, 4839), range(5000, 2)], 4841),
            (&[range(CHUNK - 9, 4000), range(CHUNK + 5000, 900)], 4891),
            (&[range(0, CHUNK), range(0, 4000)], CHUNK + 4000),
            (&[range(9, 4000), range(5009, 9), range(9, 4000)], 8009),
            // Not when the second one is as long as the space of the first one.
            (&[range(0, CHUNK), range(0, CHUNK)], CHUNK),
            (
                &[range(CHUNK - 3000, 1000), range(CHUNK - 1500, 3000)],
                1500,
            ),
            (&[range(9, CHUNK), range(CHUNK, CHUNK)], CHUNK),
            // Others do not.
            (&[range(0, 3000), range(CHUNK, 3000)], 3000),
            (&[range(0, 3000), range(CHUNK, 1), range(4000, 3000)], 3000),
            (&[range(0, 2 * CHUNK), range(2 * CHUNK, 1)], CHUNK),
            // Not in the last chunk, which ends at 2^64.
            (&[range(LAST, 3000), range(LAST + 3000, 3000)], 3000),
            (&[range(LAST - 9, 9), range(LAST - 4000, 3991)], 4000),
        ] {
            assert_eq!(largest_part(CHUNK, ranges), largest, "{ranges:?}");
            let w = cells(oid(ONE_SHARD), ranges, true);
            let mut ws = Writes::default();
            assert_eq!(make(&mut ws, &[&w]), None);
            sent_back(&mut ws);
            ws.start_again();
            assert_eq!(make(&mut ws, &[&w]), None);
            assert_eq!(ws.stuck(), largest > 4840, "{w:?}");
        }
    }

    /// libdaos counts in an `int`.
    #[test]
    fn a_request_can_be_too_large() {
        let (o, ec, most) = (oid(ONE_SHARD), coded(), (1 << 31) - 25);
        for oid in [o, ec] {
            assert!(!value(oid, most).too_large());
            assert!(value(oid, most + 1).too_large());
        }
        let two = Write::update(o, [(most / 2, None), (most / 2 + 2, None)].into_iter());
        assert!(two.too_large());
        let array = |chunk, cells| Write::cells(o, 8, chunk, &[range(0, cells)], true);
        assert!(!array(1 << 27, 1 << 40).too_large());
        assert!(!array(1 << 28, (1 << 28) - 4).too_large());
        assert!(array(1 << 28, 1 << 28).too_large());
        assert!(!Write::cells(o, 8, 1 << 28, &[range(0, 1 << 28)], false).too_large());

        // A change of the size writes one cell.
        for oid in [o, ec] {
            assert!(!Write::set_size(oid, most as u64).too_large());
            assert!(Write::set_size(oid, most as u64 + 1).too_large());
        }

        // The sum of the lengths does not start again at 0, with the 24 bytes of the
        // last one and before them.
        #[cfg(target_pointer_width = "64")]
        for len in [(1 << 58) - 24, (1 << 58) - 23] {
            assert!(Write::update(o, (0..64).map(|_| (len, None))).too_large());
        }

        // The largest count that fits, and one more.
        assert!(!can_be_uncounted(429_495_603, 11));
        assert!(can_be_uncounted(429_495_604, 11));

        // What erasure code adds can make it too large. Then it can go either way, and the
        // answer to the commit does not tell what was prepared.
        let recxs: Vec<Recx> = (0..1 << 16).map(|n| Recx::new(2 * n, 6400)).collect();
        let records = |oid, recxs: &[Recx]| {
            Write::update(oid, std::iter::once((400 << 20, Some((1, recxs)))))
        };
        let small = (0..1 << 17).map(|_| (4096, None));
        // With two copies these bytes are 55 more than 2^32.
        let wraps = [Recx::new(0, 21_845)];
        let wraps = (21_845 * 65_537, Some((65_537, &wraps[..])));
        for (oid, w, stuck) in [
            (ec, value(ec, 400 << 20), false),
            (ec, value(ec, 1 << 29), true),
            (o, value(o, 1 << 29), false),
            (ec, records(ec, &recxs[..9]), false),
            (ec, records(ec, &recxs), true),
            (o, records(o, &recxs), false),
            (ec, Write::update(ec, small.clone()), true),
            (o, Write::update(o, small), false),
            (ec, Write::update(ec, std::iter::once(wraps)), true),
        ] {
            let after_a_large_one = commits(&[&[&value(oid, 1 << 20)], &[&w]]);
            assert_eq!(after_a_large_one, stuck.then_some((1, 0)));
            let mut ws = Writes::default();
            assert_eq!(make(&mut ws, &[&w]), None);
            sent_back(&mut ws);
            ws.start_again();
            assert_eq!(make(&mut ws, &[&w]), None);
            assert!(ws.stuck());
            sent_back(&mut ws);
            assert_eq!(ws.stuck(), stuck, "{} bytes", w.size);
        }
    }

    /// Calls for several chunks or ranges make a number of requests that the crate
    /// does not count.
    #[test]
    fn several_requests_of_one_call() {
        let o = oid(ONE_SHARD);
        let writes = ["small", "dkey", "akey"].map(named);
        let [small, dkey, akey] = &writes;
        let across = |at, n| cells(o, &[range(at, n)], true);
        let two = cells(o, &[range(0, 16), range(32, 16)], true);
        for several in [&across((1 << 16) - 16, 32), &two] {
            // The same call again, also with other data, and what comes after it.
            assert_eq!(commits(&[&[several, small], &[several, small]]), None);
            assert_eq!(
                commits(&[&[several, small], &[several, dkey]]),
                Some((1, 1))
            );
            let others = [(1 << 16) - 15, (2 << 16) - 16].map(|at| across(at, 32));
            for other in [&others[0], &others[1], small] {
                assert_eq!(commits(&[&[several], &[other]]), Some((1, 0)));
                assert_eq!(commits(&[&[other], &[several]]), Some((1, 0)));
            }
            // At a new place, but then the places after it are not known.
            assert_eq!(commits(&[&[small], &[small, several]]), None);
            assert_eq!(commits(&[&[several, small], &[akey, small]]), Some((1, 1)));
            assert_eq!(commits(&[&[several, small], &[akey, akey]]), None);
        }
        // The same start and another length: the second request has one cell or a chunk.
        let (long, short) = (&across(0, (2 << 16) + 1), &across(0, (1 << 16) + 1));
        assert_eq!(commits(&[&[long], &[short]]), Some((1, 0)));
        assert_eq!(commits(&[&[short], &[long]]), Some((1, 0)));
        // One call for the last cells of a chunk and one for the first of the next.
        assert_eq!(
            commits(&[&[&across(1 << 16, 32)], &[&across((1 << 16) - 32, 32)]]),
            None
        );
        // The requests of a change of the size are never known.
        let size = &Write::set_size(o, 1);
        assert_eq!(commits(&[&[size], &[size]]), Some((1, 0)));
        assert_eq!(commits(&[&[small], &[size]]), Some((1, 0)));
        assert_eq!(commits(&[&[size, small], &[akey, small]]), Some((1, 1)));
        assert_eq!(commits(&[&[], &[size]]), None);
    }

    #[test]
    fn erasure_code() {
        let (o, ec) = (oid(ONE_SHARD), coded());
        let (small, large) = (&value(ec, 16), &value(ec, 1 << 20));
        // To one data shard with the request, and by RDMA.
        assert_eq!(commits(&[&[small], &[small]]), None);
        assert_eq!(commits(&[&[small], &[&value(ec, 4096)]]), None);
        assert_eq!(commits(&[&[large], &[&value(ec, 1 << 21)]]), None);
        assert_eq!(commits(&[&[large], &[small]]), Some((1, 0)));
        // A value of 4,096 bytes is the largest one that is on one shard in each class.
        assert_eq!(commits(&[&[&value(ec, 4096)], &[small]]), None);
        assert_eq!(commits(&[&[&value(ec, 4097)], &[small]]), Some((1, 0)));
        for (len, again) in [(4096, false), (4097, true)] {
            assert_eq!(stuck_again(&value(ec, len)), again);
        }
        // The flag for erasure code stays.
        for first in [small, large] {
            assert_eq!(commits(&[&[first], &[&value(o, 16)]]), Some((1, 0)));
            assert_eq!(commits(&[&[first], &[&value(o, 1 << 20)]]), Some((1, 0)));
            assert_eq!(commits(&[&[first], &[&Write::punch_akeys()]]), None);
            let punched = cells(o, &[range(0, 16)], false);
            assert_eq!(commits(&[&[first], &[&punched]]), Some((1, 0)));
        }
        assert_eq!(commits(&[&[&value(o, 16)], &[small]]), None);
        // Another object with erasure code sets it again.
        let other = ObjectId::encode(8, 0, 0, crate::sys::OR_RS_2P1, 1);
        assert_eq!(commits(&[&[small], &[&value(other, 16)]]), None);
        // Small records can go either way: only the same ones are known to match.
        let records = |oid, size, recxs: &[Recx]| {
            Write::update(oid, std::iter::once((16, Some((size, recxs)))))
        };
        let recxs = [Recx::new(0, 8), Recx::new(9, 8)];
        let first = &records(ec, 1, &recxs);
        assert_eq!(commits(&[&[first], &[first]]), None);
        assert!(stuck_again(first));
        // Also together with a single value.
        let mixed = [(16, None), (16, Some((1, &recxs[..])))];
        assert!(stuck_again(&Write::update(ec, mixed.into_iter())));
        for w in [
            records(other, 1, &recxs),
            records(ec, 2, &recxs),
            records(ec, 1, &recxs[..1]),
            records(ec, 1, &[recxs[1], recxs[0]]),
            records(ec, 1, &[Recx::new(0, 9), Recx::new(9, 8)]),
            value(ec, 16),
        ] {
            assert_eq!(commits(&[&[first], &[&w]]), Some((1, 0)), "{w:?}");
        }
    }

    /// On an object with erasure code they are sent as cells without bytes, and by RDMA
    /// when they are on more than one data shard.
    #[test]
    fn punched_cells_with_erasure_code() {
        let (o, ec) = (oid(ONE_SHARD), coded());
        let punch = |oid, cell| cells(oid, &[range(cell, 16)], false);
        let (punched, plain) = (&punch(ec, 0), &punch(o, 0));
        assert_eq!(commits(&[&[punched], &[punched]]), None);
        assert_eq!(commits(&[&[punched], &[&value(ec, 1 << 20)]]), None);
        // libdaos makes an update without bytes of it, and does not set the flag for this.
        assert_eq!(punched.leaves, AKEYS | RDMA | CODED);
        assert_eq!(plain.leaves, AKEYS | NO_DATA);
        for w in [
            plain,
            &punch(ec, 1),
            &cells(ec, &[range(0, 16)], true),
            &value(ec, 16),
        ] {
            assert_eq!(commits(&[&[punched], &[w]]), Some((1, 0)), "{w:?}");
        }
        assert_eq!(commits(&[&[plain], &[punched]]), Some((1, 0)));
        // Their number does not count, because they have no bytes.
        let many = &cells(ec, &[range(0, 4841)], false);
        assert_eq!(commits(&[&[&value(ec, 8192)], &[many]]), Some((1, 0)));
        assert!(stuck_again(punched) && !stuck_again(plain));
        // Small cells that are written can go either way too.
        let written = |cell| cells(ec, &[range(cell, 16)], true);
        assert!(stuck_again(&written(0)));
        assert_eq!(commits(&[&[&written(0)], &[&written(1)]]), Some((1, 0)));
    }

    /// Between a large update in the place of a large one and the commit, libdaos
    /// cannot empty its list.
    #[test]
    fn a_large_update_again_must_reach_the_commit() {
        let writes = ["small", "large", "akey"].map(named);
        let [small, large, akey] = &writes;
        let several = &cells(oid(ONE_SHARD), &[range(0, 1 << 17)], true);
        let ec = &value(coded(), 1 << 20);
        for (first, again, stuck) in [
            (small, small, false),
            (small, large, false),
            (large, large, true),
            (large, akey, false),
            (large, ec, true),
            (several, several, true),
        ] {
            let mut ws = Writes::default();
            assert_eq!(make(&mut ws, &[first]), None);
            assert!(!ws.stuck());
            sent_back(&mut ws);
            ws.start_again();
            assert!(!ws.stuck());
            assert_eq!(make(&mut ws, &[again]), None);
            assert_eq!(ws.stuck(), stuck, "{first:?} {again:?}");
            // A write after it does not change this.
            assert_eq!(make(&mut ws, &[small]), None);
            assert_eq!(ws.stuck(), stuck, "{first:?} {again:?} small");
            ws.committed();
            assert!(!ws.stuck());
        }
        // The flag stays also when a run in between has not used it.
        let mut ws = Writes::default();
        for w in [large, akey, large] {
            assert!(!ws.stuck());
            ws.start_again();
            assert_eq!(make(&mut ws, &[w]), None);
        }
        assert!(ws.stuck());
    }

    /// A commit can ask for a restart before it has prepared the large update.
    #[test]
    fn a_commit_that_did_not_prepare_is_noticed() {
        let writes = ["small", "large"].map(named);
        let changed = || Some(vec![2, 7]);
        let same = || Some(MAP.to_vec());
        // Two writes in each of two runs. The handles of the second run, the ones that
        // read in it, and the pool map at the start and after the second commit.
        type Map = Option<Vec<u64>>;
        let after = |second: [u64; 2], read: &[u64], start: Map, now: Map| {
            let mut ws = Writes::default();
            for (run, handles) in [[1, 2], second].into_iter().enumerate() {
                for (w, handle) in writes.iter().zip(handles) {
                    assert!(ws.allow(w));
                    assert_eq!(ws.needs_start(w), run == 0 && handle == 2);
                    if ws.needs_start(w) {
                        ws.start(start.clone());
                    }
                    ws.made(w.clone(), handle);
                }
                if run == 0 {
                    // Only what is read in the last run counts.
                    [3, 4].into_iter().for_each(|h| ws.read(h));
                    // There is nothing to find out.
                    ws.sent_back(None);
                    assert!(!ws.stuck());
                    ws.start_again();
                }
            }
            read.iter().for_each(|&h| ws.read(h));
            assert!(ws.stuck());
            ws.sent_back(now.as_deref());
            ws.stuck()
        };
        assert!(!after([1, 2], &[], same(), same()));
        assert!(after([1, 2], &[1, 2], same(), changed()));
        for (start, now) in [(None, same()), (same(), None), (None, None)] {
            assert!(after([1, 2], &[1, 2], start, now));
        }
        // Another handle can have the layout for another pool map, until it has read.
        for (second, read, stuck) in [
            ([3, 2], &[][..], true),
            ([3, 2], &[1, 2, 4], true),
            ([3, 2], &[3], false),
            ([1, 4], &[1, 2, 3], true),
            ([1, 4], &[4], false),
            ([3, 4], &[3], true),
            ([3, 4], &[3, 4], false),
            ([2, 1], &[], true),
        ] {
            assert_eq!(after(second, read, same(), same()), stuck, "{second:?}");
        }
    }

    /// The handles are compared in each run anew, and with those of all runs before.
    #[test]
    fn another_handle_counts_for_its_run() {
        let writes = ["small", "large", "akey"].map(named);
        let [small, large, akey] = &writes;
        let make = |ws: &mut Writes, run: &[(&Write, u64)]| {
            run.iter().for_each(|&(w, h)| ws.made(w.clone(), h));
        };
        for (third, stuck) in [
            (&[(large, 1)][..], false),
            // The second run had another one in this place.
            (&[(large, 1), (small, 2)], true),
        ] {
            let mut ws = Writes::default();
            ws.start(Some(MAP.to_vec()));
            for run in [[(large, 1), (small, 2)], [(akey, 1), (small, 3)]] {
                make(&mut ws, &run);
                assert!(!ws.stuck());
                sent_back(&mut ws);
                ws.start_again();
            }
            make(&mut ws, third);
            assert!(ws.stuck());
            sent_back(&mut ws);
            assert_eq!(ws.stuck(), stuck);
        }
    }

    /// Writes with their handles, and the handles that read.
    type Run<'a> = (&'a [(&'a Write, u64)], &'a [u64]);

    /// Runs of a large write and others. Whether libdaos perhaps cannot empty the list
    /// after the last commit.
    fn stuck_after(runs: &[Run<'_>]) -> bool {
        let mut ws = Writes::default();
        ws.start(Some(MAP.to_vec()));
        for (n, (run, read)) in runs.iter().enumerate() {
            if n > 0 {
                assert!(!ws.stuck());
                ws.start_again();
            }
            for &(w, handle) in *run {
                assert!(ws.allow(w));
                ws.made(w.clone(), handle);
            }
            read.iter().for_each(|&h| ws.read(h));
            assert_eq!(ws.stuck(), n > 0);
            sent_back(&mut ws);
        }
        ws.stuck()
    }

    #[test]
    fn a_read_counts_for_its_run() {
        let writes = ["small", "large"].map(named);
        let [small, large] = &writes;
        let first = (&[(small, 1), (large, 2)][..], &[][..]);
        let then = &[(small, 2), (large, 2)][..];
        assert!(!stuck_after(&[first, (then, &[2])]));
        assert!(!stuck_after(&[first, (then, &[2]), (then, &[2])]));
        assert!(stuck_after(&[first, (then, &[2]), (then, &[])]));
    }

    /// Where the slots are not known, each handle counts as another one.
    #[test]
    fn a_handle_at_a_place_that_is_not_known() {
        let writes = ["large", "akey"].map(named);
        let [large, akey] = &writes;
        let several = &cells(oid(ONE_SHARD), &[range(0, 1 << 17)], true);
        let first = (&[(large, 1), (several, 2)][..], &[][..]);
        let then = &[(large, 1), (akey, 3), (akey, 4)][..];
        assert!(stuck_after(&[first, (then, &[3])]));
        assert!(!stuck_after(&[first, (then, &[3, 4])]));
        // In the first run every slot is new.
        let first = (&[(large, 1), (several, 2), (several, 3)][..], &[][..]);
        assert!(!stuck_after(&[first, (&[(large, 1)], &[])]));
    }

    /// An update that libdaos perhaps cannot count spoils the answer to the commit of its
    /// own run, also when others follow.
    #[test]
    fn an_update_that_is_perhaps_not_counted() {
        let writes = ["small", "large"].map(named);
        let [small, large] = &writes;
        let uncounted = &value(coded(), 1 << 29);
        let first = (&[(large, 1), (uncounted, 1), (small, 1)][..], &[][..]);
        assert!(stuck_after(&[first, first]));
        assert!(!stuck_after(&[first, (&[(large, 1)], &[])]));
        // Only erasure code adds something, also to the cell of a change of the size.
        for (oid, stuck) in [(oid(ONE_SHARD), false), (coded(), true)] {
            let size = &Write::set_size(oid, 1 << 29);
            let then = (&[(large, 1), (size, 1)][..], &[][..]);
            assert_eq!(stuck_after(&[(&[(large, 1)], &[]), then]), stuck);
        }
    }

    /// Large writes to an object with erasure code set every flag they use. Where the
    /// slots are not known, they could still meet the one for RDMA.
    #[test]
    fn a_large_write_needs_a_known_place() {
        let (o, ec) = (oid(ONE_SHARD), coded());
        let writes = ["small", "large", "akey"].map(named);
        let [small, large, akey] = &writes;
        let several = &cells(ec, &[range(0, 1 << 17)], true);
        let one = &value(ec, 1 << 20);
        assert_eq!(commits(&[&[small, large], &[one, one]]), None);
        assert_eq!(commits(&[&[small, large], &[several]]), Some((1, 0)));
        assert_eq!(commits(&[&[several], &[one]]), Some((1, 0)));
        let other = &cells(o, &[range(0, 1 << 17)], true);
        assert_eq!(commits(&[&[other, large], &[akey, one]]), Some((1, 1)));
    }

    #[test]
    fn a_failed_write() {
        let writes = ["small", "large", "dkey", "akey"].map(named);
        let [small, large, dkey, akey] = &writes;
        let several = &cells(oid(ONE_SHARD), &[range(0, 1 << 17)], true);
        assert!(several.can_be_made_in_part() && !large.can_be_made_in_part());
        // One request: the next write gets its place.
        let mut ws = Writes::default();
        ws.failed(large);
        assert_eq!(make(&mut ws, &[small]), None);
        sent_back(&mut ws);
        ws.start_again();
        ws.failed(large);
        assert!(!ws.stuck());
        assert!(!ws.allow(dkey));
        assert_eq!(make(&mut ws, &[small, dkey]), None);
        // Also in the place of a large one, which stays there.
        let mut ws = Writes::default();
        assert_eq!(make(&mut ws, &[large]), None);
        sent_back(&mut ws);
        ws.start_again();
        ws.failed(large);
        assert!(!ws.stuck());
        assert!(!ws.allow(small));
        assert_eq!(make(&mut ws, &[large]), None);
        assert!(ws.stuck());
        // Several: nothing is known from there on, also when another one fails later.
        let mut ws = Writes::default();
        assert_eq!(make(&mut ws, &[small]), None);
        ws.failed(several);
        assert_eq!(make(&mut ws, &[small, small]), None);
        ws.failed(several);
        sent_back(&mut ws);
        for refused in [small, several] {
            ws.start_again();
            assert_eq!(make(&mut ws, &[small, akey, akey, refused]), Some(3));
            ws.start_again();
            assert_eq!(make(&mut ws, &[small, refused]), Some(1));
        }
        // This is so also when the same call was made before.
        let across = &cells(oid(ONE_SHARD), &[range((1 << 16) - 16, 32)], true);
        let mut ws = Writes::default();
        assert_eq!(make(&mut ws, &[small, across, small]), None);
        sent_back(&mut ws);
        ws.start_again();
        assert_eq!(make(&mut ws, &[small]), None);
        ws.failed(across);
        assert!(!ws.stuck());
        ws.start_again();
        assert_eq!(make(&mut ws, &[small, across]), Some(1));
        ws.start_again();
        assert_eq!(make(&mut ws, &[small, akey, small]), Some(2));
        // Some of its requests can be in the places of large ones.
        let mut ws = Writes::default();
        assert_eq!(make(&mut ws, &[several]), None);
        sent_back(&mut ws);
        ws.start_again();
        ws.failed(several);
        assert!(ws.stuck());
        sent_back(&mut ws);
        assert!(ws.stuck());
    }
}
