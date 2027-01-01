// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0
// Portions transcribed from DAOS headers, BSD-2-Clause-Patent, see LICENSE-THIRD-PARTY

//! DAOS arrays (`daos_array_*`): [`Array`].
//!
//! Units are cells: an array has a fixed cell size (bytes per cell) and a
//! chunk size (cells per dkey). A buffer always holds exactly
//! `sum(len) * cell_size` bytes. A list of ranges has at most 16,384 entries,
//! those of length zero included; a longer one is [`Error::InvalidArgument`].
//! A request of zero cells (an empty range list, ranges whose lengths are all
//! zero, or an empty buffer) makes no DAOS call and succeeds, like
//! `std::io::Read::read(&mut [])`. It is still checked like any other call
//! first: in a fork child it returns [`Error::Forked`], after
//! [`Container::close`] [`Error::Closed`], and with a transaction that is not
//! open an error.
//!
//! What a read returns depends on the array type:
//!
//! | | [`ObjectType::ArrayByte`] | [`ObjectType::Array`], [`ObjectType::ArrayAttr`] |
//! |---|---|---|
//! | Counters ([`ArrayRead::counts`]) | `Some`: libdaos compares with the array size itself | `None`: libdaos does not fill them |
//! | Holes below the array size | Zero-filled by libdaos | Buffer bytes keep their previous content |
//! | Buffer past the end of the array | Left as it was (DAOS 2.6.4 and 2.8.1) | Left as it was |
//! | End of data | `short_read_cells > 0` | Compare with [`Array::size`] |
//!
//! For byte arrays libdaos counts all cells as read when the last cell of the
//! request holds data. (Of several ranges it looks at those in the highest
//! chunk: at the last cell of each group that it fetches in one call.)
//! Otherwise it compares the request with the size of the array, and asks for
//! that size without the transaction: through a snapshot the counters then
//! follow the latest size of the array, not the size in the snapshot. A hole
//! in a snapshot can be filled with zeros or left as it was, so hand in a
//! zeroed buffer there.

use std::fmt;
use std::sync::Arc;

use crate::conn::{require, ContConn, Native};
use crate::cont::Container;
use crate::error::{DerCode, Error, Result};
use crate::gate::Pass;
use crate::handles::Kind;
use crate::obj::{u64_key, ObjInner, ObjectId, ObjectType, OpenMode};
use crate::slots::Write;
use crate::sys::api::Group;
use crate::sys::{self, d_iov_t, d_sg_list_t, daos_array_iod_t, daos_handle_t, daos_range_t};
use crate::tx::{self, Tx};

/// A range of cells (`daos_range_t`: index first, then length).
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub struct ArrayRange {
    /// First cell.
    pub index: u64,
    /// Number of cells.
    pub len: u64,
}

impl ArrayRange {
    /// `len` cells from `index`.
    pub const fn new(index: u64, len: u64) -> ArrayRange {
        ArrayRange { index, len }
    }
}

const _: () = {
    use std::mem::{align_of, offset_of, size_of};
    assert!(size_of::<ArrayRange>() == size_of::<daos_range_t>());
    assert!(align_of::<ArrayRange>() == align_of::<daos_range_t>());
    assert!(offset_of!(ArrayRange, index) == offset_of!(daos_range_t, rg_idx));
    assert!(offset_of!(ArrayRange, len) == offset_of!(daos_range_t, rg_len));
};

/// Counters of a byte-array read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct ArrayCounts {
    /// Cells read (`arr_nr_read`).
    pub cells_read: u64,
    /// Cells of the request beyond the end of the array
    /// (`arr_nr_short_read`).
    pub short_read_cells: u64,
}

/// Result of a read. See the [module docs](self).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ArrayRead {
    counts: Option<ArrayCounts>,
}

impl ArrayRead {
    /// Counters; `Some` only for [`ObjectType::ArrayByte`] arrays.
    pub fn counts(&self) -> Option<ArrayCounts> {
        self.counts
    }

    /// The result of a read of zero cells, which makes no call.
    pub(crate) fn empty(byte: bool) -> ArrayRead {
        ArrayRead {
            counts: byte.then_some(ArrayCounts::default()),
        }
    }
}

/// `e`, unchanged; a `-DER_NO_HDL` marks the connection of `native`.
pub(crate) fn noted(native: &Native, e: Error) -> Error {
    if e.is_no_handle() {
        native.mark();
    }
    e
}

/// What a `daos_array_read` that returned or completed with `rc` gives:
/// the error, or the counters that the library wrote into `iod` (byte
/// arrays only). The blocking read and a read through an event queue use
/// this one mapping.
pub(crate) fn read_result(
    native: &Native,
    rc: i32,
    byte: bool,
    iod: &daos_array_iod_t,
) -> Result<ArrayRead> {
    if rc != 0 {
        return Err(noted(native, Error::daos("daos_array_read", rc)));
    }
    Ok(ArrayRead {
        // Only byte arrays have counters; others are never read.
        counts: byte.then_some(ArrayCounts {
            cells_read: iod.arr_nr_read,
            short_read_cells: iod.arr_nr_short_read,
        }),
    })
}

/// What a `daos_array_write` that returned or completed with `rc` gives,
/// for the blocking write and a write through an event queue.
pub(crate) fn write_result(native: &Native, rc: i32) -> Result<()> {
    if rc != 0 {
        return Err(noted(native, Error::daos("daos_array_write", rc)));
    }
    Ok(())
}

/// The cells of a buffer of `len` bytes.
pub(crate) fn cells_of(len: usize, cell_size: u64) -> Result<u64> {
    if len as u64 % cell_size != 0 {
        return Err(Error::InvalidArgument(
            "the buffer length must be a multiple of the cell size",
        ));
    }
    Ok(len as u64 / cell_size)
}

/// Refuses a range whose end does not fit the index range.
pub(crate) fn range_fits(index: u64, cells: u64) -> Result<()> {
    index
        .checked_add(cells)
        .map(|_| ())
        .ok_or(Error::InvalidArgument("a range overflows the index range"))
}

/// Size and last modification of an array (`daos_array_stat`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ArrayStat {
    /// Size in cells.
    pub size: u64,
    /// Highest epoch of a modification.
    pub max_epoch: u64,
}

/// An open array. Cheap to clone; `Send + Sync`; every call blocks.
#[derive(Clone)]
pub struct Array {
    inner: Arc<ObjInner>,
    cell_size: u64,
    chunk_size: u64,
}

impl fmt::Debug for Array {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Array")
            .field("oid", &self.inner.oid)
            .field("cell_size", &self.cell_size)
            .field("chunk_size", &self.chunk_size)
            .finish()
    }
}

/// The ranges of one call after the zero-cell rule.
enum Ranges<'a> {
    /// Nothing requested.
    Empty,
    /// One non-empty range (no allocation).
    One(daos_range_t),
    /// The caller's list: no entry is empty.
    Borrowed(&'a [ArrayRange]),
    /// A copy without the empty entries.
    Filtered(Vec<daos_range_t>),
}

impl Ranges<'_> {
    /// `None` when nothing is requested; otherwise `arr_nr` and `arr_rgs`.
    fn iod_parts(&mut self) -> Option<(u64, *mut daos_range_t)> {
        match self {
            Ranges::Empty => None,
            Ranges::One(r) => Some((1, r as *mut daos_range_t)),
            // The caller's list is lent as `*mut` without a copy. Two
            // facts carry that: `ArrayRange` has the layout of
            // `daos_range_t` (asserted above), and libdaos only reads the
            // list of an array call (`dc_array.c` of DAOS 2.6.4 to 2.8.1
            // never writes through `arr_rgs`). A release that changed the
            // list in place would write into memory lent for reading.
            Ranges::Borrowed(list) => Some((
                list.len() as u64,
                list.as_ptr().cast::<daos_range_t>().cast_mut(),
            )),
            Ranges::Filtered(v) => Some((v.len() as u64, v.as_mut_ptr())),
        }
    }
}

/// Validate the ranges of one call and apply the zero-cell rule: the count
/// limit, then every entry for overflow, then nothing to do when the list
/// is empty or every entry is. The caller's list is used as it is when no
/// entry is empty; it is copied only to drop empty entries.
fn effective_ranges(ranges: &[ArrayRange]) -> Result<Ranges<'_>> {
    if ranges.len() > sys::DAOS_ARRAY_LIST_IO_LIMIT {
        return Err(Error::InvalidArgument("at most 16384 ranges per call"));
    }
    let mut nonempty = 0usize;
    for r in ranges {
        range_fits(r.index, r.len)?;
        if r.len > 0 {
            nonempty += 1;
        }
    }
    let raw = |r: &ArrayRange| daos_range_t {
        rg_idx: r.index,
        rg_len: r.len,
    };
    let mut it = ranges.iter().filter(|r| r.len > 0);
    Ok(match nonempty {
        0 => Ranges::Empty,
        1 => Ranges::One(raw(it.next().expect("counted above"))),
        n if n == ranges.len() => Ranges::Borrowed(ranges),
        _ => Ranges::Filtered(it.map(raw).collect()),
    })
}

fn total_bytes(ranges: &[ArrayRange], cell_size: u64) -> Result<u64> {
    let mut cells: u64 = 0;
    for r in ranges {
        cells = cells
            .checked_add(r.len)
            .ok_or(Error::InvalidArgument("too many cells"))?;
    }
    cells
        .checked_mul(cell_size)
        .ok_or(Error::InvalidArgument("too many bytes"))
}

impl Array {
    /// The object id.
    pub fn id(&self) -> ObjectId {
        self.inner.oid
    }

    /// The object handle cookie, for diagnostics and logs.
    pub fn as_raw(&self) -> u64 {
        self.inner.oh.cookie
    }

    /// Bytes per cell.
    pub fn cell_size(&self) -> u64 {
        self.cell_size
    }

    /// Cells per dkey.
    pub fn chunk_size(&self) -> u64 {
        self.chunk_size
    }

    pub(crate) fn is_byte_array(&self) -> bool {
        self.inner.oid.object_type() == Some(ObjectType::ArrayByte)
    }

    /// The shared open handle.
    #[cfg(feature = "eq")]
    pub(crate) fn obj(&self) -> &Arc<ObjInner> {
        &self.inner
    }

    fn check_len(&self, ranges: &[ArrayRange], len: usize) -> Result<()> {
        if total_bytes(ranges, self.cell_size)? != len as u64 {
            return Err(Error::InvalidArgument(
                "the buffer length must be the cell count times the cell size",
            ));
        }
        Ok(())
    }

    /// The checks every call makes first, in this order: fork stamp,
    /// handle state (the container gate, held until the pass drops), then
    /// the transaction. Returns the transaction handle and the pass.
    fn begin(&self, tx: Option<&Tx<'_>>, write: bool) -> Result<(daos_handle_t, Pass<'_>)> {
        self.inner.cont.stamp.check()?;
        let pass = self.inner.enter()?;
        let th = tx::th(tx, &self.inner.cont, write)?;
        Ok((th, pass))
    }

    fn call(
        &self,
        tx: Option<&Tx<'_>>,
        write: Option<Write>,
        f: impl FnOnce(daos_handle_t) -> i32,
    ) -> Result<i32> {
        let (th, _pass) = self.begin(tx, write.is_some())?;
        tx::call(tx, &self.inner, write, || f(th))
    }

    /// The cells that a request writes, or punches when there is no `data`, for its
    /// transaction.
    fn write_of(&self, iod: &daos_array_iod_t, data: bool) -> Write {
        // SAFETY: the list of `arr_nr` ranges that the caller made the request from,
        // which lives as long as the request.
        let ranges = unsafe { std::slice::from_raw_parts(iod.arr_rgs, iod.arr_nr as usize) };
        Write::cells(
            self.inner.oid,
            self.cell_size,
            self.chunk_size,
            ranges,
            data,
        )
    }

    fn cells_of(&self, len: usize) -> Result<u64> {
        cells_of(len, self.cell_size)
    }

    /// Write `data` at cell `index`.
    pub fn write_at(&self, tx: Option<&Tx<'_>>, index: u64, data: &[u8]) -> Result<()> {
        let (th, pass) = self.begin(tx, true)?;
        let r = [ArrayRange::new(index, self.cells_of(data.len())?)];
        self.write_checked(tx, th, pass, &r, data)
    }

    /// Read into `buf` from cell `index`.
    ///
    /// The servers read each chunk on its own. While another client shrinks,
    /// punches or destroys the array, a read outside a snapshot transaction can
    /// therefore miss a part of the cells and return no error, as described at
    /// [`File::read_at`](crate::File::read_at): that part of `buf` is zero for
    /// a byte array and keeps its previous content for the other types.
    pub fn read_at(&self, tx: Option<&Tx<'_>>, index: u64, buf: &mut [u8]) -> Result<ArrayRead> {
        let (th, pass) = self.begin(tx, false)?;
        let r = [ArrayRange::new(index, self.cells_of(buf.len())?)];
        self.read_checked(tx, th, pass, &r, buf)
    }

    /// Write `data` to the cells of `ranges`, in range order.
    pub fn write_ranges(
        &self,
        tx: Option<&Tx<'_>>,
        ranges: &[ArrayRange],
        data: &[u8],
    ) -> Result<()> {
        let (th, pass) = self.begin(tx, true)?;
        self.write_checked(tx, th, pass, ranges, data)
    }

    /// `write_ranges` after `begin`.
    fn write_checked(
        &self,
        tx: Option<&Tx<'_>>,
        th: daos_handle_t,
        _pass: Pass<'_>,
        ranges: &[ArrayRange],
        data: &[u8],
    ) -> Result<()> {
        self.check_len(ranges, data.len())?;
        let mut rgs = effective_ranges(ranges)?;
        let (arr_nr, arr_rgs) = match rgs.iod_parts() {
            None => return Ok(()),
            Some(p) => p,
        };
        let mut iod = daos_array_iod_t {
            arr_nr,
            arr_rgs,
            arr_nr_short_read: 0,
            arr_nr_read: 0,
        };
        let mut iov = d_iov_t {
            iov_buf: data.as_ptr() as *mut _,
            iov_buf_len: data.len(),
            iov_len: data.len(),
        };
        let mut sgl = d_sg_list_t {
            sg_nr: 1,
            sg_nr_out: 0,
            sg_iovs: &mut iov,
        };
        let inner = &self.inner;
        let write = tx.map(|_| self.write_of(&iod, true));
        // SAFETY: live handle (gate held by `_pass`); iod, iov and sgl are
        // locals describing the caller's buffer, alive for the blocking
        // call; the range list is a local or the caller's own list, which
        // has the layout of `daos_range_t`, is only read by libdaos and is
        // borrowed until the call returned; arr_nr > 0; libdaos only reads
        // the buffer; ev NULL.
        let rc = tx::call(tx, inner, write, || unsafe {
            inner.cont.backend.daos_array_write(
                inner.oh,
                th,
                &mut iod,
                &mut sgl,
                std::ptr::null_mut(),
            )
        })?;
        let gauge = &inner.cont.gauges.array_write;
        gauge.io_called(data.len());
        gauge.io_done((rc == 0).then_some(data.len()));
        write_result(&inner.cont.native, rc)
    }

    /// Read the cells of `ranges` into `buf`, in range order. See the
    /// [module docs](self) for holes and counters.
    pub fn read_ranges(
        &self,
        tx: Option<&Tx<'_>>,
        ranges: &[ArrayRange],
        buf: &mut [u8],
    ) -> Result<ArrayRead> {
        let (th, pass) = self.begin(tx, false)?;
        self.read_checked(tx, th, pass, ranges, buf)
    }

    /// `read_ranges` after `begin`.
    fn read_checked(
        &self,
        tx: Option<&Tx<'_>>,
        th: daos_handle_t,
        _pass: Pass<'_>,
        ranges: &[ArrayRange],
        buf: &mut [u8],
    ) -> Result<ArrayRead> {
        self.check_len(ranges, buf.len())?;
        let byte = self.is_byte_array();
        let mut rgs = effective_ranges(ranges)?;
        let (arr_nr, arr_rgs) = match rgs.iod_parts() {
            None => return Ok(ArrayRead::empty(byte)),
            Some(p) => p,
        };
        let mut iod = daos_array_iod_t {
            arr_nr,
            arr_rgs,
            arr_nr_short_read: 0,
            arr_nr_read: 0,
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
        let inner = &self.inner;
        // SAFETY: as in write_checked; the buffer stays mutably borrowed for
        // the blocking call.
        let rc = unsafe {
            inner.cont.backend.daos_array_read(
                inner.oh,
                th,
                &mut iod,
                &mut sgl,
                std::ptr::null_mut(),
            )
        };
        tx::read(tx, inner, rc);
        let gauge = &inner.cont.gauges.array_read;
        gauge.io_called(buf.len());
        gauge.io_done((rc == 0).then_some(buf.len()));
        read_result(&inner.cont.native, rc, byte, &iod)
    }

    /// File-like read of a byte array ([`ObjectType::ArrayByte`] only):
    /// returns the cells read, fewer than requested at the end of the array.
    ///
    /// Not for a snapshot transaction: the count can follow the latest size of
    /// the array there (see the [module docs](self)). To read a snapshot to
    /// its end, ask for its [`size`](Array::size) with the transaction, read
    /// no further than that, and hand in a zeroed buffer.
    pub fn read_at_to_end(&self, tx: Option<&Tx<'_>>, index: u64, buf: &mut [u8]) -> Result<u64> {
        if !self.is_byte_array() {
            return Err(Error::InvalidArgument(
                "read_at_to_end needs a byte array (ObjectType::ArrayByte)",
            ));
        }
        let r = self.read_at(tx, index, buf)?;
        Ok(r.counts.map_or(0, |c| c.cells_read))
    }

    /// Size in cells (`daos_array_get_size`).
    pub fn size(&self, tx: Option<&Tx<'_>>) -> Result<u64> {
        let mut size = 0u64;
        let inner = &self.inner;
        // SAFETY: live handle; out-pointer to a local; ev NULL.
        let rc = self.call(tx, None, |th| unsafe {
            inner
                .cont
                .backend
                .daos_array_get_size(inner.oh, th, &mut size, std::ptr::null_mut())
        })?;
        ok(&inner.cont, "daos_array_get_size", rc)?;
        Ok(size)
    }

    /// Set the size in cells (`daos_array_set_size`): shrinking punches,
    /// growing extends with a hole.
    ///
    /// libdaos keeps the size in the cells themselves: it writes the new
    /// last cell with zeros unless a cell is already there, and the cells
    /// between the old end and that one are holes. A read of an
    /// [`ObjectType::Array`] or [`ObjectType::ArrayAttr`] leaves the buffer
    /// as it was for a hole and fills zeros for the new last cell; a byte
    /// array reads zeros for both.
    ///
    /// A size that is one cell past the start of a chunk (`1`, and
    /// `k * chunk_size + 1` cells for the chunk size of this handle) is
    /// refused with [`Error::Unsupported`] after the handle and transaction
    /// checks, without a call. libdaos before 2.8.1 (2.6.4, 2.6.5 and
    /// 2.8.0) does not set such a size correctly: it keeps the rest of that
    /// chunk and writes a zero over the cell that was to stay. The crate
    /// cannot tell whether the loaded library has the correction, so it
    /// refuses these sizes on every library, as
    /// [`File::set_len`](crate::dfs::File::set_len) does. Size 0 and every
    /// other size are offered.
    ///
    /// Take care when making an array of an erasure-code class smaller on
    /// DAOS 2.6.4: files, which are byte arrays and go through the same
    /// libdaos call, can report their old size again when an engine is lost.
    /// `File::set_len` has the details.
    ///
    /// In a transaction libdaos sees committed cells only, not those that the
    /// same transaction wrote before this call. The call can return `Ok` and
    /// still leave such cells behind the new end, so that the size after the
    /// commit is larger than `cells`, or write its zeros over the new last
    /// cell. Set the size first and write after it, or commit the writes
    /// before.
    ///
    /// When the transaction runs again after a commit, the call is refused with
    /// [`Error::Unconfirmed`] in the place of an earlier write, also of the same call:
    /// see [`Tx::restart`](crate::Tx::restart). Without a transaction this does not
    /// happen.
    pub fn set_size(&self, tx: Option<&Tx<'_>>, cells: u64) -> Result<()> {
        let (th, _pass) = self.begin(tx, true)?;
        if one_past_chunk_start(cells, self.chunk_size) {
            return Err(Error::Unsupported {
                what: "an array size one cell past the start of a chunk \
                       (libdaos before 2.8.1 does not set it correctly)",
            });
        }
        let inner = &self.inner;
        // SAFETY: live handle (gate held by `_pass`); ev NULL.
        let rc = tx::call(
            tx,
            inner,
            Some(Write::set_size(inner.oid, self.cell_size)),
            || unsafe {
                inner
                    .cont
                    .backend
                    .daos_array_set_size(inner.oh, th, cells, std::ptr::null_mut())
            },
        )?;
        ok(&inner.cont, "daos_array_set_size", rc)
    }

    /// Punch the cells of `ranges` (`daos_array_punch`). An empty request
    /// makes no call. Punching the last stored cells makes the array shorter;
    /// whether what [`Array::set_size`] says about erasure-code classes on
    /// DAOS 2.6.4 holds for this call too was not tested.
    pub fn punch(&self, tx: Option<&Tx<'_>>, ranges: &[ArrayRange]) -> Result<()> {
        let (th, _pass) = self.begin(tx, true)?;
        let mut rgs = effective_ranges(ranges)?;
        let (arr_nr, arr_rgs) = match rgs.iod_parts() {
            None => return Ok(()),
            Some(p) => p,
        };
        let mut iod = daos_array_iod_t {
            arr_nr,
            arr_rgs,
            arr_nr_short_read: 0,
            arr_nr_read: 0,
        };
        let inner = &self.inner;
        let write = tx.map(|_| self.write_of(&iod, false));
        // SAFETY: live handle (gate held by `_pass`); iod is a local; the
        // range list as in write_checked (a local, or the caller's list
        // lent for reading until the call returned); arr_nr > 0; ev NULL.
        let rc = tx::call(tx, inner, write, || unsafe {
            inner
                .cont
                .backend
                .daos_array_punch(inner.oh, th, &mut iod, std::ptr::null_mut())
        })?;
        ok(&inner.cont, "daos_array_punch", rc)
    }

    /// Size and last modification epoch (`daos_array_stat`).
    pub fn stat(&self, tx: Option<&Tx<'_>>) -> Result<ArrayStat> {
        let mut st = sys::daos_array_stbuf_t::default();
        let inner = &self.inner;
        // SAFETY: live handle; out-pointer to a local; ev NULL.
        let rc = self.call(tx, None, |th| unsafe {
            inner
                .cont
                .backend
                .daos_array_stat(inner.oh, th, &mut st, std::ptr::null_mut())
        })?;
        ok(&inner.cont, "daos_array_stat", rc)?;
        Ok(ArrayStat {
            size: st.st_size,
            max_epoch: st.st_max_epoch,
        })
    }

    /// Destroy the array (`daos_array_destroy`), then close this handle.
    pub fn destroy(self, tx: Option<&Tx<'_>>) -> Result<()> {
        let inner = &self.inner;
        // SAFETY: live handle; ev NULL.
        let rc = self.call(tx, Some(Write::punch()), |th| unsafe {
            inner
                .cont
                .backend
                .daos_array_destroy(inner.oh, th, std::ptr::null_mut())
        })?;
        ok(&inner.cont, "daos_array_destroy", rc)?;
        self.close()
    }

    /// Close the handle when this is the last clone, reporting errors.
    pub fn close(self) -> Result<()> {
        ObjInner::close(self.inner)
    }
}

fn ok(cont: &ContConn, op: &'static str, rc: i32) -> Result<()> {
    if rc != 0 {
        return Err(cont.noted(Error::daos(op, rc)));
    }
    Ok(())
}

/// True when an array of `cells` cells would keep, as its last cell, the
/// first cell of a chunk.
fn one_past_chunk_start(cells: u64, chunk_size: u64) -> bool {
    cells != 0 && (cells - 1).checked_rem(chunk_size) == Some(0)
}

fn check_cell_chunk(cell: u64, chunk: u64) -> Result<()> {
    if cell == 0 || chunk == 0 {
        return Err(Error::InvalidArgument(
            "cell size and chunk size must not be 0",
        ));
    }
    Ok(())
}

impl Container {
    fn array_from(&self, oh: daos_handle_t, oid: ObjectId, cell: u64, chunk: u64) -> Array {
        Array {
            inner: Arc::new(ObjInner::new(self.conn.clone(), oh, oid, Kind::Array)),
            cell_size: cell,
            chunk_size: chunk,
        }
    }

    /// Create an array (`daos_array_create`) with `ObjectType::Array` id;
    /// cell and chunk size are stored in the object. Opened read-write.
    ///
    /// `DER_EXIST` when the object is an array already. When several callers
    /// create an array at the same time, the first one that stores its sizes
    /// determines them, and the others normally get `DER_EXIST`. After any other
    /// error the array can exist: [`Container::array_open`] tells.
    ///
    /// The crate makes no transaction for this call, and it cannot join that of
    /// the caller. It looks for stored sizes first and then makes the array. For an
    /// object of an erasure-code class libdaos can make a transaction as long as a parity
    /// shard is missing. Several callers can then succeed, with the sizes of only one of
    /// them stored. So let only one at a time create an array with this id then.
    ///
    /// The servers can keep the cell size of an object also when its array has been
    /// destroyed. In an array that is made again with this id and another cell size a write
    /// can then fail with `DER_INVAL`, in a transaction at the commit. So use a new id for
    /// another cell size.
    ///
    /// Do not remove the sizes and write them again through the object API while
    /// an array is created. The call can miss them and replace them
    /// (DAOS-20232).
    pub fn array_create(&self, oid: ObjectId, cell_size: u64, chunk_size: u64) -> Result<Array> {
        require(self.backend(), Group::Array)?;
        if oid.object_type() != Some(ObjectType::Array) {
            return Err(Error::InvalidArgument(
                "array_create needs an ObjectType::Array object id",
            ));
        }
        check_cell_chunk(cell_size, chunk_size)?;
        // libdaos stores the sizes on the condition that there are none, which
        // the servers normally judge. (For an erasure-code object whose parity is
        // being rebuilt libdaos can make a transaction of the request.) They miss
        // sizes that one transaction removed and wrote again (DAOS-20232), but a
        // fetch finds them.
        //
        // No transaction around the two: libdaos does not make its own look for
        // the sizes a part of the commit, so two callers could succeed. With a
        // read of the sizes in the transaction, an engine of DAOS 2.8.1 can end
        // during such commits.
        if self.has_array_sizes(oid)? {
            return Err(Error::daos("daos_array_create", -DerCode::EXIST.value()));
        }
        let _pass = self.conn.enter()?;
        let mut oh = daos_handle_t::default();
        // SAFETY: live container handle; oid by value; out-pointer to a
        // local; ev NULL.
        let rc = unsafe {
            self.backend().daos_array_create(
                self.coh(),
                oid.raw(),
                sys::DAOS_TX_NONE,
                cell_size,
                chunk_size,
                &mut oh,
                std::ptr::null_mut(),
            )
        };
        ok(&self.conn, "daos_array_create", rc)?;
        Ok(self.array_from(oh, oid, cell_size, chunk_size))
    }

    /// Whether the keys under which libdaos keeps the sizes of an array hold a
    /// single value that is not empty. That of libdaos is three integers of 64
    /// bits.
    fn has_array_sizes(&self, oid: ObjectId) -> Result<bool> {
        let object = self.object(oid, OpenMode::ReadOnly)?;
        match object.get_single(None, &u64_key(0), b"0", &mut [0; 24]) {
            Ok(found) => Ok(found.is_some()),
            // Not the value of libdaos, and not for this call to replace.
            Err(Error::BufferTooSmall { .. }) => Ok(true),
            Err(e) => Err(e),
        }
    }

    /// Open an array created with [`Container::array_create`]
    /// (`daos_array_open`, `ObjectType::Array` only); reads cell and chunk
    /// size back from the object.
    pub fn array_open(&self, oid: ObjectId, mode: OpenMode) -> Result<Array> {
        require(self.backend(), Group::Array)?;
        if oid.object_type() != Some(ObjectType::Array) {
            return Err(Error::InvalidArgument(
                "array_open needs an ObjectType::Array object id",
            ));
        }
        let _pass = self.conn.enter()?;
        let (mut cell, mut chunk) = (0u64, 0u64);
        let mut oh = daos_handle_t::default();
        // SAFETY: live container handle; out-pointers to locals; ev NULL.
        let rc = unsafe {
            self.backend().daos_array_open(
                self.coh(),
                oid.raw(),
                sys::DAOS_TX_NONE,
                mode.bits(),
                &mut cell,
                &mut chunk,
                &mut oh,
                std::ptr::null_mut(),
            )
        };
        ok(&self.conn, "daos_array_open", rc)?;
        Ok(self.array_from(oh, oid, cell.max(1), chunk))
    }

    /// Open an array whose cell and chunk size the caller supplies
    /// (`daos_array_open_with_attr`; `ObjectType::ArrayAttr` and
    /// `ObjectType::ArrayByte` only).
    ///
    /// The sizes are not stored in such objects. Pass the values the array
    /// was always used with: other values map cells to other dkeys and
    /// corrupt the view of the data, and the crate cannot detect it.
    pub fn array_open_with_attr(
        &self,
        oid: ObjectId,
        mode: OpenMode,
        cell_size: u64,
        chunk_size: u64,
    ) -> Result<Array> {
        require(self.backend(), Group::Array)?;
        if !matches!(
            oid.object_type(),
            Some(ObjectType::ArrayAttr) | Some(ObjectType::ArrayByte)
        ) {
            return Err(Error::InvalidArgument(
                "array_open_with_attr needs an ArrayAttr or ArrayByte object id",
            ));
        }
        check_cell_chunk(cell_size, chunk_size)?;
        let _pass = self.conn.enter()?;
        let mut oh = daos_handle_t::default();
        // SAFETY: live container handle; out-pointer to a local; ev NULL.
        let rc = unsafe {
            self.backend().daos_array_open_with_attr(
                self.coh(),
                oid.raw(),
                sys::DAOS_TX_NONE,
                mode.bits(),
                cell_size,
                chunk_size,
                &mut oh,
                std::ptr::null_mut(),
            )
        };
        ok(&self.conn, "daos_array_open_with_attr", rc)?;
        Ok(self.array_from(oh, oid, cell_size, chunk_size))
    }
}

const _: () = {
    const fn send_sync<T: Send + Sync>() {}
    send_sync::<Array>();
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_one_past_a_chunk_start() {
        for (cells, chunk, refused) in [
            (0, 4, false),
            (1, 4, true),
            (2, 4, false),
            (4, 4, false),
            (5, 4, true),
            (6, 4, false),
            (9, 4, true),
            (0, 1, false),
            (1, 1, true),
            (3, 1, true),
            (5, 0, false),
        ] {
            assert_eq!(
                one_past_chunk_start(cells, chunk),
                refused,
                "{cells} cells with chunks of {chunk}"
            );
        }
    }

    #[test]
    fn zero_cell_rule_and_limits() {
        assert!(matches!(effective_ranges(&[]).unwrap(), Ranges::Empty));
        assert!(matches!(
            effective_ranges(&[ArrayRange::new(5, 0)]).unwrap(),
            Ranges::Empty
        ));
        // One non-empty range: no allocation.
        match effective_ranges(&[ArrayRange::new(5, 0), ArrayRange::new(1, 2)]).unwrap() {
            Ranges::One(r) => assert_eq!((r.rg_idx, r.rg_len), (1, 2)),
            _ => panic!("expected one range"),
        }
        let holed = [
            ArrayRange::new(5, 0),
            ArrayRange::new(1, 2),
            ArrayRange::new(9, 0),
            ArrayRange::new(7, 3),
        ];
        let mut r = effective_ranges(&holed).unwrap();
        match &r {
            Ranges::Filtered(v) => assert_eq!(
                v.iter().map(|r| (r.rg_idx, r.rg_len)).collect::<Vec<_>>(),
                [(1, 2), (7, 3)]
            ),
            _ => panic!("expected two ranges"),
        }
        assert_eq!(r.iod_parts().unwrap().0, 2);
        // No empty entry: the caller's list itself.
        let list = [ArrayRange::new(1, 2), ArrayRange::new(7, 3)];
        let mut r = effective_ranges(&list).unwrap();
        assert!(matches!(&r, Ranges::Borrowed(b) if std::ptr::eq(b.as_ptr(), list.as_ptr())));
        let (nr, at) = r.iod_parts().unwrap();
        assert_eq!(
            (nr, at.cast_const().cast::<ArrayRange>()),
            (2, list.as_ptr())
        );
        assert!(effective_ranges(&[ArrayRange::new(u64::MAX, 2)]).is_err());
        // The checks come first, also for a list that would be lent.
        assert!(effective_ranges(&[ArrayRange::new(0, 1), ArrayRange::new(u64::MAX, 2)]).is_err());
        let many = vec![ArrayRange::new(0, 1); sys::DAOS_ARRAY_LIST_IO_LIMIT + 1];
        assert!(effective_ranges(&many).is_err());
        assert_eq!(total_bytes(&[ArrayRange::new(0, 3)], 4).unwrap(), 12);
        assert!(total_bytes(&[ArrayRange::new(0, u64::MAX)], 2).is_err());
    }

    #[cfg(feature = "mock")]
    #[test]
    fn multi_range_calls_pass_the_callers_list() {
        use crate::cont::{Container, ContainerOptions};
        use crate::mock::MemDfs;
        use crate::obj::{ClassHints, ObjectClass, OpenMode};
        use std::sync::Arc;

        let mem = Arc::new(MemDfs::new());
        let c = Container::open_mock(mem.clone(), &ContainerOptions::new("pool", "c")).unwrap();
        let oid = c
            .oid_allocator()
            .next(
                ObjectType::ArrayByte,
                ObjectClass::S1,
                ClassHints::default(),
            )
            .unwrap();
        let a = c
            .array_open_with_attr(oid, OpenMode::ReadWrite, 1, 64)
            .unwrap();
        // Three ranges, none empty: the backend sees the list itself.
        let list = [
            ArrayRange::new(0, 2),
            ArrayRange::new(10, 3),
            ArrayRange::new(20, 1),
        ];
        let at = list.as_ptr() as usize;
        a.write_ranges(None, &list, b"abcdef").unwrap();
        assert_eq!(mem.last_ranges(), (at, 3));
        let mut back = [0u8; 6];
        a.read_ranges(None, &list, &mut back).unwrap();
        assert_eq!(mem.last_ranges(), (at, 3));
        assert_eq!(&back, b"abcdef");
        // With an empty entry the list is copied without it.
        let holed = [
            ArrayRange::new(0, 2),
            ArrayRange::new(5, 0),
            ArrayRange::new(10, 3),
        ];
        let mut back = [0u8; 5];
        a.read_ranges(None, &holed, &mut back).unwrap();
        let (seen, count) = mem.last_ranges();
        assert!(seen != holed.as_ptr() as usize && count == 2);
        assert_eq!(&back, b"abcde");
        a.write_ranges(None, &holed, b"ABCDE").unwrap();
        let (seen, count) = mem.last_ranges();
        assert!(seen != holed.as_ptr() as usize && count == 2);
        a.punch(None, &list).unwrap();
        assert_eq!(mem.last_ranges(), (at, 3));
        a.punch(None, &holed).unwrap();
        let (seen, count) = mem.last_ranges();
        assert!(seen != holed.as_ptr() as usize && count == 2);
    }
}
