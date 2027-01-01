// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0
// Portions transcribed from DAOS headers, BSD-2-Clause-Patent, see LICENSE-THIRD-PARTY

//! Update and fetch: one dkey, one or more akeys per call.
//!
//! Buffers are borrowed: the iovs point straight into the caller's slices
//! and nothing is copied by the crate. This is sound because every call is
//! blocking (NULL event) and the crate never opens a transaction with
//! `DAOS_TF_ZERO_COPY`, so libdaos has finished with (or copied) the buffers
//! when the call returns.
//!
//! Holes: a record fetch leaves the buffer untouched where no record exists,
//! and the reported size cannot tell. Zero the buffer first when that
//! matters; the `_vec` helpers start from zeroed memory.
//!
//! A builder borrows the caller's slices and an optional transaction and is
//! executed where it was built; it is never `Send`.
//!
//! ```compile_fail,E0277
//! fn send<T: Send>(_: T) {}
//! fn f(o: &daos::obj::Object) {
//!     send(o.update(b"d").single(b"a", b"v"));
//! }
//! ```

use std::ops::BitOr;

use super::exists::Kind;
use super::key::Key;
use super::{Object, ObjectType};
use crate::array::noted;
use crate::conn::Native;
use crate::error::{DerCode, Error, Result};
use crate::slots::Write;
use crate::sys::{self, d_iov_t, d_sg_list_t, daos_iod_t, daos_recx_t};
use crate::tx::{self, Tx};

/// Most akeys in one update or fetch. An object of a key-value or array type
/// takes [one](crate::obj#one-value-for-a-dkey).
pub const MAX_AKEYS: usize = 64;

/// `-DER_REC2BIG`.
const REC2BIG: i32 = -2013;
/// `-DER_EXIST` and `-DER_NONEXIST`.
const EXIST: i32 = -1004;
const NONEXIST: i32 = -1005;

/// A record extent (`daos_recx_t`): `count` records starting at `index`.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash, PartialOrd, Ord)]
pub struct Recx {
    /// Index of the first record.
    pub index: u64,
    /// Number of records.
    pub count: u64,
}

impl Recx {
    /// `count` records from `index`.
    pub const fn new(index: u64, count: u64) -> Recx {
        Recx { index, count }
    }
}

const _: () = {
    use std::mem::{align_of, offset_of, size_of};
    assert!(size_of::<Recx>() == size_of::<daos_recx_t>());
    assert!(align_of::<Recx>() == align_of::<daos_recx_t>());
    assert!(offset_of!(Recx, index) == offset_of!(daos_recx_t, rx_idx));
    assert!(offset_of!(Recx, count) == offset_of!(daos_recx_t, rx_nr));
};

/// Conditional flags of an update, a fetch or a punch (`DAOS_COND_*`).
/// Combine with `|`.
///
/// The condition of an update or a punch is looked at with fetches, and the
/// change follows without a condition, all in one transaction: that of the
/// call, or one that the call makes for itself and commits. DAOS has
/// conditional updates and punches too, but 2.6.0 to 2.8.1 take a key for
/// absent that was removed and written again in one transaction (DAOS-20232),
/// and those before 2.8.1 ignore the conditions on the akeys in some requests
/// (DAOS-19258). They overwrite values that `INSERT` protects.
///
/// An update with `DKEY_INSERT`, `AKEY_INSERT` or these two, and no other condition,
/// begins in another way when it is given no transaction. It can be the first write
/// to the object, and transactions that make one object at the same time can end an
/// engine (see [`tx`](crate::tx#transactions-that-make-an-object)). So the call
/// looks for the dkey first. When the dkey is not there, the call sends the update
/// without a transaction, and asks DAOS to store it only if there is no such dkey.
/// It goes on in a transaction as above
///
/// - when the dkey is there;
/// - when another client has made the dkey after the look, and only `AKEY_INSERT` is
///   asked for, or the object has one value for a dkey and this one is of the other
///   kind.
///
/// An object of an erasure-code class, or of a type that
/// [`ObjectType`](crate::obj::ObjectType) does not name, has the transaction from
/// the start. Not every shard of an erasure-code object knows every dkey, and for the
/// other types the crate does not know whether a dkey has akeys, so DAOS cannot
/// always judge the request.
///
/// The request without a transaction can overwrite a value in one case (DAOS-20232):
/// after the look, another client commits a transaction that removes the dkey and then
/// writes it. This is so also when there was no dkey to remove. So let no transaction
/// do this with a key while others insert it.
///
/// The request can also miss a dkey, and then overwrites nothing, in an object of a
/// key-value or array type, when the pool does not have the format of DAOS 2.6 or
/// later, or did not have it when the dkey was first made: when another client makes the
/// dkey after the look with an akey of another name, while the servers move shards of the
/// object. Use one name for the akeys of such an object.
///
/// - In a transaction a condition on a key costs one or two requests, for the dkey
///   and for each akey, and a transaction that the call makes adds a commit. The
///   look before it costs one or two requests more.
/// - As every read in a transaction, a condition sees what was committed
///   before, and not what the same transaction wrote.
/// - A transaction that the call makes starts again when DAOS asks for a restart,
///   as that of [`Container::transaction`](crate::Container::transaction) does. The
///   `op` of an error can be that of a call for the transaction. When only the
///   close of that transaction fails, the change is stored and the call succeeds. The
///   connection then stays open, and [`Container::close`](crate::Container::close) returns
///   an error: that one, or another as described there.
/// - The answer of such a commit can be lost, which is rare. When DAOS then asks for a
///   restart, the transaction runs again and can find its own change: `INSERT` fails
///   with `DER_EXIST`, and a punch with `DER_NONEXIST`, although the call has made the
///   change. The call can also return another error of the commit, for example a timeout,
///   and the change is stored all the same ([`Tx::commit`]).
/// - An `INSERT` without a transaction can find its own change too, because libdaos can
///   send it again as another request: when its data and 24 bytes for each akey are
///   19,456 bytes or more, and with any size while the servers move shards of the object.
/// - An update that is too large for a transaction ([`Tx`]) is refused, also
///   when the call is given none.
/// - An update is stored when all of its conditions hold, and otherwise
///   nothing of it is. `DKEY_INSERT` together with `DKEY_UPDATE` never holds,
///   nor does `AKEY_INSERT` together with `AKEY_UPDATE`.
/// - A key exists also when it holds the other kind of value, records and not a
///   single value or the reverse. The servers refuse to store this kind there
///   (`DER_NO_PERM`); in a transaction of the caller the commit fails with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub struct Cond(u64);

impl Cond {
    /// No condition.
    pub const NONE: Cond = Cond(0);
    /// Punch only if the key exists (`DER_NONEXIST` otherwise). For
    /// [`Object::punch_dkey_with`](crate::obj::Object::punch_dkey_with) and
    /// [`Object::punch_akeys_with`](crate::obj::Object::punch_akeys_with)
    /// only: libdaos refuses it on an update and on a fetch.
    pub const PUNCH: Cond = Cond(sys::DAOS_COND_PUNCH);
    /// Insert the dkey; fail with `DER_EXIST` if it exists.
    pub const DKEY_INSERT: Cond = Cond(sys::DAOS_COND_DKEY_INSERT);
    /// Update the dkey only if it exists (`DER_NONEXIST` otherwise).
    pub const DKEY_UPDATE: Cond = Cond(sys::DAOS_COND_DKEY_UPDATE);
    /// Fetch the dkey only if it exists (`DER_NONEXIST` otherwise). On an object
    /// of an erasure-code class libdaos can return that also when the dkey exists
    /// and the akeys do not.
    pub const DKEY_FETCH: Cond = Cond(sys::DAOS_COND_DKEY_FETCH);
    /// Insert the akeys; fail with `DER_EXIST` if one exists.
    pub const AKEY_INSERT: Cond = Cond(sys::DAOS_COND_AKEY_INSERT);
    /// Update the akeys only if they exist.
    pub const AKEY_UPDATE: Cond = Cond(sys::DAOS_COND_AKEY_UPDATE);
    /// Fetch the akeys only if they exist.
    pub const AKEY_FETCH: Cond = Cond(sys::DAOS_COND_AKEY_FETCH);

    /// The conditions an update can have.
    const ON_UPDATE: Cond =
        Cond(Cond::DKEY_INSERT.0 | Cond::DKEY_UPDATE.0 | Cond::AKEY_INSERT.0 | Cond::AKEY_UPDATE.0);

    /// The flag bits.
    pub fn bits(self) -> u64 {
        self.0
    }

    /// Whether this holds one of the flags of `of`.
    fn has(self, of: Cond) -> bool {
        self.0 & of.0 != 0
    }

    /// Whether this holds no flag that is not in `of`.
    fn only(self, of: Cond) -> bool {
        self.0 & !of.0 == 0
    }
}

impl BitOr for Cond {
    type Output = Cond;
    fn bitor(self, rhs: Cond) -> Cond {
        Cond(self.0 | rhs.0)
    }
}

/// Check the number of akeys of a request. Where a dkey has one value the
/// servers refuse an update of several akeys, and answer a fetch of them with
/// the first one only and without an error.
fn check_akeys(obj: &Object, n: usize, wrong: &'static str) -> Result<()> {
    if n == 0 || n > MAX_AKEYS {
        return Err(Error::InvalidArgument(wrong));
    }
    if n > 1 && obj.id().object_type().is_some_and(ObjectType::one_value) {
        return Err(Error::InvalidArgument(
            "a dkey of an object of a key-value or array type has one value",
        ));
    }
    Ok(())
}

/// libdaos counts the keys and the extents of a request in an `int`.
pub(crate) fn check_count(n: usize) -> Result<()> {
    match i32::try_from(n) {
        Ok(_) => Ok(()),
        Err(_) => Err(Error::InvalidArgument(
            "a request has less than 2^31 keys and extents",
        )),
    }
}

/// Check a record request: non-zero record size and counts, and a buffer of
/// exactly `sum(count) * record_size` bytes.
pub(crate) fn check_records(record_size: u64, recxs: &[Recx], len: usize) -> Result<()> {
    if record_size == 0 {
        return Err(Error::InvalidArgument("the record size must not be 0"));
    }
    if recxs.is_empty() {
        return Err(Error::InvalidArgument("the extent list is empty"));
    }
    check_count(recxs.len())?;
    let mut total: u64 = 0;
    for r in recxs {
        if r.count == 0 {
            return Err(Error::InvalidArgument("an extent has no records"));
        }
        r.index.checked_add(r.count).ok_or(Error::InvalidArgument(
            "an extent overflows the index range",
        ))?;
        total = total
            .checked_add(r.count)
            .ok_or(Error::InvalidArgument("too many records"))?;
    }
    let bytes = total
        .checked_mul(record_size)
        .ok_or(Error::InvalidArgument("too many bytes"))?;
    if bytes != len as u64 {
        return Err(Error::InvalidArgument(
            "the buffer length must be the record count times the record size",
        ));
    }
    Ok(())
}

enum UpdateItem<'a> {
    Single(&'a [u8], &'a [u8]),
    Records(&'a [u8], u64, &'a [Recx], &'a [u8]),
}

/// Builder of one update. See the [module docs](crate::obj), and [`Cond`] for the
/// requests of an update with a condition.
///
/// ```no_run
/// # fn f(obj: &daos::obj::Object) -> daos::Result<()> {
/// use daos::obj::{Cond, Recx};
/// let data = vec![7u8; 4096];
/// obj.update(b"dkey")
///     .single(b"size", &4096u64.to_le_bytes())
///     .records(b"data", 1, &[Recx::new(0, 4096)], &data)
///     .cond(Cond::DKEY_INSERT)
///     .execute()?;
/// # Ok(()) }
/// ```
#[must_use = "a builder does nothing until execute"]
pub struct Update<'a> {
    obj: &'a Object,
    dkey: &'a [u8],
    items: Vec<UpdateItem<'a>>,
    cond: Cond,
    tx: Option<&'a Tx<'a>>,
}

impl<'a> Update<'a> {
    pub(crate) fn new(obj: &'a Object, dkey: &'a [u8]) -> Update<'a> {
        Update {
            obj,
            dkey,
            items: Vec::new(),
            cond: Cond::NONE,
            tx: None,
        }
    }

    /// Write `value` as the single value of `akey` (`DAOS_IOD_SINGLE`). An
    /// empty value is refused (it would punch the akey; use
    /// [`Object::punch_akeys`]).
    pub fn single(mut self, akey: &'a [u8], value: &'a [u8]) -> Self {
        self.items.push(UpdateItem::Single(akey, value));
        self
    }

    /// Write records of `record_size` bytes at the extents `recxs` of `akey`
    /// (`DAOS_IOD_ARRAY`); `data` holds them in extent order.
    pub fn records(
        mut self,
        akey: &'a [u8],
        record_size: u64,
        recxs: &'a [Recx],
        data: &'a [u8],
    ) -> Self {
        self.items
            .push(UpdateItem::Records(akey, record_size, recxs, data));
        self
    }

    /// Conditional flags.
    pub fn cond(mut self, cond: Cond) -> Self {
        self.cond = cond;
        self
    }

    /// Run inside a transaction.
    pub fn tx(mut self, tx: &'a Tx<'a>) -> Self {
        self.tx = Some(tx);
        self
    }

    /// Run the update.
    pub fn execute(self) -> Result<()> {
        let obj = &self.obj.inner;
        obj.cont.stamp.check()?;
        check_akeys(self.obj, self.items.len(), "an update has 1 to 64 akeys")?;
        let (dkey_int, akey_int) = self.obj.key_types();
        let dkey = Key::new(self.dkey, dkey_int)?;
        let mut akeys = Vec::with_capacity(self.items.len());
        for it in &self.items {
            match it {
                UpdateItem::Single(a, v) => {
                    check_single_value(v.len())?;
                    akeys.push(Key::new(a, akey_int)?);
                }
                UpdateItem::Records(a, size, recxs, data) => {
                    check_records(*size, recxs, data.len())?;
                    akeys.push(Key::new(a, akey_int)?);
                }
            }
        }
        let mut iods = Vec::with_capacity(akeys.len());
        let mut iovs = Vec::with_capacity(akeys.len());
        for (it, k) in self.items.iter().zip(&akeys) {
            match it {
                UpdateItem::Single(_, v) => {
                    iods.push(daos_iod_t {
                        iod_name: k.iov(),
                        iod_type: sys::DAOS_IOD_SINGLE,
                        iod_size: v.len() as u64,
                        iod_flags: 0,
                        iod_nr: 1,
                        iod_recxs: std::ptr::null_mut(),
                    });
                    iovs.push(const_iov(v));
                }
                UpdateItem::Records(_, size, recxs, data) => {
                    iods.push(daos_iod_t {
                        iod_name: k.iov(),
                        iod_type: sys::DAOS_IOD_ARRAY,
                        iod_size: *size,
                        iod_flags: 0,
                        iod_nr: recxs.len() as u32,
                        iod_recxs: recxs.as_ptr() as *mut daos_recx_t,
                    });
                    iovs.push(const_iov(data));
                }
            }
        }
        let mut sgls: Vec<d_sg_list_t> = iovs
            .iter_mut()
            .map(|iov| d_sg_list_t {
                sg_nr: 1,
                sg_nr_out: 0,
                sg_iovs: iov,
            })
            .collect();
        let mut dkey_iov = dkey.iov();
        tx::th(self.tx, &obj.cont, true)?;
        let write = (self.tx.is_some() || self.cond != Cond::NONE).then(|| {
            let of = |it: &UpdateItem<'a>| match *it {
                UpdateItem::Single(_, v) => (v.len(), None),
                UpdateItem::Records(_, size, recxs, data) => (data.len(), Some((size, recxs))),
            };
            Write::update(obj.oid, self.items.iter().map(of))
        });
        if let Some(write) = &write {
            // Before the look at the condition. Without a transaction too, because libdaos
            // can make one of a request with a condition.
            tx::counted(write)?;
        }
        let mut store = |tx: Option<&Tx<'_>>, flags: u64| {
            let th = tx::th(tx, &obj.cont, true)?;
            let _pass = obj.enter()?;
            // SAFETY: live object handle (gate held); the dkey, akeys, iods,
            // recx lists, iovs and sgls all live in the calling frame (or are
            // the caller's borrowed slices) until the blocking call returns;
            // libdaos only reads them on update; ev NULL.
            let rc = tx::call(tx, obj, write.clone(), || unsafe {
                obj.cont.backend.daos_obj_update(
                    obj.oh,
                    th,
                    flags,
                    &mut dkey_iov,
                    iods.len() as u32,
                    iods.as_mut_ptr(),
                    sgls.as_mut_ptr(),
                    std::ptr::null_mut(),
                )
            })?;
            update_result(&obj.cont.native, rc)
        };
        // libdaos refuses the conditions of a punch and of a fetch on an
        // update.
        if !self.cond.only(Cond::ON_UPDATE) || self.cond == Cond::NONE {
            return store(self.tx, self.cond.bits());
        }
        if self.tx.is_none() && self.cond.only(Cond::DKEY_INSERT | Cond::AKEY_INSERT) {
            if let Some(flags) = self.obj.insert_flags() {
                if !self.obj.has_dkey(None, &dkey)? {
                    match store(None, flags) {
                        // Another one has made the dkey. The akeys decide.
                        Err(e) if e.is_already_exists() && !self.cond.has(Cond::DKEY_INSERT) => {}
                        // With one value for a dkey, the servers refuse the other kind
                        // of value before they look at the condition.
                        Err(e)
                            if e.der() == Some(DerCode::NO_PERM)
                                && self.obj.has_dkey(None, &dkey)? => {}
                        r => return r,
                    }
                }
            }
        }
        tx::within(self.tx, &obj.cont, |tx| {
            self.look(tx, &dkey, &akeys)?;
            store(Some(tx), Cond::NONE.bits())
        })
    }

    /// Return the error of the first condition that does not hold.
    fn look(&self, tx: &Tx<'_>, dkey: &Key<'_>, akeys: &[Key<'_>]) -> Result<()> {
        let check = |insert, update, exists: &dyn Fn() -> Result<bool>| {
            let (insert, update) = (self.cond.has(insert), self.cond.has(update));
            let rc = match (insert || update) && exists()? {
                true if insert => EXIST,
                false if update => NONEXIST,
                _ => return Ok(()),
            };
            update_result(&self.obj.inner.cont.native, rc)
        };
        check(Cond::DKEY_INSERT, Cond::DKEY_UPDATE, &|| {
            self.obj.has_dkey(Some(tx), dkey)
        })?;
        for (akey, it) in akeys.iter().zip(&self.items) {
            let kind = match it {
                UpdateItem::Single(..) => Kind::Single,
                UpdateItem::Records(_, _, recxs, _) => Kind::Records(recxs[0].index),
            };
            check(Cond::AKEY_INSERT, Cond::AKEY_UPDATE, &|| {
                self.obj.has_akey(tx, dkey, akey, kind)
            })?;
        }
        Ok(())
    }
}

/// Refuse an empty single value: written, it would punch the akey.
pub(crate) fn check_single_value(len: usize) -> Result<()> {
    if len == 0 {
        return Err(Error::InvalidArgument(
            "a single value must not be empty (use punch_akeys)",
        ));
    }
    Ok(())
}

/// What a `daos_obj_update` that returned or completed with `rc` gives, for
/// the blocking update and an update of a single value through an event
/// queue.
pub(crate) fn update_result(native: &Native, rc: i32) -> Result<()> {
    match rc {
        0 => Ok(()),
        rc => Err(noted(native, Error::daos("daos_obj_update", rc))),
    }
}

fn const_iov(b: &[u8]) -> d_iov_t {
    d_iov_t {
        iov_buf: b.as_ptr() as *mut _,
        iov_buf_len: b.len(),
        iov_len: b.len(),
    }
}

fn mut_iov(b: &mut [u8]) -> d_iov_t {
    d_iov_t {
        iov_buf: b.as_mut_ptr().cast(),
        iov_buf_len: b.len(),
        iov_len: b.len(),
    }
}

enum FetchItem<'a> {
    Single(&'a [u8], &'a mut [u8]),
    Records(&'a [u8], u64, &'a [Recx], &'a mut [u8]),
}

/// Sizes reported by a fetch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchOutput {
    sizes: Vec<u64>,
}

impl FetchOutput {
    /// `iod_size` per akey, in the order added: the size of the single value
    /// (0 when absent), or the record size as DAOS reports it. A record size
    /// above 0 does not show that the requested records exist: it can come
    /// from others of the akey, and holes leave their bytes of the buffer
    /// unchanged.
    pub fn sizes(&self) -> &[u64] {
        &self.sizes
    }
}

/// Builder of one `daos_obj_fetch`. See the [module docs](crate::obj).
///
/// Single values: a buffer at least as large as the value receives it and the
/// reported size says how many bytes; a smaller one gives
/// [`Error::BufferTooSmall`]. A fetch of single values only, all with empty
/// buffers, is a size probe (no data is transferred). Empty and non-empty
/// buffers cannot be mixed in one fetch, and records always need a buffer of
/// the requested size.
#[must_use = "a builder does nothing until execute"]
pub struct Fetch<'a> {
    obj: &'a Object,
    dkey: &'a [u8],
    items: Vec<FetchItem<'a>>,
    cond: Cond,
    tx: Option<&'a Tx<'a>>,
}

impl<'a> Fetch<'a> {
    pub(crate) fn new(obj: &'a Object, dkey: &'a [u8]) -> Fetch<'a> {
        Fetch {
            obj,
            dkey,
            items: Vec::new(),
            cond: Cond::NONE,
            tx: None,
        }
    }

    /// Fetch the single value of `akey` into `buf`.
    pub fn single(mut self, akey: &'a [u8], buf: &'a mut [u8]) -> Self {
        self.items.push(FetchItem::Single(akey, buf));
        self
    }

    /// Fetch records of `record_size` bytes at `recxs` of `akey` into `buf`
    /// (exactly `sum(count) * record_size` bytes). Absent records leave
    /// their bytes of `buf` unchanged.
    pub fn records(
        mut self,
        akey: &'a [u8],
        record_size: u64,
        recxs: &'a [Recx],
        buf: &'a mut [u8],
    ) -> Self {
        self.items
            .push(FetchItem::Records(akey, record_size, recxs, buf));
        self
    }

    /// Conditional flags.
    pub fn cond(mut self, cond: Cond) -> Self {
        self.cond = cond;
        self
    }

    /// Run inside a transaction.
    pub fn tx(mut self, tx: &'a Tx<'a>) -> Self {
        self.tx = Some(tx);
        self
    }

    /// Run the fetch.
    pub fn execute(mut self) -> Result<FetchOutput> {
        let obj = self.obj.inner.clone();
        obj.cont.stamp.check()?;
        check_akeys(self.obj, self.items.len(), "a fetch has 1 to 64 akeys")?;
        let (dkey_int, akey_int) = self.obj.key_types();
        let dkey = Key::new(self.dkey, dkey_int)?;
        let empties = self
            .items
            .iter()
            .filter(|it| matches!(it, FetchItem::Single(_, b) if b.is_empty()))
            .count();
        let probe = empties == self.items.len();
        if empties > 0 && !probe {
            return Err(Error::InvalidArgument(
                "empty and non-empty destination buffers cannot be mixed in one fetch",
            ));
        }
        let mut akeys = Vec::with_capacity(self.items.len());
        let mut caps = Vec::with_capacity(self.items.len());
        for it in &self.items {
            match it {
                FetchItem::Single(a, b) => {
                    akeys.push(Key::new(a, akey_int)?);
                    caps.push(Some(b.len() as u64));
                }
                FetchItem::Records(a, size, recxs, b) => {
                    check_records(*size, recxs, b.len())?;
                    akeys.push(Key::new(a, akey_int)?);
                    caps.push(None);
                }
            }
        }
        let mut iods = Vec::with_capacity(akeys.len());
        let mut iovs = Vec::with_capacity(akeys.len());
        for (it, k) in self.items.iter_mut().zip(&akeys) {
            match it {
                FetchItem::Single(_, b) => {
                    iods.push(daos_iod_t {
                        iod_name: k.iov(),
                        iod_type: sys::DAOS_IOD_SINGLE,
                        iod_size: sys::DAOS_REC_ANY,
                        iod_flags: 0,
                        iod_nr: 1,
                        iod_recxs: std::ptr::null_mut(),
                    });
                    iovs.push(mut_iov(b));
                }
                FetchItem::Records(_, size, recxs, b) => {
                    iods.push(daos_iod_t {
                        iod_name: k.iov(),
                        iod_type: sys::DAOS_IOD_ARRAY,
                        iod_size: *size,
                        iod_flags: 0,
                        iod_nr: recxs.len() as u32,
                        iod_recxs: recxs.as_ptr() as *mut daos_recx_t,
                    });
                    iovs.push(mut_iov(b));
                }
            }
        }
        let mut sgls: Vec<d_sg_list_t> = iovs
            .iter_mut()
            .map(|iov| d_sg_list_t {
                sg_nr: 1,
                sg_nr_out: 0,
                sg_iovs: iov,
            })
            .collect();
        let th = tx::th(self.tx, &obj.cont, false)?;
        let mut dkey_iov = dkey.iov();
        let rc = {
            let _pass = obj.enter()?;
            // SAFETY: live object handle (gate held); dkey, akeys, iods,
            // recx lists, iovs and sgls live in this frame, and the iovs
            // describe the caller's buffers, which stay mutably borrowed
            // until the blocking call returns; sgls NULL for a size probe;
            // ioms NULL; ev NULL.
            unsafe {
                obj.cont.backend.daos_obj_fetch(
                    obj.oh,
                    th,
                    self.cond.bits(),
                    &mut dkey_iov,
                    iods.len() as u32,
                    iods.as_mut_ptr(),
                    if probe {
                        std::ptr::null_mut()
                    } else {
                        sgls.as_mut_ptr()
                    },
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                )
            }
        };
        tx::read(self.tx, &obj, rc);
        let sizes: Vec<u64> = iods.iter().map(|i| i.iod_size).collect();
        fetch_result(&obj.cont.native, rc, &sizes, &caps, probe)?;
        Ok(FetchOutput { sizes })
    }
}

/// What a `daos_obj_fetch` that returned or completed with `rc` gives, from
/// the sizes the library wrote into the iods. `caps` holds the length of
/// the buffer of each single-value akey (`None` for records); a `probe`
/// passed no buffers. The blocking fetch and a fetch of a single value
/// through an event queue use this one mapping.
pub(crate) fn fetch_result(
    native: &Native,
    rc: i32,
    sizes: &[u64],
    caps: &[Option<u64>],
    probe: bool,
) -> Result<()> {
    // A reported single-value size beyond the buffer is "too small", also
    // when libdaos returned 0; a probe reports sizes only.
    let needed = sizes
        .iter()
        .zip(caps)
        .filter_map(|(s, c)| match c {
            Some(cap) if !probe && s > cap => Some(*s),
            _ => None,
        })
        .max();
    if rc == REC2BIG {
        return Err(Error::BufferTooSmall {
            op: "daos_obj_fetch",
            needed: needed.unwrap_or(0),
        });
    }
    if rc != 0 {
        return Err(noted(native, Error::daos("daos_obj_fetch", rc)));
    }
    if let Some(n) = needed {
        return Err(Error::BufferTooSmall {
            op: "daos_obj_fetch",
            needed: n,
        });
    }
    Ok(())
}

/// What [`Object::get_single`] gives for the size of the value that a
/// fetch without an error reported: `None` for 0; for a probe (an empty
/// destination) [`Error::BufferTooSmall`] with the size, otherwise the
/// size.
pub(crate) fn single_value(size: u64, probe: bool) -> Result<Option<usize>> {
    match size {
        0 => Ok(None),
        n if probe => Err(Error::BufferTooSmall {
            op: "daos_obj_fetch",
            needed: n,
        }),
        n => Ok(Some(n as usize)),
    }
}

/// What a fetch of one single value that returned or completed with `rc`
/// gives, with the size the library wrote. `cap` is the length of the
/// destination, or `None` for a size query (no buffers). The mapping of
/// the blocking fetch followed by that of [`Object::get_single`].
#[cfg(feature = "eq")]
pub(crate) fn single_result(
    native: &Native,
    rc: i32,
    size: u64,
    cap: Option<u64>,
) -> Result<Option<usize>> {
    let probe = cap.is_none();
    fetch_result(native, rc, &[size], &[Some(cap.unwrap_or(0))], probe)?;
    single_value(size, probe)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_checks() {
        check_records(4, &[Recx::new(0, 2), Recx::new(10, 1)], 12).unwrap();
        assert!(check_records(0, &[Recx::new(0, 1)], 0).is_err());
        assert!(check_records(1, &[], 0).is_err());
        assert!(check_records(1, &[Recx::new(0, 0)], 0).is_err());
        assert!(check_records(1, &[Recx::new(u64::MAX, 2)], 2).is_err());
        assert!(check_records(u64::MAX, &[Recx::new(0, 2)], 2).is_err());
        assert!(check_records(2, &[Recx::new(0, 2)], 3).is_err());
        assert_eq!((Cond::DKEY_INSERT | Cond::AKEY_FETCH).bits(), 2 | 64);
    }
}
