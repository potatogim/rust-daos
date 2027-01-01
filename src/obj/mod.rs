// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! DAOS objects: identifiers, classes and the object API.
//!
//! An object holds dkeys; each dkey holds akeys; each akey holds either a
//! single value or an array of fixed-size records. An object is not created:
//! an id that nothing was written to can be opened, and a missing dkey or akey
//! reads as size 0, so the getters return `Option` and a miss is not an error.
//! DAOS refuses to open an id (`DER_INVAL`) whose class it does not know, or
//! whose class has less redundancy than the container asks for. Conditional
//! flags ([`Cond`]) turn a miss into `DER_NONEXIST` when that is wanted.
//!
//! Keys are `&[u8]`. For object types with integer keys
//! ([`ObjectType::dkey_is_u64`], [`ObjectType::akey_is_u64`]) a key is
//! exactly 8 bytes, built with [`u64_key`]; the crate copies it into
//! aligned storage for the call.
//!
//! # One value for a dkey
//!
//! Objects of the key-value and array types (from [`ObjectType::KvHashed`] on)
//! have no akeys on the servers, in pools made with DAOS 2.6 and later. Each
//! dkey has one value there, a single one or records. The name of the akey in a
//! request counts for nothing: a value written under another name replaces the
//! first one, and a fetch under any name finds it. Use one name, such as
//! [`KV_AKEY`](crate::kv::KV_AKEY). What else is different on these objects:
//!
//! - [`Object::akeys`] shows one akey, named `0`, for a single value on the
//!   key-value types and for records on the array types. For a value of the
//!   other kind it shows none, although a fetch finds the value and
//!   [`Object::dkeys`] shows the dkey.
//! - [`Update`] and [`Fetch`] take one akey only, and return
//!   [`Error::InvalidArgument`] for more. The servers would answer such a fetch
//!   with the first akey only and without an error; they refuse the update.
//! - The servers refuse to punch an akey (`DER_INVAL`). Punch the dkey.
//! - [`Object::akeys_in`] lists only in a snapshot transaction, and returns
//!   [`Error::Unsupported`] in any other. The commit of such a listing ends the
//!   engine that holds the dkey (DAOS-20014).
//!
//! # The kind of a value
//!
//! The servers refuse a single value for a key that holds records and the
//! reverse (`DER_NO_PERM`), and records of another size than the stored ones
//! (`DER_INVAL`). A punch does not change that at once: the key can keep its
//! kind and record size until the servers have cleaned up its history. Use
//! another key, or another object, for the new kind.
//!
//! # Buffers
//!
//! [`Update`] and [`Fetch`] take one dkey and up to [`MAX_AKEYS`] akeys.
//! Buffers are borrowed: the I/O descriptors point straight into the
//! caller's slices and nothing is copied. This is sound because every call
//! blocks and the crate never opens a transaction with `DAOS_TF_ZERO_COPY`.
//! A record fetch leaves the buffer untouched where no record exists, and
//! the reported size cannot tell: zero the buffer first when that matters.
//! A builder borrows its slices and transaction and is never `Send`.
//!
//! # Enumeration
//!
//! [`KeyIter`] (and [`TxKeyIter`] inside a transaction) lists keys with an
//! anchor owned by the iterator. The order is unspecified: collect and sort
//! when it matters; [`Object::query_key`] finds the extreme integer key.
//!
//! For an object of an erasure-code class libdaos keeps memory for a listing
//! until it reaches its end, or the end of one group of an object with
//! several. Dropping an iterator early therefore continues the listing for a
//! limited number of calls, and `finish` does so without a limit
//! ([`KeyIter`]). A key of such an object can be returned more than once.
//!
//! These listings are offered on DAOS 2.8 and on 2.6.4 and 2.6.5, and were
//! run on 2.8.1 and 2.6.4. On an older library they are
//! [`Error::Unsupported`]. Some key types are refused everywhere. libdaos
//! would return many keys more than once for lexical keys (`DkeyLexical`,
//! `MultiLexical` and `KvLexical` for dkeys, `AkeyLexical` and
//! `MultiLexical` for akeys) and for integer akeys under other dkeys
//! (`AkeyUint64`), and it can end the process on other akeys under integer
//! dkeys (`DkeyUint64`, `KvUint64` and the array types).
//!
//! ```no_run
//! # fn main() -> daos::Result<()> {
//! use daos::obj::{ClassHints, ObjectClass, ObjectType, OpenMode};
//! unsafe { daos::init(&daos::InitOptions::default())? };
//! let cont = daos::Container::open("tank", "objects")?;
//! let oids = cont.oid_allocator();
//! let oid = oids.next(ObjectType::MultiHashed, ObjectClass::UNKNOWN, ClassHints::default())?;
//! let obj = cont.object(oid, OpenMode::ReadWrite)?;
//! obj.put_single(None, b"user-1", b"name", b"Ada")?;
//! assert_eq!(obj.get_single_vec(None, b"user-1", b"name")?.as_deref(), Some(&b"Ada"[..]));
//! for dkey in obj.dkeys()? {
//!     println!("{:?}", dkey?);
//! }
//! # Ok(()) }
//! ```

mod alloc;
mod exists;
mod handle;
mod io;
mod key;
mod list;
mod oid;

pub use alloc::OidAllocator;
pub use io::{Cond, Fetch, FetchOutput, Recx, Update, MAX_AKEYS};
pub use key::{key_u64, u64_key};
pub use list::{
    KeyBatch, KeyIter, TxKeyIter, DEFAULT_BATCH_BYTES, DEFAULT_BATCH_KEYS, DEFAULT_MAX_KEY_BUFFER,
};
pub use oid::{
    ClassHints, ClassRedundancy, Geometry, ObjectClass, ObjectId, ObjectType, Redundancy, Sharding,
};

pub(crate) use exists::insert_flags;
pub(crate) use handle::ObjInner;
#[cfg(feature = "eq")]
pub(crate) use io::{check_single_value, single_result, update_result};
use key::Key;
#[cfg(feature = "eq")]
pub(crate) use key::OwnedKey;
pub(crate) use list::{Cursor, ListKind};
#[cfg(test)]
pub(crate) use oid::probe_lines;

use std::fmt;
use std::sync::Arc;

use crate::conn::{require, ContConn};
use crate::cont::Container;
use crate::error::{Error, Result};
use crate::gate::Pass;
use crate::handles::Kind;
use crate::sys::api::Group;
use crate::sys::{self, daos_handle_t, daos_key_t, daos_recx_t};
use crate::tx::{self, Tx};
use oid::Placement;

/// Open mode of an object (`DAOS_OO_*`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum OpenMode {
    /// Shared read (`DAOS_OO_RO`).
    ReadOnly,
    /// Shared read and write (`DAOS_OO_RW`).
    #[default]
    ReadWrite,
    /// Read and write with the flag `DAOS_OO_EXCL`. It keeps nobody out: the
    /// clients of DAOS 2.6.4 and 2.8.1 and the in-memory backend let others
    /// open and change the object meanwhile. Programs that need a single
    /// writer arrange that among themselves.
    Exclusive,
}

impl OpenMode {
    pub(crate) fn bits(self) -> u32 {
        match self {
            OpenMode::ReadOnly => sys::DAOS_OO_RO,
            OpenMode::ReadWrite => sys::DAOS_OO_RW,
            OpenMode::Exclusive => sys::DAOS_OO_RW | sys::DAOS_OO_EXCL,
        }
    }
}

/// An open object (`daos_obj_open`). Cheap to clone; `Send + Sync`; every
/// call blocks.
///
/// The handle is closed (`daos_obj_close`) when its last user lets go of it: a
/// clone, or an operation of an event queue. [`Object::close`] reports the
/// error when it is that last user. After [`Container::close`] calls that need
/// the handle return [`Error::Closed`].
#[derive(Clone)]
pub struct Object {
    pub(crate) inner: Arc<ObjInner>,
}

impl fmt::Debug for Object {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Object")
            .field("oid", &self.inner.oid)
            .finish()
    }
}

/// Which extreme [`Object::query_key`] looks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Extreme {
    /// The largest key or index (`DAOS_GET_MAX`).
    Max,
    /// The smallest (`DAOS_GET_MIN`).
    Min,
}

/// A key level of [`KeyQuery`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum KeyLevel {
    /// Find the extreme key of this level.
    ///
    /// For the dkey this is offered where the answer of the library can be
    /// relied on: on an object without redundancy or a replicated one that
    /// has one group or at most two shards in all (`S2` among them), by a
    /// class the crate knows from the id. Any other object, every
    /// erasure-code object and every id of an unknown class included, is
    /// [`Error::Unsupported`]: an object spread over several groups with
    /// more shards can be asked through a path of the library that reports
    /// a key 0 that does not exist. Such an object
    /// can be listed with [`Object::dkeys`] (one of an erasure-code class
    /// with a library of DAOS 2.6.4 or newer), or the caller keeps the
    /// highest key itself.
    ///
    /// On an object of one group whose id shows three or more shards, or
    /// does not show their number (`RP_XSF`), the dkey is found only
    /// without a transaction or in a snapshot transaction, and is
    /// `Unsupported` in any other transaction: the library can answer
    /// such a query without fixing the epoch of the transaction.
    ///
    /// For the akey: together with a dkey that is found too, and without
    /// the extent. An akey is not found under a given dkey (the library
    /// does not return it), nor together with the extent (the servers
    /// pass over a dkey whose extreme akey holds a single value).
    Find,
    /// Use this key.
    Given(u64),
}

/// Query of [`Object::query_key`]. Integer keys only (as `daos_obj_query_key`
/// documents). The record extent of a byte akey is found with
/// [`Object::query_recx`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct KeyQuery {
    /// Largest or smallest.
    pub which: Extreme,
    /// The dkey level.
    pub dkey: KeyLevel,
    /// The akey level; `None` when only the dkey is wanted.
    pub akey: Option<KeyLevel>,
    /// Also find the extreme record extent of the akey.
    pub recx: bool,
}

impl KeyQuery {
    /// Find the extreme dkey only.
    pub fn dkey(which: Extreme) -> KeyQuery {
        KeyQuery {
            which,
            dkey: KeyLevel::Find,
            akey: None,
            recx: false,
        }
    }

    /// Set the akey level. A given akey narrows the search for the dkey
    /// only together with [`KeyQuery::recx`]: without the extent the
    /// extreme dkey of the object is the answer, whatever akeys it has.
    pub fn akey(mut self, level: KeyLevel) -> KeyQuery {
        self.akey = Some(level);
        self
    }

    /// Set the dkey level.
    pub fn with_dkey(mut self, level: KeyLevel) -> KeyQuery {
        self.dkey = level;
        self
    }

    /// Also find the extreme record extent (needs an akey level).
    pub fn recx(mut self, yes: bool) -> KeyQuery {
        self.recx = yes;
        self
    }
}

/// Result of [`Object::query_key`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct KeyQueryResult {
    /// The dkey (found or given).
    pub dkey: u64,
    /// The akey, when an akey level was asked for.
    pub akey: Option<u64>,
    /// The extent, when asked for.
    pub recx: Option<Recx>,
}

const DER_NONEXIST: i32 = -1005;
const DER_REC2BIG: i32 = -2013;

impl Object {
    /// The object id.
    pub fn id(&self) -> ObjectId {
        self.inner.oid
    }

    /// The object handle cookie, for diagnostics and logs. Valid only while
    /// the object is open; must not be closed by the caller.
    pub fn as_raw(&self) -> u64 {
        self.inner.oh.cookie
    }

    /// (dkey is an integer, akey is an integer) for this object's type.
    pub(crate) fn key_types(&self) -> (bool, bool) {
        let ty = self.inner.oid.object_type();
        (
            ty.is_some_and(ObjectType::dkey_is_u64),
            ty.is_some_and(ObjectType::akey_is_u64),
        )
    }

    /// `key` as the library gets it on a call of this object: a dkey when
    /// `dkey`, otherwise an akey. The checks of the blocking calls: not
    /// empty, and 8 bytes for a level whose keys are integers, which are
    /// kept as an integer.
    #[cfg(feature = "eq")]
    pub(crate) fn owned_key(&self, key: &[u8], dkey: bool) -> Result<OwnedKey> {
        let (dkey_int, akey_int) = self.key_types();
        let k = Key::new(key, if dkey { dkey_int } else { akey_int })?;
        Ok(k.to_owned_key())
    }

    /// Start an update of `dkey` (see [`Update`]).
    pub fn update<'a>(&'a self, dkey: &'a [u8]) -> Update<'a> {
        Update::new(self, dkey)
    }

    /// Start a fetch of `dkey` (see [`Fetch`]).
    pub fn fetch<'a>(&'a self, dkey: &'a [u8]) -> Fetch<'a> {
        Fetch::new(self, dkey)
    }

    /// Write the single value of `dkey`/`akey`.
    pub fn put_single(
        &self,
        tx: Option<&Tx<'_>>,
        dkey: &[u8],
        akey: &[u8],
        value: &[u8],
    ) -> Result<()> {
        let u = self.update(dkey).single(akey, value);
        match tx {
            Some(t) => with_tx_update(u, t),
            None => u.execute(),
        }
    }

    /// Read the single value of `dkey`/`akey` into `buf` (one
    /// `daos_obj_fetch`). `None` when there is no value (absent and empty
    /// cannot be told apart), `Some(len)` otherwise. A value larger than `buf`
    /// is [`Error::BufferTooSmall`] with the needed size (0 when the library
    /// did not report it). An empty `buf` asks for the size only: `None`, or
    /// `BufferTooSmall`. [`Object::single_size`] returns the size as a result.
    pub fn get_single(
        &self,
        tx: Option<&Tx<'_>>,
        dkey: &[u8],
        akey: &[u8],
        buf: &mut [u8],
    ) -> Result<Option<usize>> {
        // An empty buffer makes the fetch a size probe.
        let probe = buf.is_empty();
        let f = self.fetch(dkey).single(akey, buf);
        let out = match tx {
            Some(t) => with_tx_fetch(f, t)?,
            None => f.execute()?,
        };
        io::single_value(out.sizes()[0], probe)
    }

    /// Read the single value into a new `Vec`: a size probe, then the read
    /// (repeated, up to 3 times, when the value grew in between).
    pub fn get_single_vec(
        &self,
        tx: Option<&Tx<'_>>,
        dkey: &[u8],
        akey: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        let mut size = match self.single_size(tx, dkey, akey)? {
            None => return Ok(None),
            Some(n) => n,
        };
        for _ in 0..3 {
            let len = usize::try_from(size)
                .map_err(|_| Error::InvalidArgument("value larger than the address space"))?;
            let mut v = vec![0u8; len];
            match self.get_single(tx, dkey, akey, &mut v) {
                Ok(None) => return Ok(None),
                Ok(Some(n)) => {
                    v.truncate(n);
                    return Ok(Some(v));
                }
                Err(Error::BufferTooSmall { needed, .. }) if needed > size => size = needed,
                Err(e) => return Err(e),
            }
        }
        Err(Error::BufferTooSmall {
            op: "daos_obj_fetch",
            needed: size,
        })
    }

    /// Size of the single value (`iod_size` with `DAOS_REC_ANY` and no
    /// buffer); `None` when there is no value.
    pub fn single_size(
        &self,
        tx: Option<&Tx<'_>>,
        dkey: &[u8],
        akey: &[u8],
    ) -> Result<Option<u64>> {
        let mut empty: [u8; 0] = [];
        let f = self.fetch(dkey).single(akey, &mut empty);
        let out = match tx {
            Some(t) => with_tx_fetch(f, t)?,
            None => f.execute()?,
        };
        Ok(match out.sizes()[0] {
            0 => None,
            n => Some(n),
        })
    }

    /// Write `data` as records of `record_size` bytes from index `start`.
    pub fn write_records(
        &self,
        tx: Option<&Tx<'_>>,
        dkey: &[u8],
        akey: &[u8],
        record_size: u64,
        start: u64,
        data: &[u8],
    ) -> Result<()> {
        let recx = [self.records_recx(record_size, start, data.len())?];
        let u = self.update(dkey).records(akey, record_size, &recx, data);
        match tx {
            Some(t) => with_tx_update(u, t),
            None => u.execute(),
        }
    }

    /// Read records of `record_size` bytes from index `start` into `buf`.
    /// Absent records leave their bytes of `buf` unchanged.
    pub fn read_records(
        &self,
        tx: Option<&Tx<'_>>,
        dkey: &[u8],
        akey: &[u8],
        record_size: u64,
        start: u64,
        buf: &mut [u8],
    ) -> Result<()> {
        let recx = [self.records_recx(record_size, start, buf.len())?];
        let f = self.fetch(dkey).records(akey, record_size, &recx, buf);
        match tx {
            Some(t) => with_tx_fetch(f, t).map(|_| ()),
            None => f.execute().map(|_| ()),
        }
    }

    fn records_recx(&self, record_size: u64, start: u64, len: usize) -> Result<Recx> {
        if record_size == 0 || len as u64 % record_size != 0 || len == 0 {
            return Err(Error::InvalidArgument(
                "the buffer length must be a non-zero multiple of the record size",
            ));
        }
        Ok(Recx::new(start, len as u64 / record_size))
    }

    /// The dkeys (see [`KeyIter`]). For objects of an erasure-code class
    /// [`Error::Unsupported`] with a library older than DAOS 2.6.4, and for
    /// lexical dkeys (see the [module docs](crate::obj#enumeration)).
    ///
    /// On an object of an erasure-code class libdaos can return a key more
    /// than once. If the keys do not change meanwhile and the listing
    /// completes without an error, every key is returned. Collect into a set
    /// when repeats matter.
    pub fn dkeys(&self) -> Result<KeyIter> {
        Ok(KeyIter {
            cur: Cursor::open(self.inner.clone(), ListKind::Dkeys)?,
        })
    }

    /// The akeys of `dkey`; otherwise as [`Object::dkeys`]. For objects of
    /// an erasure-code class [`Error::Unsupported`] for lexical akeys and
    /// when only one of dkeys and akeys are integers.
    pub fn akeys(&self, dkey: &[u8]) -> Result<KeyIter> {
        let k = Key::new(dkey, self.key_types().0)?.to_owned_key();
        Ok(KeyIter {
            cur: Cursor::open(self.inner.clone(), ListKind::Akeys(k))?,
        })
    }

    /// The dkeys as seen by a transaction; otherwise as [`Object::dkeys`].
    pub fn dkeys_in<'tx>(&self, tx: &'tx Tx<'tx>) -> Result<TxKeyIter<'tx>> {
        tx.handle_for(&self.inner.cont, false)?;
        Ok(TxKeyIter {
            cur: Cursor::open(self.inner.clone(), ListKind::Dkeys)?,
            tx,
        })
    }

    /// The akeys of `dkey` as seen by a transaction; otherwise as
    /// [`Object::akeys`]. For objects that have [one value for a
    /// dkey](crate::obj#one-value-for-a-dkey) [`Error::Unsupported`], except in
    /// a snapshot transaction.
    pub fn akeys_in<'tx>(&self, tx: &'tx Tx<'tx>, dkey: &[u8]) -> Result<TxKeyIter<'tx>> {
        tx.handle_for(&self.inner.cont, false)?;
        // The commit sends a listing again, as a fetch without akeys. In a
        // snapshot transaction nothing is sent.
        let ty = self.inner.oid.object_type();
        if !tx.is_snapshot() && ty.is_some_and(ObjectType::one_value) {
            return Err(Error::Unsupported {
                what:
                    "listing the akeys of an object of a key-value or array type in a transaction",
            });
        }
        let k = Key::new(dkey, self.key_types().0)?.to_owned_key();
        Ok(TxKeyIter {
            cur: Cursor::open(self.inner.clone(), ListKind::Akeys(k))?,
            tx,
        })
    }

    /// The checks every call makes first, in this order: fork stamp,
    /// handle state (the container gate, held until the pass drops), then
    /// the transaction.
    fn begin(&self, tx: Option<&Tx<'_>>, write: bool) -> Result<(daos_handle_t, Pass<'_>)> {
        self.inner.cont.stamp.check()?;
        let pass = self.inner.enter()?;
        let th = tx::th(tx, &self.inner.cont, write)?;
        Ok((th, pass))
    }

    fn call(
        &self,
        tx: Option<&Tx<'_>>,
        write: bool,
        f: impl FnOnce(daos_handle_t) -> i32,
    ) -> Result<i32> {
        let (th, _pass) = self.begin(tx, write)?;
        let rc = f(th);
        tx::note(tx, rc);
        Ok(rc)
    }

    /// Punch the whole object (`daos_obj_punch`).
    pub fn punch(&self, tx: Option<&Tx<'_>>) -> Result<()> {
        let inner = &self.inner;
        // SAFETY: live handle (gate held in `call`); ev NULL.
        let rc = self.call(tx, true, |th| unsafe {
            inner
                .cont
                .backend
                .daos_obj_punch(inner.oh, th, 0, std::ptr::null_mut())
        })?;
        ok(&inner.cont, "daos_obj_punch", rc)
    }

    /// Punch dkeys (`daos_obj_punch_dkeys`). An empty list makes no call
    /// (after the fork, handle and transaction checks).
    ///
    /// libdaos punches one dkey per call, so this makes one call per key,
    /// in the order of the list, after every key of the list was checked
    /// (an invalid key is [`Error::InvalidArgument`] and nothing was
    /// punched). The first call that fails ends the loop and its error is
    /// returned. Without a transaction the keys before it are punched and
    /// stay punched. Inside a transaction the punches before it are part
    /// of the transaction and a commit would apply them: a caller that
    /// wants all or nothing drops or aborts the transaction on that error.
    pub fn punch_dkeys(&self, tx: Option<&Tx<'_>>, dkeys: &[&[u8]]) -> Result<()> {
        let (th, _pass) = self.begin(tx, true)?;
        if dkeys.is_empty() {
            return Ok(());
        }
        let int = self.key_types().0;
        let keys: Vec<Key<'_>> = dkeys
            .iter()
            .map(|k| Key::new(k, int))
            .collect::<Result<_>>()?;
        for key in &keys {
            self.punch_one_dkey(tx, th, key)?;
        }
        Ok(())
    }

    /// Punch one dkey, with a condition (`daos_obj_punch_dkeys`).
    ///
    /// `cond` is [`Cond::NONE`] or [`Cond::PUNCH`]; any other condition is
    /// [`Error::InvalidArgument`] before any call, because libdaos would
    /// silently ignore it. With [`Cond::PUNCH`] a dkey that does not exist
    /// is a `DER_NONEXIST` error ([`Error::is_not_found`]) and nothing is
    /// punched. [`Cond`] describes how it is looked for.
    ///
    /// Inside a transaction the existence is read from committed data: a
    /// dkey that was committed before is punched with the transaction (a
    /// read in the same transaction still shows it, and it is gone after
    /// the commit), while a dkey first written in the same transaction is
    /// not found.
    pub fn punch_dkey_with(&self, tx: Option<&Tx<'_>>, cond: Cond, dkey: &[u8]) -> Result<()> {
        let (th, pass) = self.begin(tx, true)?;
        punch_condition(cond)?;
        let key = Key::new(dkey, self.key_types().0)?;
        if cond == Cond::NONE {
            return self.punch_one_dkey(tx, th, &key);
        }
        drop(pass);
        tx::within(tx, &self.inner.cont, |tx| {
            if !self.has_dkey(Some(tx), &key)? {
                return ok(&self.inner.cont, "daos_obj_punch_dkeys", DER_NONEXIST);
            }
            let (th, _pass) = self.begin(Some(tx), true)?;
            self.punch_one_dkey(Some(tx), th, &key)
        })
    }

    /// One `daos_obj_punch_dkeys` call for one key. The caller holds the
    /// gate.
    fn punch_one_dkey(&self, tx: Option<&Tx<'_>>, th: daos_handle_t, key: &Key<'_>) -> Result<()> {
        let mut iov = key.iov();
        let inner = &self.inner;
        // SAFETY: live handle (the caller holds the gate); `iov` points
        // into `key` (an aligned integer or the caller's bytes), alive for
        // the call; ev NULL.
        let rc = unsafe {
            inner.cont.backend.daos_obj_punch_dkeys(
                inner.oh,
                th,
                Cond::NONE.bits(),
                1,
                &mut iov,
                std::ptr::null_mut(),
            )
        };
        tx::note(tx, rc);
        ok(&inner.cont, "daos_obj_punch_dkeys", rc)
    }

    /// Punch akeys of `dkey` (`daos_obj_punch_akeys`). An empty list makes
    /// no call (after the fork, handle and transaction checks).
    pub fn punch_akeys(&self, tx: Option<&Tx<'_>>, dkey: &[u8], akeys: &[&[u8]]) -> Result<()> {
        self.punch_akeys_with(tx, Cond::NONE, dkey, akeys)
    }

    /// Punch akeys of `dkey`, with a condition (`daos_obj_punch_akeys`).
    /// An empty list makes no call (after the fork, handle and transaction
    /// checks and the check of `cond`).
    ///
    /// `cond` is [`Cond::NONE`] or [`Cond::PUNCH`]; any other condition is
    /// [`Error::InvalidArgument`] before any call. With [`Cond::PUNCH`] an
    /// akey that does not exist is a `DER_NONEXIST` error
    /// ([`Error::is_not_found`]) and none of the list is punched. [`Cond`]
    /// describes how they are looked for.
    ///
    /// Inside a transaction the existence is read from committed data, as
    /// for [`Object::punch_dkey_with`].
    pub fn punch_akeys_with(
        &self,
        tx: Option<&Tx<'_>>,
        cond: Cond,
        dkey: &[u8],
        akeys: &[&[u8]],
    ) -> Result<()> {
        let (th, pass) = self.begin(tx, true)?;
        punch_condition(cond)?;
        if akeys.is_empty() {
            return Ok(());
        }
        let (dint, aint) = self.key_types();
        let d = Key::new(dkey, dint)?;
        let keys: Vec<Key<'_>> = akeys
            .iter()
            .map(|k| Key::new(k, aint))
            .collect::<Result<_>>()?;
        if cond == Cond::NONE {
            return self.punch_these_akeys(tx, th, &d, &keys);
        }
        drop(pass);
        tx::within(tx, &self.inner.cont, |tx| {
            for key in &keys {
                if !self.has_akey(tx, &d, key, exists::Kind::Single)? {
                    return ok(&self.inner.cont, "daos_obj_punch_akeys", DER_NONEXIST);
                }
            }
            let (th, _pass) = self.begin(Some(tx), true)?;
            self.punch_these_akeys(Some(tx), th, &d, &keys)
        })
    }

    /// One `daos_obj_punch_akeys` call. The caller holds the gate.
    fn punch_these_akeys(
        &self,
        tx: Option<&Tx<'_>>,
        th: daos_handle_t,
        dkey: &Key<'_>,
        akeys: &[Key<'_>],
    ) -> Result<()> {
        let mut iovs: Vec<daos_key_t> = akeys.iter().map(Key::iov).collect();
        let mut div = dkey.iov();
        let inner = &self.inner;
        // SAFETY: live handle (the caller holds the gate); `div` and `iovs`
        // point into `dkey` and `akeys` (aligned integers or the caller's
        // bytes), alive for the call; ev NULL.
        let rc = unsafe {
            inner.cont.backend.daos_obj_punch_akeys(
                inner.oh,
                th,
                Cond::NONE.bits(),
                &mut div,
                iovs.len() as u32,
                iovs.as_mut_ptr(),
                std::ptr::null_mut(),
            )
        };
        tx::note(tx, rc);
        ok(&inner.cont, "daos_obj_punch_akeys", rc)
    }

    /// Find the largest or smallest integer key, or record extent
    /// (`daos_obj_query_key`). `None` when nothing was found: the object
    /// has no dkey that qualifies, or the given keys hold no record.
    ///
    /// [`Error::InvalidArgument`] for an object whose dkeys are not integers,
    /// for an akey level on one whose akeys are not, and for the extent
    /// without an akey level. Of the other queries only those whose answer
    /// from the library can be relied on are passed on; any other is
    /// [`Error::Unsupported`] and makes no call:
    ///
    /// | dkey | akey | extent | largest or smallest | object |
    /// |---|---|---|---|---|
    /// | found | not asked, or given | no | both | see [`KeyLevel::Find`] |
    /// | found | given | yes | both | see [`KeyLevel::Find`] |
    /// | found | found | no | both | see [`KeyLevel::Find`] |
    /// | given | given | yes | largest | every object |
    /// | given | given | yes | smallest | replicated or without redundancy |
    ///
    /// "Replicated or without redundancy" is read from the object id: an
    /// id of a class the crate does not know is refused in that row, as an
    /// erasure-code one is.
    ///
    /// A query that looks for nothing (dkey given, no akey looked for, no
    /// extent) is passed on, and the library refuses it with `DER_INVAL`.
    ///
    /// The search for both keys together with the extent is refused, and
    /// two calls do not replace it: where the third row is offered, the
    /// extent of exactly the pair of keys it returned can be asked with the
    /// fourth or fifth row, and is `None` when that akey holds a single
    /// value. A dkey further in that holds records under another akey is
    /// not found that way.
    ///
    /// On an object of an erasure-code class only the end of the returned
    /// extent (`index + count`) is exact. Where it starts depends on the
    /// shard that answered: a data shard reports the part inside its last
    /// cell, a parity shard can report a whole stripe range.
    pub fn query_key(&self, tx: Option<&Tx<'_>>, q: KeyQuery) -> Result<Option<KeyQueryResult>> {
        let (th, _pass) = self.begin(tx, false)?;
        let (dint, aint) = self.key_types();
        let mut flags = match q.which {
            Extreme::Max => sys::DAOS_GET_MAX,
            Extreme::Min => sys::DAOS_GET_MIN,
        };
        if !dint {
            return Err(Error::InvalidArgument(
                "query_key needs an object type with integer dkeys",
            ));
        }
        // Keys received back go to aligned locals, never to caller memory.
        let mut dkey_val: u64 = match q.dkey {
            KeyLevel::Find => {
                flags |= sys::DAOS_GET_DKEY;
                0
            }
            KeyLevel::Given(v) => v,
        };
        let mut akey_val: u64 = 0;
        let ask = match q.akey {
            None if q.recx => {
                return Err(Error::InvalidArgument("a record query needs an akey level"))
            }
            None => AkeyAsk::NotAsked,
            Some(_) if !aint => {
                return Err(Error::InvalidArgument(
                    "an akey query needs an object type with integer akeys",
                ))
            }
            Some(KeyLevel::Find) => {
                flags |= sys::DAOS_GET_AKEY;
                AkeyAsk::Found
            }
            Some(KeyLevel::Given(v)) => {
                akey_val = v;
                AkeyAsk::Given
            }
        };
        if q.recx {
            flags |= sys::DAOS_GET_RECX;
        }
        self.check_query(tx, q.which, q.dkey, ask, q.recx)?;
        let mut akey = sys::d_iov_t {
            iov_buf: (&mut akey_val as *mut u64).cast(),
            iov_buf_len: 8,
            iov_len: 8,
        };
        let want_akey = q.akey.is_some();
        let akey_ptr = if want_akey {
            &mut akey as *mut sys::d_iov_t
        } else {
            std::ptr::null_mut()
        };
        // SAFETY: the akey iov points to an aligned u64 local that libdaos
        // may overwrite with the found key and that outlives the call.
        let found = unsafe { self.query_native(tx, th, flags, &mut dkey_val, akey_ptr, q.recx) }?;
        Ok(found.map(|recx| KeyQueryResult {
            dkey: dkey_val,
            akey: want_akey.then_some(akey_val),
            recx,
        }))
    }

    /// The largest or smallest record extent of `akey`, which may be a
    /// byte akey (`daos_obj_query_key` with the akey given). The dkey is an
    /// integer: found ([`KeyLevel::Find`]) or given. Returns the dkey and
    /// the extent, or `None` when nothing was found: no dkey holds records
    /// under the akey, or the given dkey does not.
    ///
    /// Offered for the object types [`ObjectType::DkeyUint64`] and
    /// [`ObjectType::MultiUint64`] (there the akey is 8 bytes). On the
    /// array types and on [`ObjectType::KvUint64`] the servers keep the
    /// value directly under the dkey and do not look at the akey of a
    /// query, so the call is [`Error::Unsupported`] there; the size of an
    /// array is [`Array::size`](crate::array::Array::size).
    ///
    /// Which queries are passed on follows the table of
    /// [`Object::query_key`]: a dkey is found only on the objects named at
    /// [`KeyLevel::Find`]; with a given dkey the largest extent is answered
    /// for every object and the smallest for every object that is not of
    /// an erasure-code class. On an erasure-code object only the end of the
    /// extent (`index + count`) is exact.
    ///
    /// A write made in an open transaction is not seen by a query in that
    /// transaction: DAOS does not read the uncommitted changes of a
    /// transaction back.
    pub fn query_recx(
        &self,
        tx: Option<&Tx<'_>>,
        which: Extreme,
        dkey: KeyLevel,
        akey: &[u8],
    ) -> Result<Option<(u64, Recx)>> {
        let (th, _pass) = self.begin(tx, false)?;
        let (dint, aint) = self.key_types();
        if !dint {
            return Err(Error::InvalidArgument(
                "query_recx needs an object type with integer dkeys",
            ));
        }
        let ty = self.inner.oid.object_type();
        if ty.is_some_and(|t| t.is_array() || t.is_kv()) {
            return Err(Error::Unsupported {
                what: "the record extent of an akey on array and flat key-value object types",
            });
        }
        let key = Key::new(akey, aint)?;
        self.check_query(tx, which, dkey, AkeyAsk::Given, true)?;
        let mut flags = sys::DAOS_GET_RECX
            | match which {
                Extreme::Max => sys::DAOS_GET_MAX,
                Extreme::Min => sys::DAOS_GET_MIN,
            };
        let mut dkey_val = match dkey {
            KeyLevel::Find => {
                flags |= sys::DAOS_GET_DKEY;
                0
            }
            KeyLevel::Given(v) => v,
        };
        let mut akey_iov = key.iov();
        // SAFETY: the akey is given (no `DAOS_GET_AKEY`), so libdaos only
        // reads it; `key` holds the caller's bytes or an aligned copy and
        // lives until the call returned.
        let found =
            unsafe { self.query_native(tx, th, flags, &mut dkey_val, &mut akey_iov, true) }?;
        Ok(found.flatten().map(|recx| (dkey_val, recx)))
    }

    /// Refuse a key query that is not in the table of
    /// [`Object::query_key`].
    fn check_query(
        &self,
        tx: Option<&Tx<'_>>,
        which: Extreme,
        dkey: KeyLevel,
        akey: AkeyAsk,
        extent: bool,
    ) -> Result<()> {
        let tx_kind = match tx {
            None => TxKind::None,
            Some(t) if t.is_snapshot() => TxKind::Snapshot,
            Some(_) => TxKind::Ordinary,
        };
        let dkey_found = matches!(dkey, KeyLevel::Find);
        let place = self.inner.oid.placement();
        if query_allowed(place, tx_kind, which, dkey_found, akey, extent) {
            Ok(())
        } else {
            Err(Error::Unsupported {
                what: "this key query on this object (see Object::query_key)",
            })
        }
    }

    /// One `daos_obj_query_key` call and the reading of its result:
    /// `None` when nothing was found, else the extent when one was asked.
    /// The dkey goes through `dkey_val`, in and out.
    ///
    /// libdaos reports "nothing found" as success: a dkey that was looked
    /// for comes back with length 0 (a found one has length 8, also the
    /// key 0), and an extent that was asked for comes back without
    /// records.
    ///
    /// # Safety
    ///
    /// `akey` is null or points to a key iov that is valid for the call;
    /// with `DAOS_GET_AKEY` in `flags` its buffer is an aligned, writable
    /// `u64`.
    unsafe fn query_native(
        &self,
        tx: Option<&Tx<'_>>,
        th: daos_handle_t,
        flags: u64,
        dkey_val: &mut u64,
        akey: *mut sys::d_iov_t,
        extent: bool,
    ) -> Result<Option<Option<Recx>>> {
        let mut dkey = sys::d_iov_t {
            iov_buf: (dkey_val as *mut u64).cast(),
            iov_buf_len: 8,
            iov_len: 8,
        };
        let mut recx = daos_recx_t::default();
        let inner = &self.inner;
        // SAFETY: live handle (the caller holds the gate); the dkey iov
        // points to an aligned u64 that libdaos may overwrite with the
        // found key; the akey as the caller promises; recx is a local; ev
        // NULL.
        let rc = unsafe {
            inner.cont.backend.daos_obj_query_key(
                inner.oh,
                th,
                flags,
                &mut dkey,
                akey,
                if extent {
                    &mut recx
                } else {
                    std::ptr::null_mut()
                },
                std::ptr::null_mut(),
            )
        };
        tx::note(tx, rc);
        // Not a result libdaos is seen to return for this call; kept so
        // that a library that does is not reported as an error.
        if rc == DER_NONEXIST {
            return Ok(None);
        }
        ok(&inner.cont, "daos_obj_query_key", rc)?;
        if flags & sys::DAOS_GET_DKEY != 0 && dkey.iov_len == 0 {
            return Ok(None);
        }
        if extent && recx.rx_nr == 0 {
            return Ok(None);
        }
        Ok(Some(extent.then(|| Recx::new(recx.rx_idx, recx.rx_nr))))
    }

    /// The largest integer dkey, or `None` for an object without dkeys.
    /// [`Error::InvalidArgument`] for an object type whose dkeys are not
    /// integers, [`Error::Unsupported`] for an object that cannot be asked for
    /// its dkey (see [`KeyLevel::Find`]).
    pub fn max_dkey_u64(&self, tx: Option<&Tx<'_>>) -> Result<Option<u64>> {
        Ok(self
            .query_key(tx, KeyQuery::dkey(Extreme::Max))?
            .map(|r| r.dkey))
    }

    /// The extent with the highest index of `dkey`/`akey` (integer keys),
    /// or `None` when the two keys hold no record. On an object of an
    /// erasure-code class only its end (`index + count`) is exact (see
    /// [`Object::query_key`]).
    pub fn max_recx(&self, tx: Option<&Tx<'_>>, dkey: u64, akey: u64) -> Result<Option<Recx>> {
        let q = KeyQuery::dkey(Extreme::Max)
            .with_dkey(KeyLevel::Given(dkey))
            .akey(KeyLevel::Given(akey))
            .recx(true);
        Ok(self.query_key(tx, q)?.and_then(|r| r.recx))
    }

    /// Close the handle when this is the last clone, reporting errors.
    pub fn close(self) -> Result<()> {
        ObjInner::close(self.inner)
    }
}

/// The conditions a punch takes: none, or [`Cond::PUNCH`]. libdaos ignores
/// every other condition bit on a punch, so it is refused here.
fn punch_condition(cond: Cond) -> Result<()> {
    if cond == Cond::NONE || cond == Cond::PUNCH {
        Ok(())
    } else {
        Err(Error::InvalidArgument(
            "a punch takes Cond::NONE or Cond::PUNCH",
        ))
    }
}

/// The transaction a key query is made in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TxKind {
    /// No transaction.
    None,
    /// A snapshot transaction: its epoch is fixed.
    Snapshot,
    /// Any other transaction.
    Ordinary,
}

/// What a key query wants of the akey level.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AkeyAsk {
    /// No akey is passed.
    NotAsked,
    /// The caller gives the akey.
    Given,
    /// The largest or smallest akey is looked for.
    Found,
}

/// Whether a key query is passed to the library: only where its answer can
/// be relied on.
///
/// Looking for the dkey. libdaos may send such a query as one collective
/// request, and there a target without a result reports a dkey 0 that does
/// not exist. So the dkey is looked for only where that cannot give a
/// wrong answer: on an object without redundancy or a replicated one that
/// has one group (one target is asked, on either path), or at most two
/// shards (never asked collectively). The reply of a collective request to
/// one target does not fix the epoch of a transaction, so an object of one
/// group with more than two shards, or with a number the id does not show,
/// is asked without a transaction or in a snapshot transaction only. An
/// akey cannot be looked for together with the extent: the servers pass
/// over a dkey whose extreme akey holds a single value.
///
/// Given dkey. An akey that is looked for under a given dkey is never
/// written back. The smallest extent of an erasure-code object comes back
/// empty.
fn query_allowed(
    place: Placement,
    tx: TxKind,
    which: Extreme,
    dkey_found: bool,
    akey: AkeyAsk,
    extent: bool,
) -> bool {
    if dkey_found {
        let Placement::Plain { groups, shards } = place else {
            return false;
        };
        let never_collective = shards.is_some_and(|s| s <= 2);
        if !never_collective && (groups != 1 || tx == TxKind::Ordinary) {
            return false;
        }
        return match (akey, extent) {
            (AkeyAsk::NotAsked, false) | (AkeyAsk::Given, _) | (AkeyAsk::Found, false) => true,
            (AkeyAsk::NotAsked, true) | (AkeyAsk::Found, true) => false,
        };
    }
    match (akey, extent) {
        (AkeyAsk::Found, _) => false,
        (AkeyAsk::Given, true) => {
            matches!(which, Extreme::Max) || matches!(place, Placement::Plain { .. })
        }
        // Nothing is asked for: libdaos answers that itself.
        _ => true,
    }
}

fn ok(cont: &ContConn, op: &'static str, rc: i32) -> Result<()> {
    match rc {
        0 => Ok(()),
        DER_REC2BIG => Err(Error::BufferTooSmall { op, needed: 0 }),
        rc => Err(cont.noted(Error::daos(op, rc))),
    }
}

// The builders take `&'a Tx<'a>`; the convenience methods take any
// `&Tx<'_>`, so the lifetimes are tied here.
fn with_tx_update(u: Update<'_>, t: &Tx<'_>) -> Result<()> {
    u.tx(t).execute()
}

fn with_tx_fetch(f: Fetch<'_>, t: &Tx<'_>) -> Result<FetchOutput> {
    f.tx(t).execute()
}

impl Container {
    /// Open an object (`daos_obj_open`). Any object type may be opened
    /// through the object API.
    pub fn object(&self, oid: ObjectId, mode: OpenMode) -> Result<Object> {
        require(self.backend(), Group::Object)?;
        let conn = &self.conn;
        let _pass = conn.enter()?;
        let mut oh = daos_handle_t::default();
        // SAFETY: live container handle (gate held); oid by value; out-pointer
        // to a local; ev NULL.
        let rc = unsafe {
            conn.backend.daos_obj_open(
                conn.coh,
                oid.raw(),
                mode.bits(),
                &mut oh,
                std::ptr::null_mut(),
            )
        };
        if rc != 0 {
            return Err(conn.noted(Error::daos("daos_obj_open", rc)));
        }
        Ok(Object {
            inner: Arc::new(ObjInner::new(conn.clone(), oh, oid, Kind::Object)),
        })
    }

    /// Reserve `count` object ids unique in this container
    /// (`daos_cont_alloc_oids`); returns the first. The values are for the
    /// `lo` half of an [`ObjectId`].
    ///
    /// 0 is never among them. DAOS numbers the objects of a new container
    /// from 0, but in a POSIX container DFS has its superblock and its root
    /// directory in objects with `lo` 0. A range that begins at 0 is given up
    /// and another one of the same size reserved.
    pub fn alloc_oids(&self, count: u64) -> Result<u64> {
        require(self.backend(), Group::Object)?;
        if count == 0 {
            return Err(Error::InvalidArgument("count must not be 0"));
        }
        match self.reserve_oids(count)? {
            0 => self.reserve_oids(count),
            first => Ok(first),
        }
    }

    /// One call of `daos_cont_alloc_oids`.
    fn reserve_oids(&self, count: u64) -> Result<u64> {
        let _pass = self.conn.enter()?;
        let mut first = 0u64;
        // SAFETY: live container handle; out-pointer to a local; ev NULL.
        let rc = unsafe {
            self.backend()
                .daos_cont_alloc_oids(self.coh(), count, &mut first, std::ptr::null_mut())
        };
        if rc != 0 {
            return Err(self.conn.noted(Error::daos_at(
                "daos_cont_alloc_oids",
                rc,
                self.conn.target(),
            )));
        }
        Ok(first)
    }

    /// Encode type and class into an object id (`daos_obj_generate_oid`).
    /// `lo` and the low 32 bits of `hi` are the caller's; DAOS writes the
    /// upper 32 bits. With [`ObjectClass::UNKNOWN`] the class is chosen from
    /// the container's redundancy factor and the hints (the result differs
    /// between DAOS 2.6 and 2.8 defaults).
    ///
    /// Leave out `lo` 0. In a POSIX container it can be the superblock
    /// (`hi32` 0) or the root directory (`hi32` 1) of DFS, in a Python
    /// container the root dictionary of PyDAOS; writing to them or punching
    /// them damages the container.
    pub fn generate_oid(
        &self,
        lo: u64,
        hi32: u32,
        ty: ObjectType,
        class: ObjectClass,
        hints: ClassHints,
    ) -> Result<ObjectId> {
        require(self.backend(), Group::Object)?;
        let _pass = self.conn.enter()?;
        let mut oid = sys::daos_obj_id_t {
            lo,
            hi: u64::from(hi32),
        };
        // SAFETY: live container handle; in/out pointer to a local.
        let rc = unsafe {
            self.backend().daos_obj_generate_oid2(
                self.coh(),
                &mut oid,
                ty.value(),
                class.id(),
                hints.bits(),
                0,
            )
        };
        if rc != 0 {
            return Err(self.conn.noted(Error::daos_at(
                "daos_obj_generate_oid",
                rc,
                self.conn.target(),
            )));
        }
        Ok(ObjectId::new(oid.lo, oid.hi))
    }

    /// An allocator of unique object ids for this container (ranges from
    /// `daos_cont_alloc_oids`, 1024 at a time).
    pub fn oid_allocator(&self) -> OidAllocator {
        OidAllocator::new(self.clone())
    }
}

// Object and OidAllocator are Send and Sync; KeyIter is Send (crate docs,
// "Threads").
const _: () = {
    const fn send_sync<T: Send + Sync>() {}
    const fn send<T: Send>() {}
    send_sync::<Object>();
    send_sync::<OidAllocator>();
    send::<KeyIter>();
};

#[cfg(test)]
mod tests {
    use super::*;

    /// The classes an id can show, as the table of `Object::query_key`
    /// groups them.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Shape {
        /// At most two shards: never asked collectively.
        TwoShards,
        /// One group with more shards, or with a number the id does not
        /// show.
        Single,
        /// Several groups and more than two shards.
        Spread,
        /// Erasure code, and ids this crate cannot place.
        ErasureCode,
    }

    #[test]
    fn query_rule_table() {
        const MULTI: u32 = 4;
        let id = |ord: u32, groups: u32| ObjectId::encode(1, 0, MULTI, ord, groups);
        let ids = [
            // S1, S2, RP_2G1, and two replicas written the old way.
            (id(1, 1), Shape::TwoShards),
            (id(1, 2), Shape::TwoShards),
            (id(8, 1), Shape::TwoShards),
            (id(0, 15), Shape::TwoShards),
            // RP_3G1, RP_6G1, three replicas written the old way, RP_XSF.
            (id(9, 1), Shape::Single),
            (id(12, 1), Shape::Single),
            (id(0, 16), Shape::Single),
            (id(0, 80), Shape::Single),
            // RP_2G2, S4, SX on 48 targets.
            (id(8, 2), Shape::Spread),
            (id(1, 4), Shape::Spread),
            (id(1, 48), Shape::Spread),
            // EC_2P1G1; an erasure-code value without known cell counts; a
            // value outside every range; no class at all.
            (id(sys::OR_RS_2P1, 1), Shape::ErasureCode),
            (id(49, 1), Shape::ErasureCode),
            (id(60, 1), Shape::ErasureCode),
            (id(0, 51), Shape::ErasureCode),
        ];
        assert_eq!(
            id(0, 80).placement(),
            Placement::Plain {
                groups: 1,
                shards: None
            }
        );
        assert_eq!(id(60, 1).placement(), Placement::Unknown);
        assert_eq!(id(49, 1).placement(), Placement::ErasureCode);
        let txs = [TxKind::None, TxKind::Snapshot, TxKind::Ordinary];
        let asks = [AkeyAsk::NotAsked, AkeyAsk::Given, AkeyAsk::Found];
        let mut checked = 0;
        for (oid, group) in ids {
            for tx in txs {
                for which in [Extreme::Max, Extreme::Min] {
                    for ask in asks {
                        for extent in [false, true] {
                            // An extent needs an akey level: refused before
                            // the rule is asked.
                            if ask == AkeyAsk::NotAsked && extent {
                                continue;
                            }
                            // The dkey is looked for (rows 1 to 3).
                            let row = !(ask == AkeyAsk::Found && extent);
                            let want = match group {
                                Shape::TwoShards => row,
                                Shape::Single => row && tx != TxKind::Ordinary,
                                Shape::Spread | Shape::ErasureCode => false,
                            };
                            let got = query_allowed(oid.placement(), tx, which, true, ask, extent);
                            assert_eq!(
                                got, want,
                                "{oid:?} {group:?} {tx:?} {which:?} dkey found, {ask:?} {extent}"
                            );
                            // The dkey is given (rows 4 and 5).
                            let want = match (ask, extent) {
                                (AkeyAsk::Found, _) => false,
                                (AkeyAsk::Given, true) => {
                                    which == Extreme::Max || group != Shape::ErasureCode
                                }
                                // Nothing is asked for; the library answers.
                                _ => true,
                            };
                            let got = query_allowed(oid.placement(), tx, which, false, ask, extent);
                            assert_eq!(
                                got, want,
                                "{oid:?} {group:?} {tx:?} {which:?} dkey given, {ask:?} {extent}"
                            );
                            checked += 2;
                        }
                    }
                }
            }
        }
        assert_eq!(checked, 15 * 3 * 2 * 5 * 2);
    }
}
