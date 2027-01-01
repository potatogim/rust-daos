// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0
// Portions transcribed from DAOS headers, BSD-2-Clause-Patent, see LICENSE-THIRD-PARTY

//! Flat key-value objects (`daos_kv_*`): [`Kv`].
//!
//! Keys of this API are C strings: not empty, no NUL byte; `&str` in,
//! `String` out. Only [`ObjectType::KvHashed`] and [`ObjectType::KvLexical`]
//! objects are opened as `Kv`. A [`ObjectType::KvUint64`] object has 8-byte
//! integer dkeys, which a C string cannot express; use it through
//! [`Object`](crate::obj::Object) with dkey [`u64_key`](crate::obj::u64_key)
//! and akey [`KV_AKEY`], a single value per key: that is the layout
//! `daos_kv_*` writes.
//!
//! An absent key and a key with an empty value cannot be told apart: both
//! read as `None`. Empty values are therefore refused by [`Kv::put`].
//! Removing an absent key succeeds (DAOS 2.6.4 and 2.8.1).
//!
//! Keys stored by other clients need not be UTF-8. The iterators return such
//! a key as [`Error::NotUtf8`] carrying its bytes, and continue with the
//! next key; the `&str` methods cannot name it. Read or remove it through
//! [`Object`](crate::obj::Object) with the key bytes as dkey (`daos_kv_*`
//! stores the C string without its NUL) and akey [`KV_AKEY`]; list all keys
//! as bytes with [`KvKeys::next_batch`].
//!
//! The keys of a transaction stay on its thread and cannot outlive it:
//!
//! ```compile_fail,E0277
//! fn send<T: Send>(_: T) {}
//! fn f(c: &daos::Container, kv: &daos::Kv) {
//!     let tx = c.tx(daos::tx::TxMode::ReadOnly).unwrap();
//!     send(kv.keys_in(&tx).unwrap());
//! }
//! ```
//!
//! ```compile_fail,E0505
//! fn f(c: &daos::Container, kv: &daos::Kv) {
//!     let tx = c.tx(daos::tx::TxMode::ReadOnly).unwrap();
//!     let keys = kv.keys_in(&tx).unwrap();
//!     tx.close().unwrap();
//!     drop(keys);
//! }
//! ```

use std::ffi::CString;
use std::fmt;
use std::sync::Arc;

use crate::array::noted;
use crate::conn::{require, Native};
use crate::cont::Container;
use crate::error::{Error, Result};
use crate::handles::Kind;
use crate::obj::{
    insert_flags, Cursor, KeyBatch, ListKind, ObjInner, ObjectId, ObjectType, OpenMode,
};
use crate::slots::Write;
use crate::sys::api::Group;
use crate::sys::{self, daos_handle_t};
use crate::tx::{self, Tx};

/// The akey under which `daos_kv_*` stores every value (`"0"`).
pub const KV_AKEY: &[u8] = b"0";

const DER_NONEXIST: i32 = -1005;
const DER_REC2BIG: i32 = -2013;

/// An open key-value object. Cheap to clone; `Send + Sync`; every call
/// blocks.
#[derive(Clone)]
pub struct Kv {
    inner: Arc<ObjInner>,
}

impl fmt::Debug for Kv {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Kv").field("oid", &self.inner.oid).finish()
    }
}

pub(crate) fn ckey(key: &str) -> Result<CString> {
    if key.is_empty() {
        return Err(Error::InvalidArgument("keys must not be empty"));
    }
    CString::new(key).map_err(|_| Error::InvalidArgument("keys must not contain NUL"))
}

/// The value of a put that would read like an absent key.
pub(crate) fn check_value(len: usize) -> Result<()> {
    if len == 0 {
        return Err(Error::InvalidArgument(
            "empty values read like absent keys; use remove",
        ));
    }
    Ok(())
}

/// What a `daos_kv_get` that returned or completed with `rc` gives, with
/// the size the library wrote. `cap` is the length of the destination, or
/// `None` for a size query (no buffer): then a present key is
/// [`Error::BufferTooSmall`] with its size. The blocking read and a read
/// through an event queue use this one mapping.
pub(crate) fn get_result(
    native: &Native,
    rc: i32,
    size: u64,
    cap: Option<u64>,
) -> Result<Option<usize>> {
    let Some(cap) = cap else {
        return match (rc, size) {
            (0, 0) => Ok(None),
            (0, n) => Err(Error::BufferTooSmall {
                op: "daos_kv_get",
                needed: n,
            }),
            (rc, _) => Err(noted(native, Error::daos("daos_kv_get", rc))),
        };
    };
    match rc {
        0 if size > cap => Err(Error::BufferTooSmall {
            op: "daos_kv_get",
            needed: size,
        }),
        0 if size == 0 => Ok(None),
        0 => Ok(Some(size as usize)),
        DER_REC2BIG => Err(Error::BufferTooSmall {
            op: "daos_kv_get",
            needed: if size > cap { size } else { 0 },
        }),
        rc => Err(noted(native, Error::daos("daos_kv_get", rc))),
    }
}

/// What a `daos_kv_put` without a condition that returned or completed
/// with `rc` gives, for the blocking put and a put through an event queue.
pub(crate) fn put_result(native: &Native, rc: i32) -> Result<()> {
    match rc {
        0 => Ok(()),
        rc => Err(noted(native, Error::daos("daos_kv_put", rc))),
    }
}

/// What a `daos_kv_remove` that returned or completed with `rc` gives, for
/// the blocking remove and a remove through an event queue.
pub(crate) fn remove_result(native: &Native, rc: i32) -> Result<()> {
    match rc {
        0 => Ok(()),
        rc => Err(noted(native, Error::daos("daos_kv_remove", rc))),
    }
}

impl Kv {
    /// The object id.
    pub fn id(&self) -> ObjectId {
        self.inner.oid
    }

    /// The object handle cookie, for diagnostics and logs.
    pub fn as_raw(&self) -> u64 {
        self.inner.oh.cookie
    }

    /// The shared handle.
    #[cfg(any(feature = "eq", all(test, feature = "mock")))]
    pub(crate) fn obj(&self) -> &Arc<ObjInner> {
        &self.inner
    }

    fn call(
        &self,
        tx: Option<&Tx<'_>>,
        write: Option<Write>,
        f: impl FnOnce(daos_handle_t) -> i32,
    ) -> Result<i32> {
        self.inner.cont.stamp.check()?;
        let th = tx::th(tx, &self.inner.cont, write.is_some())?;
        let _pass = self.inner.enter()?;
        tx::call(tx, &self.inner, write, || f(th))
    }

    /// Store `value` under `key` (`daos_kv_put`).
    pub fn put(&self, tx: Option<&Tx<'_>>, key: &str, value: &[u8]) -> Result<()> {
        self.raw_put(tx, key, value, 0)
    }

    /// One `daos_kv_put` with `flags`.
    fn raw_put(&self, tx: Option<&Tx<'_>>, key: &str, value: &[u8], flags: u64) -> Result<()> {
        let k = ckey(key)?;
        check_value(value.len())?;
        let inner = &self.inner;
        let write = Write::update(inner.oid, std::iter::once((value.len(), None)));
        // SAFETY: live handle (gate held in `call`); NUL-terminated key and
        // the caller's value, alive for the blocking call; libdaos only reads
        // them; ev NULL.
        let rc = self.call(tx, Some(write), |th| unsafe {
            inner.cont.backend.daos_kv_put(
                inner.oh,
                th,
                flags,
                k.as_ptr(),
                value.len() as u64,
                value.as_ptr().cast(),
                std::ptr::null_mut(),
            )
        })?;
        put_result(&self.inner.cont.native, rc)
    }

    /// Store `value` only when `key` does not exist; `false` when it exists.
    ///
    /// The call looks for the key, and returns `false` when it finds it. Otherwise,
    /// without `tx`, it asks DAOS to store the value only if there is no such key,
    /// so that one of several callers stores it. With `tx` the look and the value
    /// belong to that transaction, and the look does not see what the same
    /// transaction wrote. For an object of an erasure-code class the call makes a
    /// transaction when it is given none. [`Cond`](crate::obj::Cond) tells why, and
    /// what DAOS can miss without a transaction, and [`daos::tx`](crate::tx) what
    /// several callers must not do in transactions while an object is new.
    ///
    /// Records that the object API stored under the key are not replaced. In a pool with
    /// the format of DAOS 2.6 or later the look does not find them, and the servers
    /// refuse the value (`DER_NO_PERM`): the call fails, or the commit of `tx`. When the
    /// key was first made before the pool had this format, the call returns `false`, also
    /// for newer records.
    ///
    /// A value that is too large for a transaction ([`Tx`]) is refused, also
    /// without `tx`, and also when the key exists.
    ///
    /// # When `false` is wrong
    ///
    /// In rare cases, when the answer of the servers was lost, the call finds the value
    /// that it has stored itself, and returns `false`. This can happen
    ///
    /// - in a transaction that runs again after its commit, your own or the one that the
    ///   call makes for an object of an erasure-code class
    ///   ([`Container::transaction`](crate::Container::transaction), "When the result is
    ///   not known");
    /// - without a transaction, with a value of 19,432 bytes or more. libdaos sends
    ///   it again as another request, which the servers do not know as the same one. While
    ///   the servers move shards of the object, this can happen with any value.
    ///
    /// So when it matters which caller has stored the value, put something into it that
    /// no other caller does, such as an id, and read it after `false`. This tells it only
    /// as long as nobody replaces or removes the value.
    pub fn put_if_absent(&self, tx: Option<&Tx<'_>>, key: &str, value: &[u8]) -> Result<bool> {
        ckey(key)?;
        check_value(value.len())?;
        // Also without a transaction, because libdaos can make one of a request with a
        // condition.
        let put = Write::update(self.inner.oid, std::iter::once((value.len(), None)));
        tx::counted(&put)?;
        let store = |tx: Option<&Tx<'_>>, flags: u64| {
            // `DAOS_COND_KEY_GET`: also an empty value counts.
            match self.raw_get(tx, key, None, sys::DAOS_COND_DKEY_FETCH)?.0 {
                0 => return Ok(false),
                DER_NONEXIST => {}
                rc => return Err(self.inner.cont.noted(Error::daos("daos_kv_get", rc))),
            }
            match self.raw_put(tx, key, value, flags) {
                Ok(()) => Ok(true),
                Err(e) if flags != 0 && e.is_already_exists() => Ok(false),
                Err(e) => Err(e),
            }
        };
        match insert_flags(self.inner.oid) {
            Some(flags) if tx.is_none() => store(None, flags),
            _ => {
                if let Some(tx) = tx {
                    // Before the look, which counts as a read of the transaction.
                    tx.handle_for(&self.inner.cont, true)?;
                }
                tx::within(tx, &self.inner.cont, |tx| store(Some(tx), 0))
            }
        }
    }

    /// One `daos_kv_get`: `buf` NULL for a size probe. Returns (rc, size).
    fn raw_get(
        &self,
        tx: Option<&Tx<'_>>,
        key: &str,
        buf: Option<&mut [u8]>,
        flags: u64,
    ) -> Result<(i32, u64)> {
        let k = ckey(key)?;
        let (ptr, mut size) = match buf {
            Some(b) => (b.as_mut_ptr().cast::<std::ffi::c_void>(), b.len() as u64),
            None => (std::ptr::null_mut(), 0),
        };
        let inner = &self.inner;
        // SAFETY: live handle; NUL-terminated key; `size` in/out; `ptr` is
        // NULL (probe) or the caller's buffer of `size` bytes, mutably
        // borrowed for the blocking call; ev NULL.
        let rc = self.call(tx, None, |th| unsafe {
            inner.cont.backend.daos_kv_get(
                inner.oh,
                th,
                flags,
                k.as_ptr(),
                &mut size,
                ptr,
                std::ptr::null_mut(),
            )
        })?;
        Ok((rc, size))
    }

    /// Size of the value of `key`; `None` when absent (or empty).
    pub fn size(&self, tx: Option<&Tx<'_>>, key: &str) -> Result<Option<u64>> {
        let (rc, size) = self.raw_get(tx, key, None, 0)?;
        match get_result(&self.inner.cont.native, rc, size, None) {
            Ok(_) => Ok(None),
            Err(Error::BufferTooSmall { needed, .. }) => Ok(Some(needed)),
            Err(e) => Err(e),
        }
    }

    /// The value of `key`: a size probe, then the read (repeated, up to 3
    /// times, when the value grew in between). `None` when absent.
    pub fn get(&self, tx: Option<&Tx<'_>>, key: &str) -> Result<Option<Vec<u8>>> {
        let mut size = match self.size(tx, key)? {
            None => return Ok(None),
            Some(n) => n,
        };
        for _ in 0..3 {
            let len = usize::try_from(size)
                .map_err(|_| Error::InvalidArgument("value larger than the address space"))?;
            let mut v = vec![0u8; len];
            match self.get_into(tx, key, &mut v) {
                Ok(None) => return Ok(None),
                Ok(Some(n)) => {
                    v.truncate(n);
                    return Ok(Some(v));
                }
                Err(Error::BufferTooSmall { needed, .. }) => size = needed.max(size + 1),
                Err(e) => return Err(e),
            }
        }
        Err(Error::BufferTooSmall {
            op: "daos_kv_get",
            needed: size,
        })
    }

    /// Read the value of `key` into `buf` (one `daos_kv_get`). `None` when
    /// absent; [`Error::BufferTooSmall`] when it does not fit (with the needed
    /// size when libdaos reported it). An empty `buf` asks for the size only:
    /// `None` when absent, `BufferTooSmall` otherwise. [`Kv::size`] returns
    /// the size as a result.
    pub fn get_into(
        &self,
        tx: Option<&Tx<'_>>,
        key: &str,
        buf: &mut [u8],
    ) -> Result<Option<usize>> {
        let (rc, size, cap) = if buf.is_empty() {
            let (rc, size) = self.raw_get(tx, key, None, 0)?;
            (rc, size, None)
        } else {
            let cap = buf.len() as u64;
            let (rc, size) = self.raw_get(tx, key, Some(buf), 0)?;
            (rc, size, Some(cap))
        };
        get_result(&self.inner.cont.native, rc, size, cap)
    }

    /// Remove `key` (`daos_kv_remove`).
    pub fn remove(&self, tx: Option<&Tx<'_>>, key: &str) -> Result<()> {
        let k = ckey(key)?;
        let inner = &self.inner;
        // SAFETY: live handle; NUL-terminated key; ev NULL.
        let rc = self.call(tx, Some(Write::punch()), |th| unsafe {
            inner
                .cont
                .backend
                .daos_kv_remove(inner.oh, th, 0, k.as_ptr(), std::ptr::null_mut())
        })?;
        remove_result(&self.inner.cont.native, rc)
    }

    /// The keys (`daos_kv_list`); order unspecified.
    ///
    /// For objects of an erasure-code class [`Error::Unsupported`] with a
    /// library older than DAOS 2.6.4, and for `KvLexical` objects (see the
    /// [`obj`](crate::obj#enumeration) module).
    ///
    /// On an object of an erasure-code class libdaos can return a key more
    /// than once. If the keys do not change meanwhile and the listing
    /// completes without an error, every key is returned. Collect into a set
    /// when repeats matter.
    pub fn keys(&self) -> Result<KvKeys> {
        Ok(KvKeys {
            cur: Cursor::open(self.inner.clone(), ListKind::KvKeys)?,
        })
    }

    /// The keys as seen by a transaction; otherwise as [`Kv::keys`].
    pub fn keys_in<'tx>(&self, tx: &'tx Tx<'tx>) -> Result<TxKvKeys<'tx>> {
        tx.handle_for(&self.inner.cont, false)?;
        Ok(TxKvKeys {
            cur: Cursor::open(self.inner.clone(), ListKind::KvKeys)?,
            tx,
        })
    }

    /// Destroy the object (`daos_kv_destroy`), then close this handle.
    pub fn destroy(self, tx: Option<&Tx<'_>>) -> Result<()> {
        let inner = &self.inner;
        // SAFETY: live handle; ev NULL.
        let rc = self.call(tx, Some(Write::punch()), |th| unsafe {
            inner
                .cont
                .backend
                .daos_kv_destroy(inner.oh, th, std::ptr::null_mut())
        })?;
        if rc != 0 {
            return Err(self.inner.cont.noted(Error::daos("daos_kv_destroy", rc)));
        }
        self.close()
    }

    /// Close the handle when this is the last clone, reporting errors.
    pub fn close(self) -> Result<()> {
        ObjInner::close(self.inner)
    }
}

fn utf8(r: Result<Vec<u8>>) -> Result<String> {
    String::from_utf8(r?).map_err(|e| Error::NotUtf8 {
        bytes: e.into_bytes(),
    })
}

/// Keys of a [`Kv`] without a transaction (`'static`, `Send`).
///
/// Dropping the iterator before its end while libdaos keeps memory for it
/// continues the listing for at most 64 calls, starting no call after 2
/// seconds; a call that has started is not interrupted, so the drop is
/// bounded in calls, not in time. Memory still attached after that, or when
/// the container is closed, stays allocated until the process exits and is
/// counted in [`Stats::enumerations_leaked`](crate::Stats::enumerations_leaked).
/// In a fork child the drop makes no call. Use `finish` to run the cleanup
/// to completion.
pub struct KvKeys {
    cur: Cursor,
}

/// Keys of a [`Kv`] inside a transaction.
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
pub struct TxKvKeys<'tx> {
    cur: Cursor,
    tx: &'tx Tx<'tx>,
}

impl Iterator for KvKeys {
    type Item = Result<String>;
    fn next(&mut self) -> Option<Result<String>> {
        self.cur.next_key(None).map(utf8)
    }
}

impl Iterator for TxKvKeys<'_> {
    type Item = Result<String>;
    fn next(&mut self) -> Option<Result<String>> {
        let tx = self.tx;
        self.cur.next_key(Some(tx)).map(utf8)
    }
}

macro_rules! kv_iter_common {
    ($t:ty) => {
        impl $t {
            /// Keys and buffer bytes per refill (defaults 128 and 64 KiB).
            /// Set after the iteration started, the sizes apply from the
            /// next refill on.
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

kv_iter_common!(KvKeys);
kv_iter_common!(TxKvKeys<'_>);

impl KvKeys {
    /// Visit the keys of the next refill as bytes (also keys that are not
    /// UTF-8). `Ok(None)` at the end.
    pub fn next_batch(&mut self) -> Result<Option<KeyBatch<'_>>> {
        self.cur.next_batch(None)
    }
}

impl TxKvKeys<'_> {
    /// Visit the keys of the next refill as bytes.
    pub fn next_batch(&mut self) -> Result<Option<KeyBatch<'_>>> {
        let tx = self.tx;
        self.cur.next_batch(Some(tx))
    }
}

impl fmt::Debug for KvKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KvKeys").finish_non_exhaustive()
    }
}

impl fmt::Debug for TxKvKeys<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TxKvKeys").finish_non_exhaustive()
    }
}

impl Container {
    /// Open a key-value object (`daos_kv_open`): `KvHashed` or `KvLexical`
    /// ids only (see the [module docs](crate::kv) for `KvUint64`).
    pub fn kv(&self, oid: ObjectId, mode: OpenMode) -> Result<Kv> {
        require(self.backend(), Group::Kv)?;
        match oid.object_type() {
            Some(ObjectType::KvHashed) | Some(ObjectType::KvLexical) => {}
            Some(ObjectType::KvUint64) => {
                return Err(Error::InvalidArgument(
                    "KvUint64 objects are used through the object API with u64 dkeys",
                ))
            }
            _ => {
                return Err(Error::InvalidArgument(
                    "Container::kv needs a KvHashed or KvLexical object id",
                ))
            }
        }
        let _pass = self.conn.enter()?;
        let mut oh = daos_handle_t::default();
        // SAFETY: live container handle; oid by value; out-pointer to a
        // local; ev NULL.
        let rc = unsafe {
            self.backend().daos_kv_open(
                self.coh(),
                oid.raw(),
                mode.bits(),
                &mut oh,
                std::ptr::null_mut(),
            )
        };
        if rc != 0 {
            return Err(self.conn.noted(Error::daos("daos_kv_open", rc)));
        }
        Ok(Kv {
            inner: Arc::new(ObjInner::new(self.conn.clone(), oh, oid, Kind::Kv)),
        })
    }
}

const _: () = {
    const fn send_sync<T: Send + Sync>() {}
    const fn send<T: Send>() {}
    send_sync::<Kv>();
    send::<KvKeys>();
};

#[cfg(all(test, feature = "mock"))]
mod tests {
    use super::*;
    use crate::cont::ContainerOptions;
    use crate::mock::MemDfs;
    use crate::obj::{ClassHints, ObjectClass, DEFAULT_BATCH_BYTES};
    use crate::tx::TxMode;

    /// Keys of a listing that 64 calls after the first do not end, and the
    /// keys per call. Miri needs too long for the larger figures.
    const MANY: usize = if cfg!(miri) { 600 } else { 9000 };
    const BATCH: u32 = if cfg!(miri) { 8 } else { 128 };

    fn fixture(n: usize) -> (Arc<MemDfs>, Container, Kv) {
        let mem = Arc::new(MemDfs::new());
        let c = Container::open_mock(mem.clone(), &ContainerOptions::new("pool", "c")).unwrap();
        let oid = c
            .oid_allocator()
            .next(
                ObjectType::KvHashed,
                ObjectClass::EC_2P1G1,
                ClassHints::default(),
            )
            .unwrap();
        let kv = c.kv(oid, OpenMode::ReadWrite).unwrap();
        for i in 0..n {
            kv.put(None, &format!("key-{i:05}"), b"v").unwrap();
        }
        (mem, c, kv)
    }

    fn cursor(kv: &Kv) -> Cursor {
        Cursor::new(kv.inner.clone(), ListKind::KvKeys).unwrap()
    }

    #[test]
    fn kv_keys_drain_like_object_keys() {
        let (mem, c, kv) = fixture(1000);
        let calls = || mem.calls("daos_kv_list");
        let left = || (mem.attached_listings(), mem.stats().enumerations_leaked);
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        for (n, finish) in [(0, false), (1, true)] {
            let mut keys = KvKeys { cur: cursor(&kv) };
            assert_eq!(keys.next().unwrap().unwrap(), "key-00000");
            assert_eq!((calls(), left()), (16 * n + 1, (1, 0)));
            if finish {
                keys.finish().unwrap();
            } else {
                drop(keys);
            }
            assert_eq!((calls(), left()), (16 * n + 8, (0, 0)));
            let mut keys = TxKvKeys {
                cur: cursor(&kv),
                tx: &tx,
            };
            assert_eq!(keys.next().unwrap().unwrap(), "key-00000");
            assert_eq!((calls(), left()), (16 * n + 9, (1, 0)));
            if finish {
                keys.finish().unwrap();
            } else {
                drop(keys);
            }
            assert_eq!((calls(), left()), (16 * n + 16, (0, 0)));
        }
        assert_eq!(mem.list_calls_in_transaction(), 2);
        tx.commit().unwrap();

        // More keys than the drop lists.
        let (mem, c, kv) = fixture(MANY);
        let calls = || mem.calls("daos_kv_list");
        let left = || (mem.attached_listings(), mem.stats().enumerations_leaked);
        let tx = c.tx(TxMode::ReadOnly).unwrap();
        let mut keys = KvKeys { cur: cursor(&kv) }.batch_size(BATCH, DEFAULT_BATCH_BYTES);
        assert!(keys.next().unwrap().is_ok());
        drop(keys);
        assert_eq!((calls(), left()), (65, (1, 1)));
        let mut keys = TxKvKeys {
            cur: cursor(&kv),
            tx: &tx,
        }
        .batch_size(BATCH, DEFAULT_BATCH_BYTES);
        assert!(keys.next().unwrap().is_ok());
        drop(keys);
        assert_eq!((calls(), left()), (130, (2, 2)));
        tx.close().unwrap();
    }
}
