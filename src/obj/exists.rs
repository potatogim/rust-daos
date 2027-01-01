// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Whether a key exists, as the conditions of updates and punches ask it.
//!
//! The answer comes from a conditional fetch in the transaction that makes the
//! change (see [`tx::within`]), or from one without a transaction before it. Each
//! fetch asks for one akey, and for the size of its value only:
//!
//! - libdaos and the servers take a request without akeys for one that has
//!   some, and the engine ends when the object keeps its values without akeys
//!   (DAOS-20014);
//! - key-value and array objects do that in the pools of DAOS 2.6 and later: a
//!   dkey has one value there, whatever akey a request names, and a fetch finds
//!   it only when it asks for the kind that is stored.

use super::key::Key;
use super::{Cond, Object, ObjectId, ObjectType};
use crate::array::noted;
use crate::error::{Error, Result};
use crate::kv::KV_AKEY;
use crate::sys::{self, daos_iod_t, daos_recx_t};
use crate::tx::{self, Tx};

/// `-DER_NONEXIST`.
const NONEXIST: i32 = -1005;

/// [`Object::insert_flags`] for the object `oid`.
pub(crate) fn insert_flags(oid: ObjectId) -> Option<u64> {
    // libdaos can make a transaction of the request itself, while the placement of
    // the object changes. With a condition on the dkey only, it then asks for the
    // dkey without an akey, which an object with one value for a dkey does not
    // stand (DAOS-20014). With one on the akey too it asks for the akeys only, which
    // does not find a dkey that has others. So the type has to be known.
    let akey = if oid.object_type()?.one_value() {
        Cond::AKEY_INSERT
    } else {
        Cond::NONE
    };
    (!oid.class().is_erasure_coded()).then(|| (Cond::DKEY_INSERT | akey).bits())
}

/// The value a look asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// A single value.
    Single,
    /// Records; the index of one of them. For an object of an erasure-code
    /// class libdaos asks the data shard that holds this record, and one that
    /// knows every akey when that one does not find the key.
    Records(u64),
}

impl Kind {
    /// This kind and the other one. The servers answer for one only, and keep
    /// one only under an akey.
    fn both(self) -> [Kind; 2] {
        match self {
            Kind::Single => [self, Kind::Records(0)],
            Kind::Records(_) => [self, Kind::Single],
        }
    }
}

impl Object {
    /// Whether the dkey (`cond` is [`Cond::DKEY_FETCH`]) or its akey
    /// ([`Cond::AKEY_FETCH`]) exists with a value of `kind`, as transaction `tx`
    /// sees it, or now without one.
    fn exists(
        &self,
        tx: Option<&Tx<'_>>,
        cond: Cond,
        dkey: &Key<'_>,
        akey: &Key<'_>,
        kind: Kind,
    ) -> Result<bool> {
        let (th, _pass) = self.begin(tx, false)?;
        let inner = &self.inner;
        let mut recx = daos_recx_t {
            rx_idx: match kind {
                Kind::Single => 0,
                Kind::Records(i) => i,
            },
            rx_nr: 1,
        };
        let (iod_type, iod_recxs) = match kind {
            Kind::Single => (sys::DAOS_IOD_SINGLE, std::ptr::null_mut()),
            Kind::Records(_) => (sys::DAOS_IOD_ARRAY, &mut recx as *mut _),
        };
        let mut iod = daos_iod_t {
            iod_name: akey.iov(),
            iod_type,
            iod_size: sys::DAOS_REC_ANY,
            iod_flags: 0,
            iod_nr: 1,
            iod_recxs,
        };
        let mut dkey_iov = dkey.iov();
        // SAFETY: live object handle (gate held by `_pass`); the keys, the iod
        // and its extent live until the blocking call returns; no buffers: a
        // size query; ioms NULL; ev NULL.
        let rc = unsafe {
            inner.cont.backend.daos_obj_fetch(
                inner.oh,
                th,
                cond.bits(),
                &mut dkey_iov,
                1,
                &mut iod,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
        tx::read(tx, inner, rc);
        match rc {
            0 => Ok(true),
            NONEXIST => Ok(false),
            rc => Err(noted(&inner.cont.native, Error::daos("daos_obj_fetch", rc))),
        }
    }

    /// Whether `dkey` exists, whatever it holds.
    ///
    /// The first request asks for a single value of unknown size, which libdaos
    /// asks every data shard of an erasure-code object for. A request for
    /// records goes to one of them, then to a shard that looks for the akey as
    /// well, and so does not find a dkey that has only other akeys.
    pub(crate) fn has_dkey(&self, tx: Option<&Tx<'_>>, dkey: &Key<'_>) -> Result<bool> {
        let name = [0u8; 8];
        let int = self.key_types().1;
        let akey = Key::new(if int { &name } else { KV_AKEY }, int)?;
        // With akeys the dkey counts, and not what is under it.
        let ty = self.inner.oid.object_type();
        let one_value = ty.map_or(true, ObjectType::one_value);
        for kind in &Kind::Single.both()[..if one_value { 2 } else { 1 }] {
            if self.exists(tx, Cond::DKEY_FETCH, dkey, &akey, *kind)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The conditions of an update, without a transaction, that inserts a dkey which
    /// a look did not find. Such an update can make the object, and commits that
    /// make one object must not meet (see [`tx::within`]), so DAOS judges this one.
    /// Without the dkey there is no akey, so a condition on the dkey does for both.
    ///
    /// `None` for an object of an erasure-code class: two updates can go to
    /// different data shards, and without a parity shard no one sees both. `None`
    /// also for a type without a name here, such as that of an object ID table: the
    /// crate does not assume whether its dkeys have akeys.
    pub(crate) fn insert_flags(&self) -> Option<u64> {
        insert_flags(self.inner.oid)
    }

    /// Whether `akey` of `dkey` exists, whatever it holds. `likely` is the kind
    /// to ask for first.
    pub(crate) fn has_akey(
        &self,
        tx: &Tx<'_>,
        dkey: &Key<'_>,
        akey: &Key<'_>,
        likely: Kind,
    ) -> Result<bool> {
        for kind in likely.both() {
            if self.exists(Some(tx), Cond::AKEY_FETCH, dkey, akey, kind)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

#[cfg(all(test, feature = "mock"))]
mod tests {
    use super::*;
    use crate::cont::{Container, ContainerOptions};
    use crate::mock::MemDaos;
    use crate::obj::{ClassHints, ObjectClass, OpenMode};
    use std::sync::Arc;

    /// What libdaos makes of a condition on the dkey, and on the akeys beside it,
    /// depends on the type of the object.
    #[test]
    fn an_insert_has_the_conditions_for_the_type() {
        let mem = Arc::new(MemDaos::new());
        let c = Container::open_mock(mem.clone(), &ContainerOptions::new("pool", "c")).unwrap();
        let oid = |ty, class| {
            let next = c.oid_allocator().next(ty, class, ClassHints::default());
            next.unwrap()
        };
        let dkey = Cond::DKEY_INSERT;
        for (ty, want) in [
            (ObjectType::MultiHashed, dkey),
            (ObjectType::KvHashed, dkey | Cond::AKEY_INSERT),
            (ObjectType::KvLexical, dkey | Cond::AKEY_INSERT),
        ] {
            let id = oid(ty, ObjectClass::UNKNOWN);
            assert_eq!(insert_flags(id), Some(want.bits()), "{ty:?}");
            let o = c.object(id, OpenMode::ReadWrite).unwrap();
            for cond in [dkey, Cond::AKEY_INSERT, dkey | Cond::AKEY_INSERT] {
                let u = o.update(b"d").single(b"a", b"v").cond(cond);
                let before = mem.calls("daos_obj_update");
                u.execute().unwrap();
                assert_eq!(mem.calls("daos_obj_update"), before + 1);
                let sent = mem.last_update().unwrap();
                assert_eq!((sent.oid, sent.flags), (id, want.bits()), "{ty:?} {cond:?}");
                o.punch(None).unwrap();
            }
            assert_eq!(insert_flags(oid(ty, ObjectClass::EC_2P1G1)), None, "{ty:?}");
            // The type of an object ID table.
            let id = ObjectId::new(id.lo, (id.hi & (u64::MAX >> 8)) | (1 << 56));
            assert_eq!(id.object_type(), None);
            assert_eq!(insert_flags(id), None);
        }
    }
}
