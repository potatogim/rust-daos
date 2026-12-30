// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Whether a key exists, as the conditions of updates and punches ask it.
//!
//! The answer comes from a conditional fetch in the transaction that makes the
//! change (see [`tx::within`]). Each fetch asks for one akey, and for the size
//! of its value only:
//!
//! - libdaos and the servers take a request without akeys for one that has
//!   some, and the engine ends when the object keeps its values without akeys
//!   (DAOS-20014);
//! - key-value and array objects do that in the pools of DAOS 2.6 and later: a
//!   dkey has one value there, whatever akey a request names, and a fetch finds
//!   it only when it asks for the kind that is stored.

use super::key::Key;
use super::{Cond, Object, ObjectType};
use crate::array::noted;
use crate::error::{Error, Result};
use crate::kv::KV_AKEY;
use crate::sys::{self, daos_iod_t, daos_recx_t};
use crate::tx::{self, Tx};

/// `-DER_NONEXIST`.
const NONEXIST: i32 = -1005;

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
    /// sees it.
    fn exists(
        &self,
        tx: &Tx<'_>,
        cond: Cond,
        dkey: &Key<'_>,
        akey: &Key<'_>,
        kind: Kind,
    ) -> Result<bool> {
        let (th, _pass) = self.begin(Some(tx), false)?;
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
        tx::note(Some(tx), rc);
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
    pub(crate) fn has_dkey(&self, tx: &Tx<'_>, dkey: &Key<'_>) -> Result<bool> {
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
            if self.exists(tx, Cond::AKEY_FETCH, dkey, akey, kind)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}
