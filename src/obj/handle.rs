// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! The open handle shared by [`Object`](super::Object),
//! [`Kv`](crate::kv::Kv) and [`Array`](crate::array::Array).

use std::ptr::null_mut;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use super::key::Key;
use super::ObjectId;
use crate::conn::ContConn;
use crate::error::{Error, Result};
use crate::gate::Pass;
use crate::handles::Kind;
use crate::sys::{self, daos_handle_t, daos_iod_t};

/// One open object handle registered in its container's handle table. The
/// handle is closed exactly once: by the last owner (drop or `close`) when
/// the slot is still registered, or by `Container::close`.
pub(crate) struct ObjInner {
    pub(crate) cont: Arc<ContConn>,
    pub(crate) oh: daos_handle_t,
    pub(crate) oid: ObjectId,
    /// Its slot in the handle table, which no other handle of the container gets.
    pub(crate) slot: u64,
    kind: Kind,
    /// The last round of [`Layouts`](crate::layouts::Layouts) in which it was opened, has
    /// read in a transaction, or made the small read of [`ObjInner::ready_to_write`]. It
    /// does not tell which layout the handle has.
    round: AtomicU64,
}

impl ObjInner {
    pub(crate) fn new(
        cont: Arc<ContConn>,
        oh: daos_handle_t,
        oid: ObjectId,
        kind: Kind,
    ) -> ObjInner {
        let slot = cont.handles.track(kind, oh);
        // A round that has begun since the open is missed here, and the next one is not.
        let round = AtomicU64::new(cont.layouts.round());
        ObjInner {
            cont,
            oh,
            oid,
            slot,
            kind,
            round,
        }
    }

    /// The handle has read in a transaction, and so has the layout for its pool map. This
    /// can be too early for a round that has begun during the read, but then another round
    /// follows.
    pub(crate) fn has_read(&self) {
        let round = self.cont.layouts.round();
        if self.round.load(Ordering::Relaxed) < round {
            self.took_part_in(round);
        }
    }

    fn took_part_in(&self, round: u64) {
        // Another thread can be in a later round already.
        self.round.fetch_max(round, Ordering::Relaxed);
    }

    /// Called before a write in a transaction: read through the handle when a round of
    /// [`Layouts`](crate::layouts::Layouts) has begun since it last did. The caller is in
    /// the gate.
    pub(crate) fn ready_to_write(&self) {
        let round = self.cont.layouts.round();
        // An error is not one of the write. The next write tries again.
        if self.round.load(Ordering::Relaxed) < round && self.small_read().is_ok() {
            self.took_part_in(round);
        }
    }

    /// Ask for a size, without a transaction.
    fn small_read(&self) -> Result<()> {
        let backend = &self.cont.backend;
        let (oh, none) = (self.oh, sys::DAOS_TX_NONE);
        let mut size = 0u64;
        let (op, rc) = match self.kind {
            // SAFETY: live KV handle (gate held by the caller); NUL-terminated key;
            // out-pointer to a local; no buffer: a size query; ev NULL.
            Kind::Kv => ("daos_kv_get", unsafe {
                backend.daos_kv_get(
                    oh,
                    none,
                    0,
                    c"0".as_ptr(),
                    &mut size,
                    null_mut(),
                    null_mut(),
                )
            }),
            // SAFETY: live array handle (gate held by the caller); out-pointer to a
            // local; ev NULL.
            Kind::Array => ("daos_array_get_size", unsafe {
                backend.daos_array_get_size(oh, none, &mut size, null_mut())
            }),
            Kind::Object => {
                // Its eight bytes are good for every type of object.
                let key = Key::U64(u64::MAX);
                let mut iod = daos_iod_t {
                    iod_name: key.iov(),
                    iod_type: sys::DAOS_IOD_SINGLE,
                    iod_size: sys::DAOS_REC_ANY,
                    iod_flags: 0,
                    iod_nr: 1,
                    iod_recxs: null_mut(),
                };
                let mut dkey = key.iov();
                // SAFETY: live object handle (gate held by the caller); the key and the
                // iod live until the blocking call returns; no buffers: a size query;
                // ioms and ev NULL.
                ("daos_obj_fetch", unsafe {
                    backend.daos_obj_fetch(
                        oh,
                        none,
                        0,
                        &mut dkey,
                        1,
                        &mut iod,
                        null_mut(),
                        null_mut(),
                        null_mut(),
                    )
                })
            }
        };
        match rc {
            0 => Ok(()),
            rc => Err(self.cont.noted(Error::daos(op, rc))),
        }
    }

    /// Enter a data call: the container gate, held shared.
    pub(crate) fn enter(&self) -> Result<Pass<'_>> {
        self.cont.enter()
    }

    /// Close the handle if it is still registered (reporting the error).
    pub(crate) fn release(&self) -> Result<()> {
        if self.cont.stamp.is_foreign() {
            return Ok(());
        }
        // Releasing is allowed while a container close waits; after the
        // close the slot is gone.
        let _pass = match self.cont.gate.enter(true) {
            Ok(p) => p,
            Err(_) => return Ok(()),
        };
        match self.cont.handles.take(self.slot) {
            Some((kind, oh)) => kind.close(&self.cont, oh),
            None => Ok(()),
        }
    }

    /// `close(self)` of the public types: closes when this was the last
    /// clone.
    pub(crate) fn close(this: Arc<ObjInner>) -> Result<()> {
        this.cont.stamp.check_cold()?;
        match Arc::try_unwrap(this) {
            Ok(inner) => {
                let r = inner.release();
                drop(inner);
                r
            }
            Err(_) => Ok(()),
        }
    }
}

impl Drop for ObjInner {
    fn drop(&mut self) {
        // Fork child: release() makes no call. Errors are ignored here.
        let _ = self.release();
    }
}
