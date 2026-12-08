// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Event queues of the in-memory backend (features `mock` and `eq`).

use std::collections::HashMap;
use std::os::raw::c_int;
use std::sync::Mutex;

use super::daos::DER_NONEXIST;

/// `DER_UNINIT`: `daos_eq_create` before `daos_init`.
pub(super) const DER_UNINIT: c_int = 1015;

/// One queue.
#[derive(Default)]
pub(super) struct Queue {}

/// The queues of one backend.
#[derive(Default)]
pub(super) struct Events {
    queues: Mutex<HashMap<u64, Queue>>,
    next: Mutex<u64>,
    /// The flags of every `daos_eq_destroy`, in order.
    #[cfg(test)]
    pub(super) destroy_flags: Mutex<Vec<u64>>,
}

impl Events {
    fn queues(&self) -> std::sync::MutexGuard<'_, HashMap<u64, Queue>> {
        self.queues.lock().unwrap()
    }

    /// `daos_eq_create`: a new queue; its cookie.
    pub(super) fn create(&self) -> u64 {
        let mut next = self.next.lock().unwrap();
        *next += 1;
        let cookie = 0xe9_0000_0000 + *next;
        self.queues().insert(cookie, Queue::default());
        cookie
    }

    /// `daos_eq_destroy`.
    pub(super) fn destroy(&self, cookie: u64, flags: c_int) -> c_int {
        #[cfg(test)]
        self.destroy_flags.lock().unwrap().push(flags as u64);
        #[cfg(not(test))]
        let _ = flags;
        match self.queues().remove(&cookie) {
            Some(_) => 0,
            None => -DER_NONEXIST,
        }
    }

    /// `daos_eq_poll`: the number of completed events written; no
    /// operation exists yet, so 0 for a queue that exists.
    pub(super) fn poll(&self, cookie: u64) -> c_int {
        if self.queues().contains_key(&cookie) {
            0
        } else {
            -DER_NONEXIST
        }
    }

    /// Queues created and not destroyed.
    pub(super) fn open(&self) -> usize {
        self.queues().len()
    }
}
