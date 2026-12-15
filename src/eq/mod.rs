// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Event queues (feature `eq`, experimental).
//!
//! Experimental in 0.2: this module may change in 0.3 without a
//! deprecation period. A queue works with the loaded DAOS library
//! ([`Eq::new`]) and with the in-memory backend (`Eq::new_mock`, feature
//! `mock`).
//!
//! An [`Eq`](struct@Eq) is one DAOS event queue. [`Eq::read_at`] and
//! [`Eq::write_at`] submit a file read or write to it and return an [`Op`]
//! at once, which owns the buffer until the operation completed. An `Op` is
//! a future that needs no runtime; [`Op::wait`] waits without an executor,
//! and [`Op::timeout`] makes a future with a deadline ([`Timeout`]).
//! The completed operations are reaped by a thread of the queue
//! ([`Reaper::Thread`], the default) or by the program ([`Reaper::Caller`]
//! and [`Eq::poll`]).
//!
//! A wait that ends at its deadline ends the wait only: nothing can be
//! cancelled, and an operation keeps its buffer, its file and its slot of
//! `max_in_flight` until the library completes it.

mod block;
mod buf;
mod file;
mod obj;
mod op;
mod options;
mod queue;
mod reap;
mod stats;
mod submit;
mod timer;

pub use buf::{IoBuf, IoBufMut};
pub use op::{Done, Op, OpId, Rejected, Submit, Waited};
pub use options::{EqOptions, Reaper};
pub use queue::Eq;
pub use stats::EqStats;
pub use timer::Timeout;

pub(crate) use queue::EqInner;

/// After the store of `submits_closed` by a `close_all` or `shutdown`: take
/// and release the mutex of every queue, so that a submit that read the
/// flag before the store has made its reservation by the end of this pass.
pub(crate) fn pass_queues(registry: &crate::conn::Registry) {
    let queues: Vec<std::sync::Arc<EqInner>> = registry
        .deferred
        .queues()
        .live
        .iter()
        .filter_map(std::sync::Weak::upgrade)
        .collect();
    #[cfg(all(test, feature = "mock"))]
    registry.hook("SubmitsClosed", &());
    #[cfg_attr(not(all(test, feature = "mock")), allow(unused_variables))]
    for (i, q) in queues.iter().enumerate() {
        #[cfg(all(test, feature = "mock"))]
        registry.hook("QueuePass", &i);
        drop(q.lock());
    }
    #[cfg(all(test, feature = "mock"))]
    registry.hook("QueuesPassed", &());
    // The references go with no lock held.
    drop(queues);
}

#[cfg(all(test, feature = "mock"))]
mod close_tests;
#[cfg(all(test, feature = "mock"))]
mod fork_tests;
#[cfg(all(test, feature = "mock"))]
mod io_tests;
#[cfg(all(test, feature = "mock"))]
mod kept_tests;
#[cfg(all(test, feature = "mock"))]
mod obj_tests;
#[cfg(all(test, feature = "mock"))]
mod testing;
#[cfg(all(test, feature = "mock"))]
mod tests;
