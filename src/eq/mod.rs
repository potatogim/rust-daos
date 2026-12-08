// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Event queues (feature `eq`, experimental).
//!
//! Experimental in 0.2: this module may change in 0.3 without a
//! deprecation period. In this version it works with the in-memory backend
//! (`Eq::new_mock`, feature `mock`); the use with a loaded DAOS library is
//! not supported yet.
//!
//! An [`Eq`](struct@Eq) is one DAOS event queue. Its completed operations are reaped by
//! a thread of the queue ([`Reaper::Thread`], the default) or by the
//! program ([`Reaper::Caller`] and [`Eq::poll`]).

mod options;
mod queue;
mod reap;

pub use options::{EqOptions, Reaper};
pub use queue::Eq;

pub(crate) use queue::EqInner;

#[cfg(all(test, feature = "mock"))]
mod fork_tests;
#[cfg(all(test, feature = "mock"))]
mod tests;
