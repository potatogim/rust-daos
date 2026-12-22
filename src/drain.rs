// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! The end of a listing that stopped early.
//!
//! For a listing that asks several shards of an erasure-code object libdaos
//! keeps memory, attached to the anchor in `da_sub_anchors`, and frees it in
//! the call that reaches the end of the listing or of one group of the
//! object. No public call frees it. So `finish` and the drop of an iterator
//! continue the listing, without returning keys, until nothing is attached.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use crate::error::Result;
use crate::fork::Stamp;
use crate::gate;
use crate::stats::Gauges;

/// List calls a drop makes at most.
const DROP_CALLS: u32 = 64;
/// A drop starts no list call when this much time has passed.
#[cfg(not(miri))]
const DROP_TIME: Duration = Duration::from_secs(2);
/// Under Miri one call of the in-memory backend can take a second.
#[cfg(miri)]
const DROP_TIME: Duration = Duration::from_secs(600);

/// How many more list calls may be made.
pub(crate) struct Budget {
    /// Calls left and the time after which none starts; `None`: no limit.
    limit: Option<(u32, Instant)>,
}

impl Budget {
    fn of_a_drop() -> Budget {
        Budget {
            limit: Some((DROP_CALLS, gate::now() + DROP_TIME)),
        }
    }

    /// Take one call from the budget; false when none is left.
    pub(crate) fn take(&mut self) -> bool {
        if self.expired() {
            return false;
        }
        match &mut self.limit {
            None => true,
            Some((0, _)) => false,
            Some((calls, _)) => {
                *calls -= 1;
                true
            }
        }
    }

    /// The time is over. Asked again for a call already taken once the gate
    /// is entered, which can wait for a close.
    pub(crate) fn expired(&self) -> bool {
        self.limit.is_some_and(|(_, until)| gate::now() >= until)
    }
}

/// A listing that owns its anchor.
pub(crate) trait Listing {
    /// The process that made it.
    fn stamp(&self) -> Stamp;

    fn gauges(&self) -> &Gauges;

    /// libdaos keeps memory for this listing.
    fn holds_memory(&self) -> bool;

    /// Never look at that memory again.
    fn forget_memory(&mut self);

    /// Continue the listing without returning keys while libdaos keeps
    /// memory for it, taking every native call from `budget`. `Ok` also when
    /// the budget ran out first.
    fn run_out(&mut self, budget: &mut Budget) -> Result<()>;
}

/// Run the listing until libdaos keeps no memory for it.
pub(crate) fn finish(listing: &mut impl Listing) -> Result<()> {
    listing.stamp().check()?;
    if !listing.holds_memory() {
        return Ok(());
    }
    let r = listing.run_out(&mut Budget { limit: None });
    count_leak(listing);
    r
}

/// What the drop of an iterator does for its listing. In a fork child the
/// memory is a copy and the parent has its own: no call, nothing counted.
/// While the thread unwinds no call is made either, and the memory stays.
pub(crate) fn on_drop(listing: &mut impl Listing) {
    if !listing.holds_memory() || listing.stamp().is_foreign() {
        return;
    }
    if !std::thread::panicking() {
        let _ = listing.run_out(&mut Budget::of_a_drop());
    }
    count_leak(listing);
}

/// Count memory that is still attached, once.
fn count_leak(listing: &mut impl Listing) {
    if listing.holds_memory() {
        listing
            .gauges()
            .enumerations_leaked
            .fetch_add(1, Ordering::SeqCst);
        listing.forget_memory();
    }
}
