// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Reaping: the thread of a queue in thread mode.

use std::sync::Arc;

use super::queue::{EqInner, Life};

/// Start the reaper thread of `q`; false when it could not be started.
pub(crate) fn start(q: &Arc<EqInner>) -> bool {
    #[cfg(all(test, feature = "mock"))]
    if testing::take_thread_failure() {
        return false;
    }
    let q2 = Arc::clone(q);
    std::thread::Builder::new()
        .name(q.options.name().to_string())
        .spawn(move || run(q2))
        .is_ok()
}

/// The loop of the reaper thread. It holds the queue until it leaves.
fn run(q: Arc<EqInner>) {
    let mut s = q.lock();
    #[cfg(all(test, feature = "mock"))]
    let mut reported = false;
    loop {
        // The queue takes no submit for good and nothing is admitted.
        if s.life == Life::Closed && s.idle() {
            break;
        }
        // Nothing in flight: wait.
        #[cfg(all(test, feature = "mock"))]
        if !reported {
            reported = true;
            drop(s);
            q.backend.registry().hook("ReaperIdle", &());
            s = q.lock();
            continue;
        }
        s = q.cv.wait(s).unwrap_or_else(|e| e.into_inner());
        #[cfg(all(test, feature = "mock"))]
        {
            reported = false;
        }
    }
    drop(s);
    #[cfg(all(test, feature = "mock"))]
    q.backend.registry().hook("ReaperLeaves", &());
    q.reaper_left();
}

/// Test switches of the reaper.
#[cfg(all(test, feature = "mock"))]
pub(crate) mod testing {
    use std::cell::Cell;

    thread_local! {
        /// The next start of a reaper thread on this thread fails.
        static FAIL: Cell<bool> = const { Cell::new(false) };
    }

    /// Make the next start of a reaper thread on this thread fail.
    pub(crate) fn fail_next_thread() {
        FAIL.with(|f| f.set(true));
    }

    pub(super) fn take_thread_failure() -> bool {
        FAIL.with(|f| f.replace(false))
    }
}
