// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Allocations of a queued write and of a blocking one over the in-memory
//! backend (features `mock` and `eq`). The backend allocates in every call
//! as well, so each number holds the crate and the backend together: the
//! limits catch an allocation that was added by accident on either path.
//! A test binary of its own, as it has its own allocator, which counts for
//! each thread: the one that started the test allocates now and then too.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Arc;
use std::time::Duration;

use daos::eq::{Eq, EqOptions, Reaper, Waited};
use daos::mock::MemDfs;
use daos::Dfs;

/// What one call allocates today. The in-memory backend copies the name of
/// every native function called and keeps lists of its events, so most of
/// the allocations of a queued write are its own.
const BLOCKING: f64 = 1.0;
const QUEUED: f64 = 12.0;

struct Counting;

thread_local! {
    static CALLS: Cell<u64> = const { Cell::new(0) };
}

/// One allocation more on this thread.
fn count() {
    // Not at the end of a thread, when the counter may be gone.
    let _ = CALLS.try_with(|calls| calls.set(calls.get() + 1));
}

// SAFETY: every call is passed on to the system allocator unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        count();
        // SAFETY: the caller keeps the rules of `alloc`.
        unsafe { System.alloc(l) }
    }

    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        // SAFETY: the caller keeps the rules of `dealloc`.
        unsafe { System.dealloc(p, l) }
    }

    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        count();
        // SAFETY: the caller keeps the rules of `realloc`.
        unsafe { System.realloc(p, l, n) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Allocations of one of `n` calls of `f`, after 64 more to warm up.
fn per_call(n: u64, mut f: impl FnMut()) -> f64 {
    for _ in 0..64 {
        f();
    }
    let before = CALLS.get();
    for _ in 0..n {
        f();
    }
    (CALLS.get() - before) as f64 / n as f64
}

#[test]
fn writes_allocate_no_more_than_before() {
    let mem = Arc::new(MemDfs::new());
    let dfs = Dfs::connect_mock(mem.clone()).unwrap();
    let file = dfs.create("/f").unwrap();
    let data: Arc<[u8]> = vec![7u8; 4096].into();
    // In caller mode everything runs on this thread.
    let q = Eq::new_mock(mem, &EqOptions::new().reaper(Reaper::Caller)).unwrap();
    let blocking = per_call(1000, || file.write_all_at(&data, 0).unwrap());
    let queued = per_call(1000, || {
        let op = q.write_at(&file, data.clone(), 0).unwrap();
        match op.wait(Duration::from_secs(5)) {
            Waited::Done(d) => d.result.unwrap(),
            other => panic!("{other:?}"),
        }
    });
    println!("allocations per write: blocking {blocking}, queued {queued}");
    assert!(blocking <= BLOCKING, "blocking: {blocking}");
    assert!(queued <= QUEUED, "queued: {queued}");
}
