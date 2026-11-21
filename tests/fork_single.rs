// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! A backend made in a fork child of a single-threaded parent closes through
//! a helper thread of its own (feature `mock`). This binary has no test
//! harness, so the parent really has one thread when it forks.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use daos::mock::MemDfs;

/// The `Threads:` line of `/proc/self/status`.
fn threads() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").expect("/proc/self/status");
    status
        .lines()
        .find_map(|l| l.strip_prefix("Threads:"))
        .and_then(|v| v.trim().parse().ok())
        .expect("a Threads line")
}

fn closed(r: &daos::CloseReport) -> (usize, usize, usize) {
    (r.mounts_closed, r.containers_closed, r.pools_closed)
}

fn main() {
    if !cfg!(target_os = "linux") {
        println!("\ntest result: ok. 0 passed; 0 failed; 1 skipped; finished in 0.00s\n");
        return;
    }
    let start = Instant::now();
    // A backend whose helper ran a job, dropped; its thread ends.
    {
        let mem = Arc::new(MemDfs::new());
        let dfs = daos::Dfs::connect_mock(mem.clone()).unwrap();
        assert_eq!(closed(&mem.close_all(Duration::from_secs(5))), (1, 1, 1));
        drop(dfs);
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while threads() != 1 {
        assert!(Instant::now() < deadline, "the helper thread did not end");
        std::thread::sleep(Duration::from_millis(2));
    }
    let code = common::fork_and_wait(|| {
        let mem = Arc::new(MemDfs::new());
        let Ok(dfs) = daos::Dfs::connect_mock(mem.clone()) else {
            return 2;
        };
        if dfs.write("/child", b"1").is_err() {
            return 3;
        }
        let r = mem.close_all(Duration::from_secs(1));
        if closed(&r) != (1, 1, 1) || r.first_error.is_some() {
            return 4;
        }
        // The closes ran on a thread of the child's own helper.
        if threads() < 2 {
            return 5;
        }
        0
    });
    assert_eq!(code, 0, "child exit code");
    println!("test backend_made_in_a_child_closes_through_its_own_helper ... ok");
    println!(
        "\ntest result: ok. 1 passed; 0 failed; 0 skipped; finished in {:.2}s\n",
        start.elapsed().as_secs_f64()
    );
}
