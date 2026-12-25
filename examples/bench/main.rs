// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Measurements of the crate against a DAOS system:
//! `bench <mode> [key=value ...]`.
//!
//! | Mode | What it measures |
//! |---|---|
//! | `call` | one thread of blocking calls: file I/O and single values |
//! | `compare` | blocking threads against event queues at equal concurrency |
//! | `slice` | latency for several values of `EqOptions::poll_slice` |
//! | `list` | key listings per batch size, and the ways to list a directory |
//! | `layout` | one large call against a split at the chunk size |
//! | `soak` | queues and reconnects for a long time, with checks |
//! | `mock` | the queue layer over the in-memory backend (feature `mock`) |
//! | `steady`, `outage` | I/O while an engine is lost; see `outage.rs` |
//!
//! Every result is one JSON line on stdout; notes go to stderr. Common keys:
//! `pool` (default `$DAOS_POOL`), `ops`, `rounds`, `class`. All modes but
//! `mock`, `steady` and `outage` make a container of their own in the pool
//! and destroy it at the end, also after an error. The exit status is 1 after
//! an unexpected error or a failed check; `steady` and `outage` count failed
//! operations in their results instead.
//!
//! It is built with feature `eq`, and mode `mock` needs `mock` too:
//! `cargo run --release --features eq,mock --example bench -- mock`.
//!
//! The numbers of a virtual machine or of a busy system say how two ways of
//! doing the same thing compare there, and nothing about other systems.

mod io;
mod list;
#[cfg(feature = "mock")]
mod mem;
mod outage;
mod soak;
mod util;

use std::process::ExitCode;

use util::{Args, Res};

fn run() -> Res<()> {
    let mut words = std::env::args().skip(1);
    let mode = words.next().ok_or("usage: bench <mode> [key=value ...]")?;
    let args = Args::parse(words)?;
    if mode == "mock" {
        #[cfg(feature = "mock")]
        return mem::run(&args);
        #[cfg(not(feature = "mock"))]
        return Err("mode mock needs --features mock,eq".into());
    }
    // SAFETY: first DAOS call of main, before any other thread is started.
    let report = unsafe { daos::init(&daos::InitOptions::default())? };
    for w in &report.warnings {
        eprintln!("warning: {w}");
    }
    match mode.as_str() {
        "call" => io::call(&args),
        "compare" => io::compare(&args),
        "slice" => io::slice(&args),
        "layout" => io::layout(&args),
        "list" => list::run(&args),
        "soak" => soak::run(&args),
        "steady" => outage::steady(&args),
        "outage" => outage::outage(&args),
        _ => Err(format!("unknown mode {mode}").into()),
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}
