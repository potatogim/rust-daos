// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! The queue layer over the in-memory backend: no DAOS, no network. The
//! numbers hold the crate and the backend together.

use std::sync::Arc;
use std::time::{Duration, Instant};

use daos::eq::{Eq, EqOptions, Reaper, Waited};
use daos::mock::MemDfs;
use daos::Dfs;

use crate::util::*;

pub fn run(args: &Args) -> Res<()> {
    let ops = args.count("ops", 100_000)?;
    let rounds: u32 = args.get("rounds", 1)?;
    let hold: f64 = args.get("hold", 10.0)?;
    let slices: Vec<u64> = args.list("us", "100,1000,10000")?;
    let data: Arc<[u8]> = vec![0x5A; 4 * KIB].into();
    let mem = Arc::new(MemDfs::new());
    let dfs = Dfs::connect_mock(mem.clone())?;
    let f = dfs.create("/f")?;
    for round in 0..rounds {
        let m = measure(|| {
            let mut lat = Vec::with_capacity(ops as usize);
            for _ in 0..ops {
                let t = Instant::now();
                f.write_all_at(&data, 0)?;
                lat.push(t.elapsed().as_nanos() as u64);
            }
            Ok(lat)
        })?;
        Line::new("mock")
            .n("round", round)
            .s("way", "blocking")
            .timed(&m, data.len())
            .print();
        for reaper in [Reaper::Thread, Reaper::Caller] {
            for inline in [true, false] {
                for &us in &slices {
                    mem.complete_inline(inline);
                    let o = EqOptions::new()
                        .reaper(reaper)
                        .poll_slice(Duration::from_micros(us));
                    let q = Eq::new_mock(mem.clone(), &o)?;
                    let m = measure(|| {
                        let mut lat = Vec::with_capacity(ops as usize);
                        for _ in 0..ops {
                            let t = Instant::now();
                            let op = q
                                .write_at(&f, data.clone(), 0)
                                .map_err(|r| r.into_error())?;
                            match op.wait(T) {
                                Waited::Done(d) => d.result?,
                                other => return Err(format!("{other:?}").into()),
                            }
                            lat.push(t.elapsed().as_nanos() as u64);
                        }
                        Ok(lat)
                    })?;
                    Line::new("mock")
                        .n("round", round)
                        .s("way", "queue")
                        .s("reaper", &format!("{reaper:?}"))
                        .s("completes", if inline { "inline" } else { "at a poll" })
                        .n("slice_us", us)
                        .timed(&m, data.len())
                        .print();
                    q.close(T)?;
                }
            }
        }
        mem.complete_inline(false);
        // The queue's thread while one operation does not end.
        for &us in slices.iter().filter(|_| hold > 0.0) {
            let o = EqOptions::new().poll_slice(Duration::from_micros(us));
            let q = Eq::new_mock(mem.clone(), &o)?;
            let held = mem.hold_completions();
            let op = q
                .write_at(&f, data.clone(), 0)
                .map_err(|r| r.into_error())?;
            let m = measure(|| {
                std::thread::sleep(Duration::from_secs_f64(hold));
                Ok(vec![0])
            })?;
            held.release_all();
            match op.wait(T) {
                Waited::Done(d) => d.result?,
                other => return Err(format!("{other:?}").into()),
            }
            q.close(T)?;
            let cpu = (m.used.user + m.used.sys) / m.wall.as_secs_f64();
            Line::new("mock")
                .n("round", round)
                .s("way", "held")
                .n("slice_us", us)
                .n("cpu_per_s", format!("{cpu:.4}"))
                .print();
        }
    }
    f.close()?;
    dfs.close(T)?;
    Ok(())
}
