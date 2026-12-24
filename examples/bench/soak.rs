// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! A long run of three loads at once in one process: checked I/O through a
//! queue, operations whose `Op` is dropped at once, and reconnects.
//!
//! `soak pool=<pool> [minutes=30] [class=SX] [rate=0] [parts=io,drop,connect]
//! [warm=5000]` with `rate` in MiB/s for each of the two writers (0: no
//! limit). `warm` reconnects are made before the time starts: the DAOS client
//! allocates a buffer of some 42 MiB once and touches it bit by bit, so the
//! resident memory rises for about 4,500 reconnects and then no more. A line is
//! printed every 10 s. The run fails at the first error, wrong byte or
//! counter that must stay 0, and at the end when handles are left, too
//! little was done, or the memory of the process kept growing (judged for
//! runs of 30 minutes or more).

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use daos::cont::ContainerOptions;
use daos::eq::{Eq, EqOptions};
use daos::{Access, Container, Dfs, Error, File};

use crate::util::*;

const DEPTH: usize = 16;
const SPAN: u64 = 64 << 20;
/// Operations dropped per batch.
const BATCH: u64 = 10_000;
/// The limit for a retry of a full queue and for the end of a batch.
const STUCK: Duration = Duration::from_secs(60);

#[derive(Default)]
struct Shared {
    stop: AtomicBool,
    failed: Mutex<Option<String>>,
    passes: AtomicU64,
    submitted_io: AtomicU64,
    submitted_drop: AtomicU64,
    full: AtomicU64,
    reconnects: AtomicU64,
}

impl Shared {
    fn stopped(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }

    /// Note the error of a part and stop the others.
    fn note(&self, part: &str, r: Res<()>) {
        if let Err(e) = r {
            let mut f = self.failed.lock().unwrap_or_else(|p| p.into_inner());
            f.get_or_insert(format!("{part}: {e}"));
            self.stop.store(true, Ordering::SeqCst);
        }
    }
}

/// No operation of `q` is stuck and no event call failed.
fn healthy(q: &Eq) -> Res<()> {
    let s = q.stats();
    let bad = s.failed
        + s.stuck as u64
        + s.event_test_errors
        + s.poll_errors
        + s.fini_errors
        + s.waker_panics
        + s.drop_panics;
    if bad > 0 {
        return Err(format!("errors of the queue: {s:?}").into());
    }
    Ok(())
}

/// Write the whole file in two operation sizes and read it back.
fn checked_io(sh: &Shared, q: &Eq, f: &File, rate: f64) -> Res<()> {
    let mut pace = Pacer::new(rate);
    let half = SPAN / 2;
    let parts: Vec<(u64, usize)> = (0..half)
        .step_by(MIB)
        .map(|at| (at, MIB))
        .chain((half..SPAN).step_by(4 * KIB).map(|at| (at, 4 * KIB)))
        .collect();
    let mut seed = 0;
    while !sh.stopped() {
        seed += 1;
        let mut flying = VecDeque::new();
        for &(at, len) in &parts {
            pace.wait(len);
            let mut buf = vec![0u8; len];
            fill(&mut buf, seed, at);
            let op = q.write_at(f, buf, at).map_err(|r| r.into_error())?;
            sh.submitted_io.fetch_add(1, Ordering::SeqCst);
            flying.push_back(op);
            if flying.len() == DEPTH {
                let op = flying.pop_front().expect("not empty");
                Flight::new(op, Instant::now())?.collect(STUCK)?.0.result?;
            }
        }
        for op in flying {
            Flight::new(op, Instant::now())?.collect(STUCK)?.0.result?;
        }
        let mut flying = VecDeque::new();
        let check = |(at, op): (u64, daos::eq::Op<usize, Vec<u8>>)| -> Res<()> {
            let d = Flight::new(op, Instant::now())?.collect(STUCK)?.0;
            let n = d.result?;
            if n != d.buf.len() {
                return Err(format!("read {n} bytes at {at}").into());
            }
            match mismatch(&d.buf, seed, at) {
                Some(i) => Err(format!("pass {seed}: wrong byte at {i}").into()),
                None => Ok(()),
            }
        };
        for &(at, len) in &parts {
            let op = q
                .read_at(f, vec![0u8; len], at)
                .map_err(|r| r.into_error())?;
            sh.submitted_io.fetch_add(1, Ordering::SeqCst);
            flying.push_back((at, op));
            if flying.len() == DEPTH {
                check(flying.pop_front().expect("not empty"))?;
            }
        }
        flying.into_iter().try_for_each(check)?;
        sh.passes.fetch_add(1, Ordering::SeqCst);
    }
    Ok(())
}

/// Writes whose `Op` is dropped at once; every batch is read back before
/// its ranges are written again.
fn dropped(sh: &Shared, q: &Eq, f: &File, rate: f64) -> Res<()> {
    let mut pace = Pacer::new(rate);
    let mut seed = 1 << 32;
    while !sh.stopped() {
        seed += 1;
        let mut done = 0;
        while done < BATCH && !sh.stopped() {
            pace.wait(4 * KIB);
            let at = done * 4096;
            let mut buf = vec![0u8; 4 * KIB];
            fill(&mut buf, seed, at);
            let t = Instant::now();
            loop {
                match q.write_at(f, buf, at) {
                    Ok(op) => {
                        drop(op);
                        break;
                    }
                    Err(r) if matches!(r.error, Error::QueueFull { .. }) => {
                        sh.full.fetch_add(1, Ordering::SeqCst);
                        if t.elapsed() > STUCK {
                            return Err("the queue stays full".into());
                        }
                        healthy(q)?;
                        buf = r.buf;
                        std::thread::sleep(Duration::from_micros(200));
                    }
                    Err(r) => return Err(r.into_error().into()),
                }
            }
            sh.submitted_drop.fetch_add(1, Ordering::SeqCst);
            done += 1;
        }
        let t = Instant::now();
        while q.in_flight() > 0 || q.abandoned() > 0 {
            healthy(q)?;
            if t.elapsed() > STUCK {
                return Err(format!("still in flight: {}", q.in_flight()).into());
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        healthy(q)?;
        let mut buf = vec![0u8; MIB];
        let end = done * 4096;
        for at in (0..end).step_by(MIB) {
            let len = (end - at).min(MIB as u64) as usize;
            f.read_exact_at(&mut buf[..len], at)?;
            if let Some(i) = mismatch(&buf[..len], seed, at) {
                return Err(format!("dropped writes, seed {seed}: wrong byte at {i}").into());
            }
        }
    }
    Ok(())
}

/// Connect, mount, read one file and close, again and again. Read-only
/// connections are not shared with the read-write ones of the other parts.
/// Ends when the run stops, or after `limit` rounds.
fn reconnect(sh: &Shared, pool: &str, cont: &str, want: &[u8], limit: u64) -> Res<()> {
    let o = ContainerOptions::new(pool, cont).access(Access::ReadOnly);
    let mut last = (0, 0);
    for _ in 0..limit {
        if sh.stopped() {
            break;
        }
        let c = Container::open_with(&o)?;
        let d = c.mount_dfs()?;
        let g = (c.generation(), d.generation());
        if g.0 <= last.0 || g.1 <= last.1 {
            return Err(format!("generations {g:?} after {last:?}").into());
        }
        last = g;
        if d.read("/fixed")? != want {
            return Err("the fixed file has other bytes".into());
        }
        d.close(STUCK)?;
        c.close(STUCK)?;
        sh.reconnects.fetch_add(1, Ordering::SeqCst);
    }
    Ok(())
}

/// Resident memory in MiB.
fn rss() -> Res<f64> {
    let t = std::fs::read_to_string("/proc/self/statm")?;
    let pages: f64 = t
        .split_whitespace()
        .nth(1)
        .ok_or("no resident size in statm")?
        .parse()?;
    // SAFETY: no pointers.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    Ok(pages * page as f64 / MIB as f64)
}

fn median(v: &[f64]) -> f64 {
    let mut v = v.to_vec();
    v.sort_by(f64::total_cmp);
    v.get(v.len() / 2).copied().unwrap_or(0.0)
}

/// Slope of the least-squares line through (minute, MiB).
fn slope(v: &[(f64, f64)]) -> f64 {
    let n = v.len() as f64;
    let (mx, my) = (
        v.iter().map(|p| p.0).sum::<f64>() / n,
        v.iter().map(|p| p.1).sum::<f64>() / n,
    );
    let num: f64 = v.iter().map(|p| (p.0 - mx) * (p.1 - my)).sum();
    let den: f64 = v.iter().map(|p| (p.0 - mx) * (p.0 - mx)).sum();
    if den > 0.0 {
        num / den
    } else {
        0.0
    }
}

/// The counters that must hold in the middle of the run.
fn steady_counters(queues: usize) -> Res<()> {
    let s = daos::stats();
    let o = s.open;
    if o.pools > 2 || o.containers > 2 || o.mounts > 2 {
        return Err(format!("open handles grew: {o:?}").into());
    }
    if s.queues_open != queues
        || s.queues_leaked > 0
        || s.deferred_release_errors > 0
        || s.enumerations_leaked > 0
        || s.helper_panics > 0
    {
        return Err(format!("counters: {s:?}").into());
    }
    Ok(())
}

pub fn run(args: &Args) -> Res<()> {
    let minutes: f64 = args.get("minutes", 30.0)?;
    let rate: f64 = args.get("rate", 0.0)?;
    let parts: Vec<String> = args.list("parts", "io,drop,connect")?;
    let has = |p: &str| parts.iter().any(|x| x == p);
    let pool_name = args.pool()?;
    let cl = class(args.text("class").unwrap_or("SX"))?;
    let f = Fixture::new(args, posix(cl))?;
    let dfs: Dfs = f.cont().mount_dfs()?;
    let fixed: Vec<u8> = {
        let mut b = vec![0u8; 64 * KIB];
        fill(&mut b, 7, 0);
        b
    };
    dfs.write("/fixed", &fixed)?;
    let (io_file, drop_file) = (file(&dfs, "/io", cl, MIB)?, file(&dfs, "/drop", cl, MIB)?);
    let (io_q, _) = queue(&EqOptions::new())?;
    let (drop_q, _) = queue(&EqOptions::new())?;
    if has("connect") {
        let warm = args.get("warm", 5000)?;
        reconnect(&Shared::default(), &pool_name, &f.uuid, &fixed, warm)?;
        eprintln!("{warm} reconnects made to warm up");
    }
    let sh = Shared::default();
    let mut samples: Vec<(f64, f64)> = Vec::new();
    let t0 = Instant::now();
    let watched: Res<()> = std::thread::scope(|s| {
        if has("io") {
            s.spawn(|| sh.note("io", checked_io(&sh, &io_q, &io_file, rate)));
        }
        if has("drop") {
            s.spawn(|| sh.note("drop", dropped(&sh, &drop_q, &drop_file, rate)));
        }
        if has("connect") {
            s.spawn(|| {
                sh.note(
                    "connect",
                    reconnect(&sh, &pool_name, &f.uuid, &fixed, u64::MAX),
                )
            });
        }
        let mut next = Duration::from_secs(10);
        let end = Duration::from_secs_f64(minutes * 60.0);
        let watch = || -> Res<()> {
            while !sh.stopped() && t0.elapsed() < end {
                std::thread::sleep(Duration::from_millis(100));
                if t0.elapsed() < next {
                    continue;
                }
                next += Duration::from_secs(10);
                let at = t0.elapsed().as_secs_f64() / 60.0;
                let mib = rss()?;
                samples.push((at, mib));
                let s = daos::stats();
                let space = f.pool.query()?.space;
                let share = |m: daos::pool::MediaSpace| {
                    if m.total == 0 {
                        1.0
                    } else {
                        m.free as f64 / m.total as f64
                    }
                };
                let free = share(space.scm).min(share(space.nvme));
                Line::new("soak")
                    .n("minute", format!("{at:.2}"))
                    .n("rss_mib", format!("{mib:.2}"))
                    .n("pool_free", format!("{free:.3}"))
                    .n("passes", sh.passes.load(Ordering::SeqCst))
                    .n("dropped", sh.submitted_drop.load(Ordering::SeqCst))
                    .n("queue_full", sh.full.load(Ordering::SeqCst))
                    .n("reconnects", sh.reconnects.load(Ordering::SeqCst))
                    .n("open_pools", s.open.pools)
                    .n("open_containers", s.open.containers)
                    .n("open_mounts", s.open.mounts)
                    .n("queues_open", s.queues_open)
                    .n("async_in_flight", s.async_in_flight)
                    .n("async_abandoned", s.async_abandoned)
                    .n("deferred_pending", s.deferred_pending)
                    .s("io_queue", &format!("{:?}", io_q.stats()))
                    .s("drop_queue", &format!("{:?}", drop_q.stats()))
                    .print();
                steady_counters(2)?;
                healthy(&io_q)?;
                healthy(&drop_q)?;
                if free < 0.2 {
                    return Err(format!("only {free:.3} of the pool is free").into());
                }
            }
            Ok(())
        };
        let r = { watch }();
        sh.stop.store(true, Ordering::SeqCst);
        r
    });
    watched?;
    if let Some(e) = sh.failed.lock().unwrap_or_else(|p| p.into_inner()).take() {
        return Err(e.into());
    }
    // The queues agree with what was submitted.
    for (name, q, n) in [
        ("io", &io_q, sh.submitted_io.load(Ordering::SeqCst)),
        ("drop", &drop_q, sh.submitted_drop.load(Ordering::SeqCst)),
    ] {
        healthy(q)?;
        let s = q.stats();
        if s.submitted != n || s.completed != n {
            return Err(format!("{name}: {n} operations, but {s:?}").into());
        }
        q.close(STUCK)?;
    }
    drop((io_q, drop_q));
    io_file.close()?;
    drop_file.close()?;
    dfs.close(STUCK)?;
    drop(dfs);
    f.finish()?;
    let s = daos::stats();
    let o = s.open;
    let left = o.pools
        + o.containers
        + o.mounts
        + s.queues_open
        + s.queue_destroys_pending
        + s.async_in_flight
        + s.async_abandoned
        + s.deferred_pending;
    if left > 0 || s.queues_leaked + s.deferred_release_errors + s.enumerations_leaked > 0 {
        return Err(format!("left at the end: {s:?}").into());
    }
    // The memory: the last third against the third before it.
    let third = minutes / 3.0;
    let part = |a: f64, b: f64| -> Vec<(f64, f64)> {
        samples
            .iter()
            .copied()
            .filter(|p| p.0 >= a && p.0 < b)
            .collect()
    };
    let mib = |v: &[(f64, f64)]| median(&v.iter().map(|p| p.1).collect::<Vec<_>>());
    let grown = mib(&part(2.0 * third, f64::MAX)) - mib(&part(third, 2.0 * third));
    let slope = slope(&part(third, f64::MAX));
    let (passes, drops, connects) = (
        sh.passes.load(Ordering::SeqCst),
        sh.submitted_drop.load(Ordering::SeqCst),
        sh.reconnects.load(Ordering::SeqCst),
    );
    Line::new("soak")
        .s("what", "end")
        .n("minutes", minutes)
        .n("passes", passes)
        .n("dropped", drops)
        .n("reconnects", connects)
        .n("rss_grown_mib", format!("{grown:.2}"))
        .n("rss_slope_mib_per_min", format!("{slope:.3}"))
        .print();
    if minutes >= 30.0 {
        if (has("io") && passes < 10)
            || (has("drop") && drops < BATCH)
            || (has("connect") && connects < 100)
        {
            return Err("too little was done".into());
        }
        if grown > 4.0 || slope > 0.2 {
            return Err(format!("memory grew: {grown:.2} MiB, {slope:.3} MiB per minute").into());
        }
    }
    Ok(())
}
