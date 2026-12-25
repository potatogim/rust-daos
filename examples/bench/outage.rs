// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! I/O while an engine is lost. These modes stop nothing themselves: a
//! script that owns a private test system does, and tells them about it
//! with small files in `dir`. They destroy nothing either; the container is
//! given with `cont=`.
//!
//! Every file of the script ends with a newline, also `burst` and `go`; without
//! one it counts as not written yet. Start with an empty `dir` and an empty POSIX
//! container, one for each `steady`, because the names of the data files are
//! fixed. Times are nanoseconds since the Unix epoch.
//!
//! `steady pool= cont= class= dir=` keeps writing one file through a queue
//! and reads every pass back. Its files are named after the class:
//!
//! | File | Written by | Meaning |
//! |---|---|---|
//! | `<class>.file` | script | the number of the file to use: 0 to 7 for `/f0` to `/f7`, which are made at the start |
//! | `<class>.more` | script | the number of files made so far (8, then 16, ...): make 8 more |
//! | `<class>.passes` | program | passes done |
//! | `burst`, `go` | script | end the pass; start the burst |
//! | `<class>.ready` | program | the pass ended |
//! | `stopped` | script | two times in ns: engine last seen, first gone |
//! | `excluded` | script | time in ns: the pool has left the engine out |
//!
//! The stripe of an erasure-code class must divide 256 KiB.
//!
//! `outage pool= cont= class=SX dir=` keeps writing a file without
//! redundancy, writes `outage.ready` after 64 checked writes, submits nothing
//! more `after=120` seconds after `stopped`, and closes the queue and the
//! crate when the timeouts of the last operations have ended.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use daos::eq::{Eq, EqOptions, Op, Timeout, Waited};
use daos::{Container, Dfs, Error, ErrorClass, File};

use crate::util::*;

const DEPTH: usize = 16;
/// The range the paced passes write.
const SPAN: u64 = 64 << 20;
/// The end of the range the burst writes, from `SPAN` on.
const BURST_END: u64 = SPAN + (256 << 20);
/// Two full stripes of the 64 KiB cell and one of the 128 KiB cell of a
/// class with two data cells.
const PIECE: usize = 256 * KIB;
/// No operation takes longer.
const LIMIT: Duration = Duration::from_secs(180);
/// The timeout of each operation of `outage`.
const TIMEOUT: Duration = Duration::from_secs(30);
/// Refused submits and failed reads are tried again for this long.
const RETRY: Duration = Duration::from_secs(60);

struct Dir(PathBuf);

impl Dir {
    fn new(args: &Args) -> Res<Dir> {
        Ok(Dir(Path::new(args.need("dir")?).to_path_buf()))
    }

    fn text(&self, name: &str) -> Option<String> {
        let t = std::fs::read_to_string(self.0.join(name)).ok()?;
        // A file being written ends without a newline.
        t.ends_with('\n').then(|| t.trim().to_string())
    }

    fn put(&self, name: &str, text: &str) -> Res<()> {
        let tmp = self.0.join(format!("{name}.new"));
        std::fs::write(&tmp, format!("{text}\n"))?;
        Ok(std::fs::rename(tmp, self.0.join(name))?)
    }

    /// Numbers separated by white space.
    fn numbers(&self, name: &str) -> Res<Option<Vec<u64>>> {
        let Some(t) = self.text(name) else {
            return Ok(None);
        };
        let v: Result<Vec<u64>, _> = t.split_whitespace().map(str::parse).collect();
        Ok(Some(v.map_err(|e| format!("{name}: {e}"))?))
    }

    fn wait(&self, name: &str, limit: Duration) -> Res<String> {
        let t = Instant::now();
        loop {
            if let Some(s) = self.text(name) {
                return Ok(s);
            }
            if t.elapsed() > limit {
                return Err(format!("no file {name}").into());
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// (last seen, first gone).
    fn stopped(&self) -> Res<Option<(u64, u64)>> {
        match self.numbers("stopped")?.as_deref() {
            None => Ok(None),
            Some([a, b]) => Ok(Some((*a, *b))),
            Some(v) => Err(format!("stopped: {v:?}").into()),
        }
    }
}

/// What a write may end with after an engine was lost. DFS turns several
/// DAOS codes into `EIO`, which has no class of its own.
fn allowed(e: &Error) -> bool {
    matches!(e, Error::Dfs { op, .. } if *op == "dfs_write") && lost_engine(e)
}

fn lost_engine(e: &Error) -> bool {
    match e.class() {
        ErrorClass::TimedOut
        | ErrorClass::Unreachable
        | ErrorClass::Busy
        | ErrorClass::TryAgain => true,
        ErrorClass::Other => e.raw_os_error() == Some(libc::EIO),
        _ => false,
    }
}

fn describe(e: &Error) -> String {
    format!(
        "{e} [class {:?}, scope {:?}, errno {:?}]",
        e.class(),
        e.scope(),
        e.raw_os_error()
    )
}

/// One pass over a range.
struct Pass {
    began: u64,
    clean: bool,
}

struct Steady {
    dir: Dir,
    name: String,
    q: Eq,
    f: File,
    submitted: u64,
    failed: u64,
    /// Submits that came back because of a DFS error, and because the queue
    /// was full.
    refused: u64,
    full: u64,
    read_retries: u64,
    ready_at_first_poll: u64,
    /// Submit and end of every write that failed or was refused by DFS.
    failures: Vec<(u64, u64)>,
    /// (accepted, start of the last look at which it was not done, latency)
    burst: Vec<(u64, u64, u64)>,
}

struct Flying {
    at: u64,
    len: usize,
    submit: u64,
    /// When the submit had returned the operation.
    accepted: u64,
    start: Instant,
    open_at: u64,
    flight: Flight<(), Vec<u8>>,
}

impl Steady {
    fn write(&mut self, at: u64, len: usize, seed: u64) -> Res<Flying> {
        let mut buf = vec![0u8; len];
        fill(&mut buf, seed, at);
        let first = Instant::now();
        loop {
            let (submit, start) = (now_ns(), Instant::now());
            match self.q.write_at(&self.f, buf, at) {
                Ok(op) => {
                    let accepted = now_ns();
                    self.submitted += 1;
                    let flight = Flight::new(op, start)?;
                    self.ready_at_first_poll += u64::from(flight.is_done());
                    return Ok(Flying {
                        at,
                        len,
                        submit,
                        accepted,
                        start,
                        open_at: 0,
                        flight,
                    });
                }
                Err(r) => {
                    let e = &r.error;
                    let full = matches!(e, Error::QueueFull { .. });
                    // Whether an engine was lost by then is looked at in the end.
                    if !full && !allowed(e) {
                        return Err(format!("refused write: {}", describe(e)).into());
                    }
                    if first.elapsed() > RETRY {
                        return Err(format!("still refused: {}", describe(e)).into());
                    }
                    if full {
                        self.full += 1;
                    } else {
                        self.refused += 1;
                        self.failures.push((submit, now_ns()));
                    }
                    buf = r.buf;
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
        }
    }

    /// Write `from..to` once in pieces of `len`, then read back what was
    /// written. `until` ends the writing early.
    fn pass(
        &mut self,
        range: (u64, u64),
        len: usize,
        seed: u64,
        rate: f64,
        until: Option<Duration>,
    ) -> Res<Pass> {
        let began = now_ns();
        let t0 = Instant::now();
        let mut pace = Pacer::new(rate);
        let mut at = range.0;
        let mut flying: Vec<Flying> = Vec::with_capacity(DEPTH);
        let mut good: Vec<(u64, usize)> = Vec::new();
        let mut clean = true;
        let refused = self.refused;
        loop {
            let more = at < range.1 && until.map_or(true, |u| t0.elapsed() < u);
            if more && flying.len() < DEPTH && pace.due(len).is_none() {
                let w = self.write(at, len, seed)?;
                flying.push(w);
                at += len as u64;
                continue;
            }
            if !more && flying.is_empty() {
                break;
            }
            let mut i = 0;
            while i < flying.len() {
                let look = now_ns();
                if !flying[i].flight.is_done() {
                    flying[i].open_at = look;
                    if flying[i].start.elapsed() > LIMIT {
                        return Err(format!("a write at {} did not end", flying[i].at).into());
                    }
                    i += 1;
                    continue;
                }
                let w = flying.swap_remove(i);
                let (d, ns) = w.flight.collect(T)?;
                if u128::from(ns) > LIMIT.as_nanos() {
                    return Err(format!("a write at {} took {ns} ns", w.at).into());
                }
                if until.is_some() {
                    self.burst.push((w.accepted, w.open_at, ns));
                }
                match d.result {
                    Ok(()) => good.push((w.at, w.len)),
                    Err(e) if allowed(&e) => {
                        eprintln!("{}: write at {}: {}", self.name, w.at, describe(&e));
                        self.failed += 1;
                        clean = false;
                        self.failures.push((w.submit, w.submit + ns));
                    }
                    Err(e) => return Err(format!("write: {}", describe(&e)).into()),
                }
            }
            std::thread::sleep(Duration::from_micros(200));
        }
        for (at, len) in good {
            self.verify(at, len, seed)?;
        }
        Ok(Pass {
            began,
            clean: clean && self.refused == refused,
        })
    }

    fn verify(&mut self, at: u64, len: usize, seed: u64) -> Res<()> {
        let mut buf = vec![0u8; len];
        let t = Instant::now();
        while let Err(e) = self.f.read_exact_at(&mut buf, at) {
            if !lost_engine(&e) || self.dir.stopped()?.is_none() || t.elapsed() > RETRY {
                return Err(format!("read at {at}: {}", describe(&e)).into());
            }
            self.read_retries += 1;
            std::thread::sleep(Duration::from_millis(100));
        }
        match mismatch(&buf, seed, at) {
            Some(i) => Err(format!("a write that returned Ok reads back wrong at {i}").into()),
            None => Ok(()),
        }
    }
}

/// Make the files `/f<from>` and the 7 after it and print their objects.
fn candidates(dfs: &Dfs, name: &str, from: u32) -> Res<()> {
    let cl = class(name)?;
    for i in from..from + 8 {
        let f = file(dfs, &format!("/f{i}"), cl, MIB)?;
        let l = f.layout()?;
        if l.object_class != cl {
            return Err(format!("{name}: the file has class {:?}", l.object_class).into());
        }
        Line::new("steady")
            .s("class", name)
            .n("file", i)
            .s("oid", &l.object_id.to_string())
            .print();
        f.close()?;
    }
    Ok(())
}

pub fn steady(args: &Args) -> Res<()> {
    let name = args.need("class")?.to_string();
    let rate: f64 = args.get("rate", 4.0)?;
    let dir = Dir::new(args)?;
    let cont = Container::open(&args.pool()?, args.need("cont")?)?;
    let cell = cont.properties()?.ec_cell_size.unwrap_or(0);
    let redundancy = class(&name)?.redundancy();
    if let Some(daos::obj::ClassRedundancy::ErasureCode { data, .. }) = redundancy {
        let stripe = cell * u64::from(data);
        if stripe == 0 || PIECE as u64 % stripe != 0 {
            return Err(format!("a stripe of {stripe} bytes does not divide {PIECE}").into());
        }
    }
    let dfs = cont.mount_dfs()?;
    candidates(&dfs, &name, 0)?;
    let mut made = 8;
    let chosen = loop {
        if let Some(n) = dir.text(&format!("{name}.file")) {
            break n;
        }
        if let Some(n) = dir.text(&format!("{name}.more")) {
            if n.parse::<u32>()? == made {
                candidates(&dfs, &name, made)?;
                made += 8;
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    let f = dfs.open_with(
        &format!("/f{chosen}"),
        daos::OpenOptions::new().read(true).write(true),
    )?;
    let (q, _) = queue(&EqOptions::new())?;
    let mut s = Steady {
        dir,
        name: name.clone(),
        q,
        f,
        submitted: 0,
        failed: 0,
        refused: 0,
        full: 0,
        read_retries: 0,
        ready_at_first_poll: 0,
        failures: Vec::new(),
        burst: Vec::new(),
    };
    let (mut seed, mut burst_done) = (0, false);
    // The start of the first clean pass after the exclusion.
    let mut clean_from = None;
    let mut after = 0;
    let t0 = Instant::now();
    while after < 3 || clean_from.is_none() {
        if t0.elapsed() > Duration::from_secs(1800) {
            return Err("no clean pass after the exclusion in 30 minutes".into());
        }
        seed += 1;
        if !burst_done && s.dir.text("burst").is_some() {
            s.dir.put(&format!("{name}.ready"), "1")?;
            s.dir.wait("go", Duration::from_secs(120))?;
            let r = (SPAN, BURST_END);
            s.pass(r, PIECE, seed, 0.0, Some(Duration::from_secs(10)))?;
            burst_done = true;
            continue;
        }
        let p = s.pass((0, SPAN), MIB, seed, rate, None)?;
        s.dir.put(&format!("{name}.passes"), &seed.to_string())?;
        Line::new("steady")
            .s("class", &name)
            .n("pass", seed)
            .n("began", p.began)
            .n("ended", now_ns())
            .n("clean", p.clean)
            .print();
        let excluded = s.dir.numbers("excluded")?.and_then(|v| v.first().copied());
        if excluded.is_some_and(|x| p.began > x) {
            after += 1;
            if p.clean {
                clean_from.get_or_insert(p.began);
            }
        }
    }
    let clean_from = clean_from.expect("the loop ended");
    let (seen, gone) = s.dir.stopped()?.ok_or("no file stopped")?;
    // Errors lie between the stop and the first clean pass.
    for &(submit, end) in &s.failures {
        if end < seen || submit > clean_from {
            return Err(format!("a write of {submit} failed at {end}").into());
        }
    }
    // Accepted before the engine was last seen, and not done at a look that
    // began after it was first gone: in flight when it was lost.
    let affected: Vec<u64> = s
        .burst
        .iter()
        .filter(|w| w.0 < seen && w.1 > gone)
        .map(|w| w.2)
        .collect();
    let st = s.q.stats();
    let agree = st.submitted == s.submitted
        && st.failed == s.failed
        && st.completed == s.submitted - s.failed
        && st.rejected == s.refused + s.full
        && st.queue_full == s.full
        && st.stuck == 0
        && st.event_test_errors + st.poll_errors + st.fini_errors == 0;
    if !agree {
        return Err(format!(
            "submitted {}, failed {}, refused {}, full {}, but {st:?}",
            s.submitted, s.failed, s.refused, s.full
        )
        .into());
    }
    s.q.close(T)?;
    Line::new("steady")
        .s("what", "end")
        .s("class", &name)
        .n("submitted", s.submitted)
        .n("failed", s.failed)
        .n("refused", s.refused)
        .n("queue_full", s.full)
        .n("read_retries", s.read_retries)
        .n("ready_at_first_poll", s.ready_at_first_poll)
        .n("burst_writes", s.burst.len())
        .n("affected", affected.len())
        .n(
            "longest_affected_ns",
            affected.iter().max().copied().unwrap_or(0),
        )
        .s("shown", if affected.is_empty() { "no" } else { "yes" })
        .print();
    s.f.close()?;
    dfs.close(T)?;
    cont.close(T)?;
    Ok(())
}

/// An engine was lost, and before `at`. The program may see the first effect
/// before the script has written its file.
fn lost_before(dir: &Dir, at: u64) -> Res<()> {
    dir.wait("stopped", Duration::from_secs(10))?;
    match dir.stopped()? {
        Some((seen, _)) if at >= seen => Ok(()),
        other => Err(format!("an error at {at}, but the engine: {other:?}").into()),
    }
}

/// The outcomes of the operations of `outage`.
#[derive(Default)]
struct Tally {
    ok: u64,
    failed: u64,
    refused: u64,
    pending: u64,
}

impl Tally {
    /// `end`: when the operation ended, in ns.
    fn result(&mut self, dir: &Dir, r: daos::Result<()>, end: u64) -> Res<()> {
        let Err(e) = r else {
            self.ok += 1;
            return Ok(());
        };
        if !allowed(&e) {
            return Err(format!("write: {}", describe(&e)).into());
        }
        lost_before(dir, end)?;
        if self.failed == 0 {
            eprintln!("first failed write: {}", describe(&e));
        }
        self.failed += 1;
        Ok(())
    }

    /// Take the results of the operations that ended after their timeout,
    /// which was after the loss of the engine.
    fn collect(&mut self, dir: &Dir, open: &mut Vec<Op<(), Vec<u8>>>) -> Res<()> {
        let mut i = 0;
        while i < open.len() {
            if !open[i].is_done() {
                i += 1;
                continue;
            }
            match open.swap_remove(i).wait(Duration::ZERO) {
                Waited::Done(d) => self.result(dir, d.result, now_ns())?,
                other => return Err(format!("{other:?}").into()),
            }
        }
        Ok(())
    }
}

/// A waker that notes the time of its first wake-up, in ns since the epoch.
#[derive(Default)]
struct Woken(AtomicU64);

impl Woken {
    /// Now, when the operation had ended before anybody waited for it.
    fn time(&self) -> u64 {
        match self.0.load(Ordering::SeqCst) {
            0 => now_ns(),
            t => t,
        }
    }
}

/// An operation of `outage` whose timeout has not resolved.
struct Waiting {
    op: Timeout<(), Vec<u8>>,
    woken: Arc<Woken>,
}

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        let _ = self
            .0
            .compare_exchange(0, now_ns(), Ordering::SeqCst, Ordering::SeqCst);
    }
}

pub fn outage(args: &Args) -> Res<()> {
    let name = args.text("class").unwrap_or("SX");
    let rate: f64 = args.get("rate", 4.0)?;
    let after = Duration::from_secs(args.get("after", 120)?);
    let dir = Dir::new(args)?;
    let cont = Container::open(&args.pool()?, args.need("cont")?)?;
    let dfs = cont.mount_dfs()?;
    let f = file(&dfs, "/outage", class(name)?, MIB)?;
    Line::new("outage")
        .s("class", name)
        .s("oid", &f.layout()?.object_id.to_string())
        .print();
    let (q, _) = queue(&EqOptions::new())?;
    let blocks = SPAN / MIB as u64;
    // The system is healthy: every write is Ok and reads back.
    let mut pace = Pacer::new(rate);
    for i in 0..blocks {
        pace.wait(MIB);
        let mut buf = vec![0u8; MIB];
        fill(&mut buf, 1, i * MIB as u64);
        let op = q
            .write_at(&f, buf, i * MIB as u64)
            .map_err(|r| r.into_error())?;
        Flight::new(op, Instant::now())?.collect(T)?.0.result?;
    }
    let mut buf = vec![0u8; MIB];
    for i in 0..blocks {
        f.read_exact_at(&mut buf, i * MIB as u64)?;
        if let Some(at) = mismatch(&buf, 1, i * MIB as u64) {
            return Err(format!("wrong byte at {at}").into());
        }
    }
    dir.put("outage.ready", "1")?;
    // Operations whose timeout has not resolved yet.
    let mut flying: Vec<Waiting> = Vec::new();
    // Operations given back by their timeout; they go on.
    let mut open: Vec<Op<(), Vec<u8>>> = Vec::new();
    let mut n = 0u64;
    let mut t = Tally::default();
    let mut stop_at: Option<Instant> = None;
    loop {
        let stopped = dir.stopped()?;
        if stopped.is_some() && stop_at.is_none() {
            stop_at = Some(Instant::now());
        }
        // The last operations keep their timeouts, which all end first.
        let submitting = !stop_at.is_some_and(|t| t.elapsed() > after);
        if !submitting && flying.is_empty() {
            break;
        }
        if stop_at.is_some_and(|t| t.elapsed() > after + 2 * TIMEOUT) {
            return Err(format!("{} timeouts did not end", flying.len()).into());
        }
        if submitting && q.in_flight() < DEPTH && pace.due(MIB).is_none() {
            let at = (n % blocks) * MIB as u64;
            match q.write_at(&f, vec![0x5A; MIB], at) {
                Ok(op) => {
                    n += 1;
                    flying.push(Waiting {
                        op: op.timeout(TIMEOUT),
                        woken: Arc::default(),
                    });
                }
                Err(r) if allowed(&r.error) => {
                    lost_before(&dir, now_ns())?;
                    t.refused += 1;
                }
                Err(r) => return Err(format!("refused: {}", describe(&r.error)).into()),
            }
        }
        let mut i = 0;
        while i < flying.len() {
            let w = &mut flying[i];
            let id = w.op.id();
            let waker = Waker::from(w.woken.clone());
            let mut cx = Context::from_waker(&waker);
            let Poll::Ready(out) = Pin::new(&mut w.op).poll(&mut cx) else {
                i += 1;
                continue;
            };
            let end = flying.swap_remove(i).woken.time();
            match out {
                Waited::Done(d) => t.result(&dir, d.result, end)?,
                Waited::Pending(op) => {
                    if op.id() != id {
                        return Err(format!("{id} came back as {}", op.id()).into());
                    }
                    // On a healthy system no write takes that long.
                    lost_before(&dir, now_ns())?;
                    t.pending += 1;
                    open.push(op);
                }
                other => return Err(format!("{id}: {other:?}").into()),
            }
        }
        t.collect(&dir, &mut open)?;
        std::thread::sleep(Duration::from_millis(1));
    }
    // Close with whatever is still out.
    let before = q.in_flight();
    let began = Instant::now();
    let closed = q.close(Duration::from_secs(5));
    let close_took = began.elapsed();
    let left = q.in_flight();
    let queues = daos::stats().queues_open;
    let fits = match &closed {
        Ok(()) => left == 0 && queues == 0,
        Err(Error::Busy {
            async_in_flight, ..
        }) => *async_in_flight >= left.max(1) && *async_in_flight <= before,
        Err(Error::TimedOut { op, .. }) => *op == "daos_eq_destroy" && left == 0,
        Err(_) => false,
    };
    if !fits || close_took > Duration::from_secs(10) {
        return Err(format!(
            "close: {closed:?} in {close_took:?}, in flight {before} before, {left} after, \
             {queues} queues open"
        )
        .into());
    }
    let busy = matches!(closed, Err(Error::Busy { .. }));
    let began = Instant::now();
    let report = daos::shutdown(Duration::from_secs(5));
    let shutdown_took = began.elapsed();
    let at_end = q.in_flight();
    let rem = report.remaining;
    let st = daos::stats();
    // The queue. A destroy that outlived the close may end at any moment.
    let queue_fits = match &closed {
        Ok(()) => rem.queues == 0,
        Err(Error::Busy { .. }) => rem.queues == 1,
        Err(_) => rem.queues >= st.queues_open,
    };
    // The handles. The helper thread that closes them also runs the destroy
    // of the queue, so a report that timed out may leave any of them.
    let held = busy && at_end > 0;
    let handles_fit = if held {
        rem.mounts == 1 && rem.containers == 1
    } else if report.timed_out {
        rem.mounts >= st.open.mounts
            && rem.containers >= st.open.containers
            && rem.pools >= st.open.pools
    } else {
        rem.mounts + rem.containers + rem.pools == 0
    };
    // An operation that is still out keeps its container busy. Any other
    // error is one of a release, an unmount, a close or a disconnect.
    let errors_fit = match &report.first_error {
        None => true,
        Some(Error::Busy { .. }) => busy,
        Some(_) => false,
    };
    let fits = queue_fits && handles_fit && errors_fit && st.queues_leaked == 0;
    // Every operation is accounted for: it ended, with a result that is
    // looked at, or it is in flight still.
    let began = Instant::now();
    loop {
        t.collect(&dir, &mut open)?;
        let st = q.stats();
        if st.stuck > 0 || st.event_test_errors + st.poll_errors + st.fini_errors > 0 {
            return Err(format!("errors of the queue: {st:?}").into());
        }
        let agree = st.submitted == n + blocks
            && st.completed == t.ok + blocks
            && st.failed == t.failed
            && st.rejected == t.refused
            && st.in_flight == open.len();
        if agree {
            break;
        }
        // One may have ended between the two looks.
        if began.elapsed() > Duration::from_secs(2) {
            return Err(format!(
                "submitted {n}, ok {}, failed {}, refused {}, open {}, but {st:?}",
                t.ok,
                t.failed,
                t.refused,
                open.len()
            )
            .into());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    Line::new("outage")
        .s("what", "end")
        .n("submitted", n)
        .n("ok", t.ok)
        .n("failed", t.failed)
        .n("refused", t.refused)
        .n("pending", t.pending)
        .n("never_ended", open.len())
        .s("timeout_shown", if t.pending > 0 { "yes" } else { "no" })
        .n("in_flight_at_close", before)
        .n("in_flight_after_close", left)
        .n("in_flight_at_end", at_end)
        .s("close", &format!("{closed:?}"))
        .n("close_ms", close_took.as_millis())
        .n("shutdown_ms", shutdown_took.as_millis())
        .s("shutdown", &format!("{report:?}"))
        .print();
    if !fits || shutdown_took > Duration::from_secs(10) {
        return Err("the report of the shutdown does not fit".into());
    }
    Ok(())
}
