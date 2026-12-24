// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! File and single-value I/O: modes `call`, `compare`, `slice`, `layout`.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Barrier;
use std::time::{Duration, Instant};

use daos::eq::{Eq, EqOptions, Submit};
use daos::obj::{ObjectType, OpenMode};
use daos::File;

use crate::util::*;

/// The byte of operation number `i`, never 0.
fn one_byte(i: usize) -> u8 {
    (i % 251) as u8 + 1
}

fn full(n: usize, len: usize) -> Res<()> {
    if n != len {
        return Err(format!("{n} of {len} bytes").into());
    }
    Ok(())
}

/// Keep `depth` operations of `q` in flight until `next` has passed the last
/// buffer. `size` gives the bytes of a result; it must be that of the
/// buffer. Returns the latencies.
fn drive<R: std::fmt::Debug>(
    q: &Eq,
    depth: usize,
    bufs: &Buffers,
    next: &AtomicU64,
    submit: impl Fn(&Eq, u64, Vec<u8>) -> Submit<R, Vec<u8>>,
    size: impl Fn(R, usize) -> usize,
) -> Res<Vec<u64>> {
    let mut flying = VecDeque::with_capacity(depth);
    let mut lat = Vec::with_capacity(bufs.len() as usize);
    let mut more = true;
    loop {
        while more && flying.len() < depth {
            let i = next.fetch_add(1, Ordering::Relaxed);
            if i >= bufs.len() {
                more = false;
                break;
            }
            let buf = bufs.take(i);
            let start = Instant::now();
            let op = submit(q, i, buf).map_err(|r| r.into_error())?;
            flying.push_back((i, Flight::new(op, start)?));
        }
        let Some((i, f)) = flying.pop_front() else {
            return Ok(lat);
        };
        let (d, ns) = f.collect(T)?;
        full(size(d.result?, d.buf.len()), d.buf.len())?;
        lat.push(ns);
        bufs.put(i, d.buf);
    }
}

/// A file whose content is what `fill` makes of `seed`.
struct Known<'a> {
    file: &'a File,
    seed: u64,
}

impl Known<'_> {
    /// Fill the first `span` bytes.
    fn lay_out(&self, span: u64) -> Res<()> {
        let mut block = vec![0u8; MIB];
        for at in (0..span).step_by(MIB) {
            fill(&mut block, self.seed, at);
            self.file.write_all_at(&block, at)?;
        }
        Ok(())
    }

    /// Buffers for writes: the data of each operation.
    fn to_write(&self, n: u64, len: usize, at: impl Fn(u64) -> u64) -> Res<Buffers> {
        let b = Buffers::new(n, len);
        b.each(|i, buf| {
            fill(buf, self.seed, at(i));
            Ok(())
        })?;
        Ok(b)
    }

    /// Whether every buffer holds what is in the file at its offset.
    fn check(&self, bufs: &Buffers, at: impl Fn(u64) -> u64) -> Res<()> {
        bufs.each(|i, buf| match mismatch(buf, self.seed, at(i)) {
            Some(x) => Err(format!("wrong byte at {x}").into()),
            None => Ok(()),
        })
    }

    /// Read the ranges back that were written, on 16 threads.
    fn read_back(&self, n: u64, len: usize, at: impl Fn(u64) -> u64 + Sync) -> Res<()> {
        let bufs = Buffers::new(n, len);
        blocking(16, &bufs, |i, buf| self.file.read_exact_at(buf, at(i)))?;
        self.check(&bufs, at)
    }
}

/// Every operation as a blocking call `f`, on `threads` threads that begin
/// together. Returns the latencies.
fn blocking(
    threads: usize,
    bufs: &Buffers,
    f: impl Fn(u64, &mut Vec<u8>) -> daos::Result<()> + Sync,
) -> Res<Vec<u64>> {
    let (next, gate) = (AtomicU64::new(0), Barrier::new(threads));
    std::thread::scope(|s| {
        let workers = (0..threads)
            .map(|_| {
                s.spawn(|| -> Res<Vec<u64>> {
                    let mut lat = Vec::new();
                    gate.wait();
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        if i >= bufs.len() {
                            return Ok(lat);
                        }
                        let mut buf = bufs.take(i);
                        let t = Instant::now();
                        f(i, &mut buf)?;
                        lat.push(t.elapsed().as_nanos() as u64);
                        bufs.put(i, buf);
                    }
                })
            })
            .collect();
        join(workers)
    })
}

/// Every operation through `queues`, `depth` in flight on each, with one
/// submitting thread per queue.
fn queued(
    queues: &[Eq],
    depth: usize,
    bufs: &Buffers,
    file: &File,
    write: bool,
    at: impl Fn(u64) -> u64 + Sync,
) -> Res<Vec<u64>> {
    let (next, gate) = (AtomicU64::new(0), Barrier::new(queues.len()));
    std::thread::scope(|s| {
        let (next, gate, at) = (&next, &gate, &at);
        let workers = queues
            .iter()
            .map(|q| {
                s.spawn(move || {
                    gate.wait();
                    if write {
                        let submit = |q: &Eq, i, b| q.write_at(file, b, at(i));
                        drive(q, depth, bufs, next, submit, |(), len| len)
                    } else {
                        let submit = |q: &Eq, i, b| q.read_at(file, b, at(i));
                        drive(q, depth, bufs, next, submit, |n, _| n)
                    }
                })
            })
            .collect();
        join(workers)
    })
}

/// The latencies of all threads, or the first error.
fn join(workers: Vec<std::thread::ScopedJoinHandle<'_, Res<Vec<u64>>>>) -> Res<Vec<u64>> {
    let mut all = Vec::new();
    for w in workers {
        all.extend(w.join().map_err(|_| "a thread panicked")??);
    }
    Ok(all)
}

/// Blocking calls of one thread. The C program `tools/bench/bench.c` makes
/// the same calls with the same keys, sizes and bytes. `round` is the number
/// of the first round.
pub fn call(args: &Args) -> Res<()> {
    let ops = args.count("ops", 2000)?;
    let first: u32 = args.get("round", 0)?;
    let rounds: u32 = args.get("rounds", 1)?;
    for name in args.list::<String>("class", "S1,SX")? {
        let cl = class(&name)?;
        let f = Fixture::new(args, posix(cl))?;
        let dfs = f.cont().mount_dfs()?;
        let obj = f.cont().object(
            oid(f.cont(), ObjectType::MultiHashed, cl)?,
            OpenMode::ReadWrite,
        )?;
        let keys: Vec<String> = (0..ops).map(|i| format!("key-{i:08}")).collect();
        for round in first..first + rounds {
            let report = |what: &str, len: usize, m: &Measured| -> Res<()> {
                f.line("call")?
                    .s("lang", "rust")
                    .s("class", &name)
                    .n("round", round)
                    .s("what", what)
                    .n("size", len)
                    .timed(m, len)
                    .print();
                Ok(())
            };
            let data = file(&dfs, &format!("/call-{round}"), cl, MIB)?;
            let mut buf = vec![0x5Au8; 4 * KIB];
            let m = measure(|| {
                let mut lat = Vec::with_capacity(ops as usize);
                for i in 0..ops {
                    buf.fill(one_byte(i as usize));
                    let t = Instant::now();
                    data.write_all_at(&buf, i * 4096)?;
                    lat.push(t.elapsed().as_nanos() as u64);
                }
                Ok(lat)
            })?;
            report("file_write", buf.len(), &m)?;
            let m = measure(|| {
                let mut lat = Vec::with_capacity(ops as usize);
                for i in 0..ops {
                    buf.fill(0);
                    let t = Instant::now();
                    let n = data.read_at(&mut buf, i * 4096)?;
                    lat.push(t.elapsed().as_nanos() as u64);
                    full(n, buf.len())?;
                    all(&buf, one_byte(i as usize))?;
                }
                Ok(lat)
            })?;
            report("file_read", buf.len(), &m)?;
            for len in [4 * KIB, 1] {
                let akey = format!("a-{len}-{round}");
                let mut value = vec![0u8; len];
                let m = measure(|| {
                    let mut lat = Vec::with_capacity(ops as usize);
                    for (i, k) in keys.iter().enumerate() {
                        value.fill(one_byte(i));
                        let t = Instant::now();
                        obj.put_single(None, k.as_bytes(), akey.as_bytes(), &value)?;
                        lat.push(t.elapsed().as_nanos() as u64);
                    }
                    Ok(lat)
                })?;
                report("put_single", len, &m)?;
                let mut out = vec![0u8; len];
                let m = measure(|| {
                    let mut lat = Vec::with_capacity(ops as usize);
                    for (i, k) in keys.iter().enumerate() {
                        out.fill(0);
                        let t = Instant::now();
                        let n = obj.get_single(None, k.as_bytes(), akey.as_bytes(), &mut out)?;
                        lat.push(t.elapsed().as_nanos() as u64);
                        if n != Some(len) {
                            return Err(format!("{k}: {n:?}").into());
                        }
                        all(&out, one_byte(i))?;
                    }
                    Ok(lat)
                })?;
                report("get_single", len, &m)?;
            }
            data.close()?;
            dfs.remove_file(&format!("/call-{round}"))?;
        }
        obj.close()?;
        dfs.close(T)?;
        drop(dfs);
        f.finish()?;
    }
    Ok(())
}

/// Every byte is `b`.
fn all(buf: &[u8], b: u8) -> Res<()> {
    match buf.iter().position(|&x| x != b) {
        Some(i) => Err(format!("byte {i} is {}, not {b}", buf[i]).into()),
        None => Ok(()),
    }
}

/// The same number of operations in flight, from as many blocking threads
/// or from 1, 2 or 4 queues with one submitting thread each. Reads are of a
/// file that nothing writes. Each way of writing has data of its own, which
/// is read back before the next one writes there.
pub fn compare(args: &Args) -> Res<()> {
    let ops = args.count("ops", 4000)?;
    // Operations of 1 MiB: fewer.
    let large = args.count("large", 64)?;
    let rounds: u32 = args.get("rounds", 1)?;
    let span: u64 = args.count("mib", 64)? << 20;
    let limit: usize = args.get("large_max", 64)?;
    let levels: Vec<usize> = args.list("n", "1,4,16,64,256")?;
    if !span.is_power_of_two() || large * MIB as u64 > span || ops * 4096 > span {
        return Err("mib must be a power of 2 and hold every operation once".into());
    }
    for name in args.list::<String>("class", "S1,SX")? {
        let cl = class(&name)?;
        let f = Fixture::new(args, posix(cl))?;
        let dfs = f.cont().mount_dfs()?;
        let (to_read, to_write) = (
            file(&dfs, "/read", cl, MIB)?,
            file(&dfs, "/write", cl, MIB)?,
        );
        let mut seed = 1;
        let source = Known {
            file: &to_read,
            seed,
        };
        wait_for_space(&f)?;
        source.lay_out(span)?;
        for round in 0..rounds {
            for (len, total) in [(4 * KIB, ops), (MIB, large)] {
                // 7919 is odd, so no offset comes twice within the span.
                let at = |i: u64| (i * 7919 * len as u64) % span;
                for &n in levels.iter().filter(|&&n| len < MIB || n <= limit) {
                    for write in [true, false] {
                        // `None`: threads.
                        let ways = [None, Some(1), Some(2), Some(4)]
                            .into_iter()
                            .filter(|q| q.map_or(true, |q| n % q == 0));
                        for queues in ways {
                            let line = |way: &str| -> Res<Line> {
                                Ok(f.line("compare")?
                                    .s("class", &name)
                                    .n("round", round)
                                    .s("what", if write { "write" } else { "read" })
                                    .n("size", len)
                                    .n("concurrency", n)
                                    .s("way", way))
                            };
                            let target = if write {
                                wait_for_space(&f)?;
                                seed += 1;
                                Known {
                                    file: &to_write,
                                    seed,
                                }
                            } else {
                                Known { ..source }
                            };
                            let bufs = if write {
                                target.to_write(total, len, at)?
                            } else {
                                Buffers::new(total, len)
                            };
                            let file = target.file;
                            if let Some(queues) = queues {
                                let depth = n / queues;
                                let o = EqOptions::new().max_in_flight(depth);
                                let (mut qs, mut contexts) = (Vec::new(), Vec::new());
                                for _ in 0..queues {
                                    let (q, c) = queue(&o)?;
                                    qs.push(q);
                                    contexts.push(c);
                                }
                                let m = measure(|| queued(&qs, depth, &bufs, file, write, at))?;
                                let (mut claimed, mut beside) = (0, 0);
                                for q in &qs {
                                    let s = q.stats();
                                    claimed += s.claimed_at_submit;
                                    beside += s.tests_beside_poll;
                                    q.close(T)?;
                                }
                                line("queues")?
                                    .n("queues", queues)
                                    .n("depth", depth)
                                    .s("contexts", &contexts.join(","))
                                    .n("claimed_at_submit", claimed)
                                    .n("tests_beside_poll", beside)
                                    .timed(&m, len)
                                    .print();
                            } else {
                                let m = measure(|| {
                                    blocking(n, &bufs, |i, b| {
                                        if write {
                                            file.write_all_at(b, at(i))
                                        } else {
                                            file.read_exact_at(b, at(i))
                                        }
                                    })
                                })?;
                                line("threads")?.n("threads", n).timed(&m, len).print();
                            }
                            if write {
                                target.read_back(total, len, at)?;
                            } else {
                                target.check(&bufs, at)?;
                            }
                        }
                    }
                }
            }
        }
        to_read.close()?;
        to_write.close()?;
        dfs.close(T)?;
        drop(dfs);
        f.finish()?;
    }
    Ok(())
}

/// Latency for several poll slices of the queue's thread.
pub fn slice(args: &Args) -> Res<()> {
    let ops = args.count("ops", 4000)?;
    let rounds: u32 = args.get("rounds", 1)?;
    let name = args.text("class").unwrap_or("SX");
    let cl = class(name)?;
    let f = Fixture::new(args, posix(cl))?;
    let dfs = f.cont().mount_dfs()?;
    let data = file(&dfs, "/data", cl, MIB)?;
    let span = 16 * MIB as u64;
    let known = Known {
        file: &data,
        seed: 1,
    };
    known.lay_out(span)?;
    let kv = f.cont().kv(
        oid(f.cont(), ObjectType::KvHashed, cl)?,
        OpenMode::ReadWrite,
    )?;
    let keys: Vec<String> = (0..256).map(|i| format!("k{i}")).collect();
    for (i, k) in keys.iter().enumerate() {
        kv.put(None, k, &[one_byte(i)])?;
    }
    for round in 0..rounds {
        for us in args.list::<u64>("us", "100,1000,10000")? {
            for depth in [1usize, 64] {
                let o = EqOptions::new()
                    .poll_slice(Duration::from_micros(us))
                    .max_in_flight(depth);
                for what in ["file_read", "kv_get"] {
                    let (q, _) = queue(&o)?;
                    let next = AtomicU64::new(0);
                    let len = if what == "kv_get" { 1 } else { 4 * KIB };
                    let bufs = Buffers::new(ops, len);
                    let at = |i: u64| (i * 7919 * 4096) % span;
                    let key = |i: u64| (i % keys.len() as u64) as usize;
                    let m = if what == "kv_get" {
                        let m = measure(|| {
                            let submit = |q: &Eq, i, b| q.kv_get(&kv, &keys[key(i)], b);
                            // A missing value counts as no byte.
                            drive(&q, depth, &bufs, &next, submit, |n, _| n.unwrap_or(0))
                        })?;
                        bufs.each(|i, b| all(b, one_byte(key(i))))?;
                        m
                    } else {
                        let m = measure(|| {
                            let submit = |q: &Eq, i, b| q.read_at(&data, b, at(i));
                            drive(&q, depth, &bufs, &next, submit, |n, _| n)
                        })?;
                        known.check(&bufs, at)?;
                        m
                    };
                    q.close(T)?;
                    f.line("slice")?
                        .s("class", name)
                        .n("round", round)
                        .s("what", what)
                        .n("size", len)
                        .n("slice_us", us)
                        .n("depth", depth)
                        .timed(&m, len)
                        .print();
                }
            }
        }
    }
    kv.close()?;
    data.close()?;
    dfs.close(T)?;
    drop(dfs);
    f.finish()
}

/// One call for a whole file against pieces of one chunk through a queue.
pub fn layout(args: &Args) -> Res<()> {
    let rounds: u32 = args.get("rounds", 1)?;
    let sizes: Vec<usize> = args.list("mib", "16,256")?;
    let depth: usize = args.get("depth", 16)?;
    for name in args.list::<String>("class", "SX")? {
        let cl = class(&name)?;
        let f = Fixture::new(args, posix(cl))?;
        let dfs = f.cont().mount_dfs()?;
        for round in 0..rounds {
            for &mib in &sizes {
                for chunk in [MIB, 4 * MIB] {
                    let size = mib * MIB;
                    let path = format!("/f-{round}-{mib}-{chunk}");
                    let data = file(&dfs, &path, cl, chunk)?;
                    let lay = data.layout()?;
                    let geo = lay.object_id.geometry();
                    let report = |what: &str, way: &str, m: &Measured, len: usize| -> Res<()> {
                        f.line("layout")?
                            .s("class", &name)
                            .s("found", &format!("{:?}", lay.object_class))
                            .n("groups", geo.map_or(0, |g| g.groups))
                            .n("shards_per_group", geo.map_or(0, |g| g.shards_per_group))
                            .n("round", round)
                            .n("file_mib", mib)
                            .n("chunk", lay.chunk_size)
                            .s("what", what)
                            .s("way", way)
                            .timed(m, len)
                            .print();
                        Ok(())
                    };
                    // Both ways: buffers ready before, bytes compared after,
                    // and data of their own.
                    let ways = [("one call", size), ("split", chunk)];
                    for (seed, (way, len)) in (1..).zip(ways) {
                        let known = Known { file: &data, seed };
                        let n = (size / len) as u64;
                        let at = |i: u64| i * len as u64;
                        let q = match way {
                            "split" => Some([queue(&EqOptions::new())?.0]),
                            _ => None,
                        };
                        for write in [true, false] {
                            let bufs = if write {
                                wait_for_space(&f)?;
                                known.to_write(n, len, at)?
                            } else {
                                Buffers::new(n, len)
                            };
                            let m = measure(|| match &q {
                                Some(q) => queued(q, depth, &bufs, &data, write, at),
                                None if write => {
                                    blocking(1, &bufs, |i, b| data.write_all_at(b, at(i)))
                                }
                                None => blocking(1, &bufs, |i, b| data.read_exact_at(b, at(i))),
                            })?;
                            if !write {
                                known.check(&bufs, at)?;
                            }
                            report(if write { "write" } else { "read" }, way, &m, len)?;
                        }
                        if let Some([q]) = q {
                            q.close(T)?;
                        }
                    }
                    data.close()?;
                    dfs.remove_file(&path)?;
                }
            }
        }
        dfs.close(T)?;
        drop(dfs);
        f.finish()?;
    }
    Ok(())
}
