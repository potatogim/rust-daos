// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Arguments, JSON lines, times and the container of a run.

use std::collections::BTreeMap;
use std::fmt::Display;
use std::future::Future;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use daos::cont::ContainerCreate;
use daos::eq::{Done, Eq, EqOptions, Op, Waited};
use daos::obj::{ClassHints, ObjectClass, ObjectId, ObjectType};
use daos::{Container, Dfs, File, OpenOptions, Pool};

pub type Res<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub const KIB: usize = 1 << 10;
pub const MIB: usize = 1 << 20;
/// The limit of a wait that should never be reached.
pub const T: Duration = Duration::from_secs(120);

/// The `key=value` words of the command line.
pub struct Args(BTreeMap<String, String>);

impl Args {
    pub fn parse(words: impl Iterator<Item = String>) -> Res<Args> {
        let mut m = BTreeMap::new();
        for w in words {
            let (k, v) = w
                .split_once('=')
                .ok_or_else(|| format!("not key=value: {w}"))?;
            m.insert(k.to_string(), v.to_string());
        }
        Ok(Args(m))
    }

    pub fn text(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }

    pub fn get<V: FromStr>(&self, key: &str, default: V) -> Res<V> {
        match self.0.get(key) {
            None => Ok(default),
            Some(v) => v
                .parse()
                .map_err(|_| format!("bad value: {key}={v}").into()),
        }
    }

    /// A number above zero.
    pub fn count(&self, key: &str, default: u64) -> Res<u64> {
        match self.get(key, default)? {
            0 => Err(format!("{key} must be above 0").into()),
            n => Ok(n),
        }
    }

    /// A list separated by commas.
    pub fn list<V: FromStr>(&self, key: &str, default: &str) -> Res<Vec<V>> {
        let v = self.text(key).unwrap_or(default);
        v.split(',')
            .map(|x| {
                x.parse()
                    .map_err(|_| format!("bad value: {key}={v}").into())
            })
            .collect()
    }

    pub fn need(&self, key: &str) -> Res<&str> {
        self.text(key)
            .ok_or_else(|| format!("{key}= is missing").into())
    }

    pub fn pool(&self) -> Res<String> {
        match self.text("pool") {
            Some(p) => Ok(p.to_string()),
            None => std::env::var("DAOS_POOL").map_err(|_| "pool= or DAOS_POOL is missing".into()),
        }
    }
}

/// One JSON object on one line.
pub struct Line(String);

impl Line {
    pub fn new(mode: &str) -> Line {
        let mut l = Line(String::new());
        l = l.s("mode", mode).s("crate", env!("CARGO_PKG_VERSION"));
        if let Ok(c) = std::env::var("BENCH_COMMIT") {
            l = l.s("commit", &c);
        }
        if let Ok(v) = std::env::var("DAOS_VERSION") {
            l = l.s("daos", &v);
        }
        l
    }

    fn key(&mut self, k: &str) {
        self.0.push(if self.0.is_empty() { '{' } else { ',' });
        self.0.push_str(&format!("\"{k}\":"));
    }

    /// A string.
    pub fn s(mut self, k: &str, v: &str) -> Line {
        self.key(k);
        self.0.push('"');
        for c in v.chars() {
            match c {
                '"' | '\\' => self.0.extend(['\\', c]),
                c if (c as u32) < 0x20 => self.0.push(' '),
                c => self.0.push(c),
            }
        }
        self.0.push('"');
        self
    }

    /// A number or a truth value.
    pub fn n(mut self, k: &str, v: impl Display) -> Line {
        self.key(k);
        self.0.push_str(&v.to_string());
        self
    }

    /// Rate, latency and CPU time of a measured part.
    pub fn timed(self, m: &Measured, bytes_per_op: usize) -> Line {
        let secs = m.wall.as_secs_f64();
        let ops = m.lat.len() as f64;
        self.n("ops", m.lat.len())
            .n("seconds", format!("{secs:.6}"))
            .n("ops_per_s", format!("{:.1}", ops / secs))
            .n(
                "mib_per_s",
                format!("{:.2}", ops * bytes_per_op as f64 / MIB as f64 / secs),
            )
            .n("mean_ns", format!("{:.0}", secs * 1e9 / ops))
            .n("p50_ns", percentile(&m.lat, 50))
            .n("p99_ns", percentile(&m.lat, 99))
            .n("cpu_user_s", format!("{:.4}", m.used.user))
            .n("cpu_sys_s", format!("{:.4}", m.used.sys))
            .n("ctx_voluntary", m.used.voluntary)
            .n("ctx_involuntary", m.used.involuntary)
    }

    pub fn print(mut self) {
        self.0.push('}');
        println!("{}", self.0);
    }
}

/// `p` percent of the values are at most this one.
pub fn percentile(sorted: &[u64], p: usize) -> u64 {
    match sorted.len() {
        0 => 0,
        n => sorted[((n * p).div_ceil(100)).clamp(1, n) - 1],
    }
}

/// CPU time and context switches of the process.
#[derive(Clone, Copy)]
pub struct Usage {
    pub user: f64,
    pub sys: f64,
    pub voluntary: i64,
    pub involuntary: i64,
}

pub fn usage() -> Usage {
    // SAFETY: a zeroed rusage is valid, and the call fills it.
    let u = unsafe {
        let mut u: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &mut u);
        u
    };
    let secs = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    Usage {
        user: secs(u.ru_utime),
        sys: secs(u.ru_stime),
        voluntary: u.ru_nvcsw as i64,
        involuntary: u.ru_nivcsw as i64,
    }
}

/// A measured part: the latencies in ns, sorted, the wall time and the use
/// of the CPU.
pub struct Measured {
    pub lat: Vec<u64>,
    pub wall: Duration,
    pub used: Usage,
}

/// Run `f`, which returns the latency of each operation.
pub fn measure(f: impl FnOnce() -> Res<Vec<u64>>) -> Res<Measured> {
    let (u0, t0) = (usage(), Instant::now());
    let mut lat = f()?;
    let (wall, u1) = (t0.elapsed(), usage());
    lat.sort_unstable();
    Ok(Measured {
        lat,
        wall,
        used: Usage {
            user: u1.user - u0.user,
            sys: u1.sys - u0.sys,
            voluntary: u1.voluntary - u0.voluntary,
            involuntary: u1.involuntary - u0.involuntary,
        },
    })
}

/// Nanoseconds since the Unix epoch: comparable with other processes.
pub fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64)
}

/// Bytes that depend on `seed` and on their offset in the file, so any part
/// of a range can be checked by itself. `offset` is a multiple of 8.
pub fn fill(buf: &mut [u8], seed: u64, offset: u64) {
    for (i, w) in buf.chunks_mut(8).enumerate() {
        let x = (offset / 8 + i as u64)
            .wrapping_add(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15))
            .wrapping_mul(0xBF58_476D_1CE4_E5B9);
        let b = (x ^ (x >> 29)).to_le_bytes();
        w.copy_from_slice(&b[..w.len()]);
    }
}

/// The first offset at which `buf` is not what `fill` writes.
pub fn mismatch(buf: &[u8], seed: u64, offset: u64) -> Option<u64> {
    let mut want = vec![0u8; buf.len()];
    fill(&mut want, seed, offset);
    if want == buf {
        return None;
    }
    let i = buf.iter().zip(&want).position(|(a, b)| a != b)?;
    Some(offset + i as u64)
}

/// The buffers of a measured part, one per operation: they are filled before
/// it and checked after it, so the part itself holds the I/O alone,
/// whichever way it is made.
pub struct Buffers(Vec<Mutex<Vec<u8>>>);

impl Buffers {
    /// `n` buffers of `len` bytes. They are written here, not only
    /// allocated: the pages of zeroed memory can come at the first access,
    /// which would be inside the measured part, and more so for a few large
    /// buffers than for many small ones.
    pub fn new(n: u64, len: usize) -> Buffers {
        Buffers((0..n).map(|_| Mutex::new(vec![0xFF; len])).collect())
    }

    pub fn len(&self) -> u64 {
        self.0.len() as u64
    }

    /// The buffer of operation `i`, which leaves an empty one there.
    pub fn take(&self, i: u64) -> Vec<u8> {
        std::mem::take(&mut *self.slot(i))
    }

    pub fn put(&self, i: u64, buf: Vec<u8>) {
        *self.slot(i) = buf;
    }

    fn slot(&self, i: u64) -> std::sync::MutexGuard<'_, Vec<u8>> {
        self.0[i as usize].lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Call `f` with every operation and its buffer.
    pub fn each(&self, mut f: impl FnMut(u64, &mut Vec<u8>) -> Res<()>) -> Res<()> {
        (0..self.len()).try_for_each(|i| f(i, &mut self.slot(i)))
    }
}

/// Wait until every target of the pool is at least half free again. DAOS
/// keeps data that was overwritten or removed until it is aggregated, by
/// default when the system is idle, and slows writes down when space gets
/// short (seen from 60 % used on), which must not happen in a measured part.
pub fn wait_for_space(f: &Fixture) -> Res<()> {
    let began = Instant::now();
    loop {
        let s = f.pool.query()?.space;
        let share = [s.scm, s.nvme]
            .iter()
            .filter(|m| m.total > 0)
            .map(|m| m.free_min as f64 * f64::from(s.targets) / m.total as f64)
            .fold(1.0, f64::min);
        if share >= 0.5 {
            return Ok(());
        }
        if began.elapsed() > Duration::from_secs(300) {
            return Err(format!("a target stays at {share:.2} of its space").into());
        }
        std::thread::sleep(Duration::from_secs(2));
    }
}

/// The pool of a run and the container it made there.
pub struct Fixture {
    pub pool: Pool,
    cont: Option<Container>,
    pub uuid: String,
    /// The container is still to be destroyed.
    made: bool,
}

impl Fixture {
    pub fn new(args: &Args, spec: ContainerCreate) -> Res<Fixture> {
        let name = args.pool()?;
        let pool = Pool::connect(&name)?;
        let uuid = pool.create_container(&spec)?.to_string();
        eprintln!("container {uuid} in {name}");
        let mut f = Fixture {
            pool,
            cont: None,
            uuid,
            made: true,
        };
        f.cont = Some(f.pool.open_container(&f.uuid)?);
        Ok(f)
    }

    pub fn cont(&self) -> &Container {
        self.cont.as_ref().expect("open until the end")
    }

    /// The pool, as every line describes it.
    pub fn line(&self, mode: &str) -> Res<Line> {
        let i = self.pool.query()?;
        Ok(Line::new(mode)
            .n("engines", i.nodes)
            .n("targets", i.targets - i.disabled_targets))
    }

    /// Close and destroy the container and leave the pool, with the errors.
    pub fn finish(mut self) -> Res<()> {
        self.destroy()?;
        Ok(self.pool.close(T)?)
    }

    fn destroy(&mut self) -> Res<()> {
        if !self.made {
            return Ok(());
        }
        // Tried once: a failure is reported, and the drop does not repeat it.
        self.made = false;
        let closed = self.cont.take().map_or(Ok(()), |c| c.close(T));
        self.pool
            .destroy_container(&self.uuid, true)
            .map_err(|e| format!("container {} is left: {e}", self.uuid))?;
        Ok(closed?)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if let Err(e) = self.destroy() {
            eprintln!("at the end of the run: {e}");
        }
    }
}

/// The containers of the runs: POSIX, and with redundancy at rank level for
/// a class that has it.
pub fn posix(class: ObjectClass) -> ContainerCreate {
    let spec = ContainerCreate::new().layout(daos::cont::Layout::Posix);
    match class.redundancy() {
        Some(daos::obj::ClassRedundancy::None) | None => spec.redundancy_factor(0),
        Some(_) => spec
            .redundancy_factor(1)
            .redundancy_level(daos::cont::RedundancyLevel::Rank),
    }
}

pub fn class(name: &str) -> Res<ObjectClass> {
    ObjectClass::from_name(name).map_err(|e| format!("{name}: {e}").into())
}

/// A new object id of `ty` and `class`.
pub fn oid(c: &Container, ty: ObjectType, class: ObjectClass) -> Res<ObjectId> {
    Ok(c.oid_allocator().next(ty, class, ClassHints::default())?)
}

/// A new file of `class`.
pub fn file(dfs: &Dfs, path: &str, class: ObjectClass, chunk: usize) -> Res<File> {
    let mut o = OpenOptions::new();
    o.read(true).write(true).create_new(true);
    o.object_class(class.id()).chunk_size(chunk as u64);
    Ok(dfs.open_with(path, &o)?)
}

/// A queue, and which network context it got: "shared" when the client log
/// (`D_LOG_FILE`, mask `WARN`) gained the warning about the shared context,
/// "own" when it did not, "unknown" without a log.
pub fn queue(o: &EqOptions) -> Res<(Eq, &'static str)> {
    let log = std::env::var("D_LOG_FILE").ok();
    let read = |from: usize| {
        let t = std::fs::read(log.as_ref()?).ok()?;
        t.get(from..).map(<[u8]>::to_vec)
    };
    let before = read(0).map(|t| t.len());
    let q = Eq::new(o)?;
    let context = match before.and_then(read) {
        None => "unknown",
        Some(t) if String::from_utf8_lossy(&t).contains("Failed to create CART context") => {
            "shared"
        }
        Some(_) => "own",
    };
    Ok((q, context))
}

/// A waker that notes when it was woken first.
struct Stamp {
    base: Instant,
    at: AtomicU64,
}

impl Wake for Stamp {
    fn wake(self: Arc<Self>) {
        let ns = (self.base.elapsed().as_nanos() as u64).max(1);
        let _ = self
            .at
            .compare_exchange(0, ns, Ordering::SeqCst, Ordering::SeqCst);
    }
}

enum State<R, B> {
    Open(Op<R, B>),
    Ready(Done<R, B>),
}

/// An operation whose latency does not depend on when its result is
/// collected: the waker on the reaping thread notes the time.
pub struct Flight<R, B> {
    stamp: Arc<Stamp>,
    state: State<R, B>,
}

impl<R: std::fmt::Debug, B> Flight<R, B> {
    /// `start`: taken right before the submit.
    pub fn new(mut op: Op<R, B>, start: Instant) -> Res<Flight<R, B>> {
        let stamp = Arc::new(Stamp {
            base: start,
            at: AtomicU64::new(0),
        });
        let waker = Waker::from(stamp.clone());
        let state = match Pin::new(&mut op).poll(&mut Context::from_waker(&waker)) {
            Poll::Pending => State::Open(op),
            Poll::Ready(d) => {
                stamp.clone().wake();
                State::Ready(d?)
            }
        };
        Ok(Flight { stamp, state })
    }

    pub fn is_done(&self) -> bool {
        match &self.state {
            State::Open(op) => op.is_done(),
            State::Ready(_) => true,
        }
    }

    /// The result, and the latency in ns. The waker runs right after the
    /// result is there; when it has not run yet, now is the time.
    pub fn collect(self, limit: Duration) -> Res<(Done<R, B>, u64)> {
        let d = match self.state {
            State::Ready(d) => d,
            State::Open(op) => match op.wait(limit) {
                Waited::Done(d) => d,
                other => return Err(format!("no result: {other:?}").into()),
            },
        };
        let ns = match self.stamp.at.load(Ordering::SeqCst) {
            0 => self.stamp.base.elapsed().as_nanos() as u64,
            ns => ns,
        };
        Ok((d, ns))
    }
}

/// Keeps a rate of bytes per second by sleeping.
pub struct Pacer {
    start: Instant,
    rate: f64,
    sent: f64,
}

impl Pacer {
    /// `mib_per_s` 0: no limit.
    pub fn new(mib_per_s: f64) -> Pacer {
        Pacer {
            start: Instant::now(),
            rate: mib_per_s * MIB as f64,
            sent: 0.0,
        }
    }

    /// How long to wait before `bytes` more may go out; they are counted
    /// when that is `None`.
    pub fn due(&mut self, bytes: usize) -> Option<Duration> {
        if self.rate > 0.0 {
            let at = Duration::from_secs_f64(self.sent / self.rate);
            let now = self.start.elapsed();
            if at > now {
                return Some(at - now);
            }
        }
        self.sent += bytes as f64;
        None
    }

    pub fn wait(&mut self, bytes: usize) {
        while let Some(d) = self.due(bytes) {
            std::thread::sleep(d);
        }
    }
}
