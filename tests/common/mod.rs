// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Shared helpers for the test binaries, mostly for the subprocess-based ones
//! (`harness = false`).
//!
//! In those, every case that depends on process-global state (`daos::init`, the
//! environment, fork, the system and pool-mode rules) runs in its own
//! subprocess: the test binary re-executes itself with `RUST_DAOS_CASE=<name>`
//! and checks the child's exit status and output.

#![allow(dead_code)]
// c_long is i64 on the 64-bit targets DAOS runs on, not everywhere.
#![allow(clippy::unnecessary_cast)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::ffi::OsStr;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use daos::array::ArrayRange;
use daos::obj::{
    u64_key, ClassHints, Cond, Object, ObjectClass, ObjectId, ObjectType, OpenMode, Recx,
};
use daos::tx::TxMode;
use daos::{Container, Error, Health, Pool, Tx, Uuid};

/// Exit status a case uses to report "skipped".
pub const SKIP: i32 = 77;

/// The system allocator with a count of its calls, for the binaries that make
/// it their `#[global_allocator]`.
pub struct CountingAlloc;

static ALLOCATOR_CALLS: AtomicU64 = AtomicU64::new(0);

impl CountingAlloc {
    /// Calls of the process so far: allocations, frees and changes of size.
    pub fn calls() -> u64 {
        ALLOCATOR_CALLS.load(Ordering::SeqCst)
    }
}

// SAFETY: every call is passed on to the system allocator unchanged.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        ALLOCATOR_CALLS.fetch_add(1, Ordering::SeqCst);
        // SAFETY: the caller keeps the rules of `alloc`.
        unsafe { System.alloc(l) }
    }

    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        ALLOCATOR_CALLS.fetch_add(1, Ordering::SeqCst);
        // SAFETY: the caller keeps the rules of `dealloc`.
        unsafe { System.dealloc(p, l) }
    }

    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        ALLOCATOR_CALLS.fetch_add(1, Ordering::SeqCst);
        // SAFETY: the caller keeps the rules of `realloc`.
        unsafe { System.realloc(p, l, n) }
    }
}

/// Prefix of cases that run only with `--ignored` (they need more DAOS
/// engines than a single-engine test system has; see tests/README.md).
pub const IGNORED_PREFIX: &str = "multi_engine_";

/// Prefix of cases that run only when named exactly and
/// `RUST_DAOS_MANUAL=1` is set (they change the DAOS system; see
/// tests/README.md). `--ignored` does not select them.
pub const MANUAL_PREFIX: &str = "manual_";

/// True when manual cases may run.
fn manual_allowed() -> bool {
    std::env::var("RUST_DAOS_MANUAL").as_deref() == Ok("1")
}

/// One test case.
pub struct Case {
    pub name: &'static str,
    pub run: fn(),
    /// Environment changes for the child: `Some(v)` sets, `None` removes.
    pub env: &'static [(&'static str, Option<&'static str>)],
}

/// Shorthand for a case without environment changes.
pub const fn case(name: &'static str, run: fn()) -> Case {
    Case {
        name,
        run,
        env: &[],
    }
}

/// Run the hidden case `helper_<name>` of this test binary as a subprocess
/// with extra environment; returns true when it exits with status 0.
pub fn run_helper(name: &str, env: &[(&str, &str)]) -> bool {
    helper_output(name, env).is_some()
}

/// As [`run_helper`]: what the helper has printed when it exits with status 0.
pub fn helper_output(name: &str, env: &[(&str, &str)]) -> Option<String> {
    let exe = std::env::current_exe().expect("current_exe");
    let mut cmd = Command::new(exe);
    cmd.env("RUST_DAOS_CASE", format!("helper_{name}"));
    for (k, v) in env {
        cmd.env(k, v);
    }
    let out = cmd.output().expect("spawn helper");
    if !out.status.success() {
        eprintln!(
            "helper {name} failed: {:?}\n{}{}",
            out.status,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        return None;
    }
    Some(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Mark the running case as skipped and exit.
pub fn skip(reason: &str) -> ! {
    println!("SKIPPED: {reason}");
    std::process::exit(SKIP);
}

/// Run the `daos` tool (`RUST_DAOS_TOOL`, default `daos`). A case that needs
/// it is skipped where the tool cannot be started, and fails there with
/// `RUST_DAOS_REQUIRE_REAL=1`.
pub fn daos_tool(args: &[impl AsRef<OsStr>]) -> std::process::Output {
    match start_daos_tool(args) {
        Ok(out) => out,
        Err(e) => {
            if std::env::var("RUST_DAOS_REQUIRE_REAL").as_deref() == Ok("1") {
                panic!("RUST_DAOS_REQUIRE_REAL=1 but the `daos` tool cannot be run: {e}");
            }
            skip(&format!("the `daos` tool cannot be run: {e}"));
        }
    }
}

/// As [`daos_tool`], with the error when the tool cannot be started.
pub fn start_daos_tool(args: &[impl AsRef<OsStr>]) -> std::io::Result<std::process::Output> {
    let tool = std::env::var("RUST_DAOS_TOOL").unwrap_or_else(|_| "daos".into());
    Command::new(&tool)
        .args(args)
        .stdin(Stdio::null())
        .output()
        .map_err(|e| std::io::Error::new(e.kind(), format!("{tool}: {e}")))
}

/// The words of `RUST_DAOS_CASE_WRAPPER`; empty when it is unset, empty or
/// only blanks. The runner and the case children decide by this alone.
pub fn case_wrapper() -> Vec<String> {
    std::env::var("RUST_DAOS_CASE_WRAPPER")
        .unwrap_or_default()
        .split_whitespace()
        .map(String::from)
        .collect()
}

/// The command that starts the child of one case: the test binary, or,
/// when `RUST_DAOS_CASE_WRAPPER` names words, those words followed by the
/// test binary. Every case child is started through this function; the
/// helper processes a case starts itself are not.
fn case_command(exe: &Path, wrapper: &[String]) -> Command {
    match wrapper.split_first() {
        Some((program, args)) => {
            let mut cmd = Command::new(program);
            cmd.args(args).arg(exe);
            cmd
        }
        None => Command::new(exe),
    }
}

/// Entry point of a `harness = false` test binary.
///
/// `prepare` runs once in the parent and returns environment variables passed
/// to every child (for example the directory of the built C mock).
pub fn run_main(cases: &[Case], prepare: impl FnOnce() -> Vec<(String, String)>) {
    if let Ok(name) = std::env::var("RUST_DAOS_CASE") {
        let case = cases.iter().find(|c| c.name == name).unwrap_or_else(|| {
            eprintln!("unknown case {name}");
            std::process::exit(2)
        });
        if case.name.starts_with(MANUAL_PREFIX) && !manual_allowed() {
            skip("a manual case runs only with RUST_DAOS_MANUAL=1");
        }
        (case.run)();
        std::process::exit(0);
    }

    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "--list") {
        for c in cases {
            println!("{}: test", c.name);
        }
        return;
    }
    let exact = args.iter().any(|a| a == "--exact");
    let ignored = args
        .iter()
        .any(|a| a == "--ignored" || a == "--include-ignored");
    let filters: Vec<&String> = args.iter().filter(|a| !a.starts_with('-')).collect();
    let selected: Vec<&Case> = cases
        .iter()
        // `helper_*` cases are only run by other cases as subprocesses.
        .filter(|c| !c.name.starts_with("helper_"))
        .filter(|c| ignored || !c.name.starts_with(IGNORED_PREFIX))
        // A manual case only when named exactly and allowed.
        .filter(|c| {
            !c.name.starts_with(MANUAL_PREFIX)
                || (manual_allowed() && exact && filters.iter().any(|f| c.name == f.as_str()))
        })
        .filter(|c| {
            filters.is_empty()
                || filters.iter().any(|f| {
                    if exact {
                        c.name == f.as_str()
                    } else {
                        c.name.contains(f.as_str())
                    }
                })
        })
        .collect();

    let shared_env = prepare();
    let exe = std::env::current_exe().expect("current_exe");
    let timeout = Duration::from_secs(
        std::env::var("RUST_DAOS_CASE_TIMEOUT")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(600),
    );
    // A wrapper of the case children (a memory checker), and the case that
    // proves it is applied: that case passes only with the status the
    // wrapper ends with when it reported an error.
    let wrapper = case_wrapper();
    let control = std::env::var("RUST_DAOS_CASE_WRAPPER_CONTROL")
        .ok()
        .filter(|v| !v.is_empty());
    // The status of a reported error: 1 to 255, but not 0, that of a clean
    // run, nor SKIP, that of a skipped case, since a control passed with
    // either would prove nothing. Any other value stops the run before the
    // first case.
    let control_status: Option<i32> = match std::env::var_os("RUST_DAOS_CASE_WRAPPER_STATUS") {
        None => None,
        Some(v) => match v.to_str().and_then(|v| v.trim().parse::<i32>().ok()) {
            Some(n) if (1..=255).contains(&n) && n != SKIP => Some(n),
            _ => {
                println!(
                    "RUST_DAOS_CASE_WRAPPER_STATUS must be a number from 1 to 255 other than \
                     {SKIP}, not {v:?}"
                );
                std::process::exit(101);
            }
        },
    };
    let mut control_ok = false;
    println!("\nrunning {} tests (one subprocess each)", selected.len());
    let (mut passed, mut failed, mut skipped) = (0, 0, 0);
    let mut failures = Vec::new();
    let mut skips: Vec<(String, &str)> = Vec::new();
    let start = Instant::now();
    for c in &selected {
        let mut cmd = case_command(&exe, &wrapper);
        cmd.env("RUST_DAOS_CASE", c.name)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (k, v) in &shared_env {
            cmd.env(k, v);
        }
        for (k, v) in c.env {
            match v {
                Some(v) => cmd.env(k, v),
                None => cmd.env_remove(k),
            };
        }
        // A manual case gets a pool of its own, made here and destroyed
        // here whatever the child does.
        let manual = if c.name.starts_with(MANUAL_PREFIX) {
            match ManualPool::create() {
                Ok(p) => {
                    cmd.env("RUST_DAOS_MANUAL_POOL", &p.uuid);
                    Some(p)
                }
                Err(e) => {
                    failed += 1;
                    println!("test {} ... FAILED (no pool: {e})", c.name);
                    failures.push((c.name, String::new(), e));
                    continue;
                }
            }
        } else {
            None
        };
        let t0 = Instant::now();
        let (status, out, err) = run_with_timeout(cmd, timeout);
        let secs = t0.elapsed().as_secs_f64();
        // A manual case whose pool could not be destroyed has failed,
        // whatever the case itself returned.
        let mut status = status;
        let mut err = err;
        if let Some(p) = manual {
            let uuid = p.uuid.clone();
            match p.destroy() {
                Ok(()) => println!("manual pool {uuid}: destroyed"),
                Err(e) => {
                    println!("manual pool {uuid}: destroy failed: {e}");
                    err.push_str(&format!("\nmanual pool {uuid} was not destroyed: {e}\n"));
                    if matches!(status, Some(0) | Some(SKIP)) {
                        status = None;
                    }
                }
            }
        }
        if control.as_deref() == Some(c.name) && status != Some(SKIP) {
            if control_status.is_some() && status == control_status {
                control_ok = true;
                status = Some(0);
            } else {
                err.push_str(&format!(
                    "\nthe control case ended with {status:?}, not with the status of a \
                     reported error ({control_status:?}): the wrapper did not check it\n"
                ));
                status = None;
            }
        }
        match status {
            Some(0) => {
                passed += 1;
                println!("test {} ... ok ({secs:.2}s)", c.name);
            }
            Some(SKIP) => {
                skipped += 1;
                let reason = out
                    .lines()
                    .find(|l| l.starts_with("SKIPPED"))
                    .unwrap_or("SKIPPED");
                println!("test {} ... skipped: {reason}", c.name);
                skips.push((reason.to_string(), c.name));
            }
            other => {
                failed += 1;
                println!("test {} ... FAILED ({other:?}, {secs:.2}s)", c.name);
                failures.push((c.name, out.clone(), err.clone()));
            }
        }
        if std::env::var_os("RUST_DAOS_SHOW_OUTPUT").is_some() && !matches!(status, Some(SKIP)) {
            for l in out.lines().chain(err.lines()) {
                println!("    | {l}");
            }
        }
    }
    if !wrapper.is_empty() && !control_ok {
        failed += 1;
        let why = format!(
            "RUST_DAOS_CASE_WRAPPER is set, but the case named by \
             RUST_DAOS_CASE_WRAPPER_CONTROL ({control:?}) with RUST_DAOS_CASE_WRAPPER_STATUS \
             ({control_status:?}) did not run and pass"
        );
        println!("{why}");
        failures.push(("RUST_DAOS_CASE_WRAPPER_CONTROL", String::new(), why));
    }
    for (name, out, err) in &failures {
        println!("\n---- {name} stdout ----\n{out}\n---- {name} stderr ----\n{err}");
    }
    if !skips.is_empty() {
        // Skips per reason, so that a skipped width (for example a class that
        // needs more engines) is not mistaken for a pass.
        skips.sort();
        println!("\nskipped, by reason:");
        let mut i = 0;
        while i < skips.len() {
            let reason = &skips[i].0;
            let names: Vec<&str> = skips
                .iter()
                .skip(i)
                .take_while(|s| &s.0 == reason)
                .map(|s| s.1)
                .collect();
            println!("  {reason}: {}", names.join(", "));
            i += names.len();
        }
    }
    let verdict = if failed == 0 { "ok" } else { "FAILED" };
    println!(
        "\ntest result: {verdict}. {passed} passed; {failed} failed; {skipped} skipped; finished in {:.2}s\n",
        start.elapsed().as_secs_f64()
    );
    if failed > 0 {
        std::process::exit(101);
    }
}

/// The `dmg` command (`RUST_DAOS_DMG`, default `dmg`).
fn dmg() -> Command {
    Command::new(std::env::var("RUST_DAOS_DMG").unwrap_or_else(|_| "dmg".into()))
}

/// Run `dmg -j <args>` and return its JSON reply, or why it failed.
fn dmg_json(args: &[&str]) -> Result<String, String> {
    let out = dmg()
        .arg("-j")
        .args(args)
        .stdin(Stdio::null())
        .output()
        .map_err(|e| format!("dmg {args:?}: {e}"))?;
    let text = String::from_utf8_lossy(&out.stdout).into_owned();
    if !out.status.success() {
        return Err(format!(
            "dmg {args:?}: {:?}\n{text}{}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        ));
    }
    Ok(text)
}

/// The first `"uuid"` value of a JSON reply.
fn json_uuid(reply: &str) -> Option<String> {
    let at = reply.find("\"uuid\"")? + "\"uuid\"".len();
    let rest = reply[at..].trim_start().strip_prefix(':')?.trim_start();
    let rest = rest.strip_prefix('"')?;
    Some(rest[..rest.find('"')?].to_string())
}

/// A pool made with `dmg` for one manual case.
pub struct ManualPool {
    pub uuid: String,
}

impl ManualPool {
    /// Look up the pool of `DAOS_POOL` first, then create a pool and make
    /// sure it is not that one. Only the created UUID is ever destroyed.
    fn create() -> Result<ManualPool, String> {
        let keep = std::env::var("DAOS_POOL").map_err(|_| "DAOS_POOL is not set".to_string())?;
        let kept = json_uuid(&dmg_json(&["pool", "query", &keep])?)
            .ok_or_else(|| format!("no UUID in the reply for {keep}"))?;
        let label = format!("rust-daos-manual-{}", std::process::id());
        // The size arguments; a DAOS release or a small system may need
        // other ones than the default.
        let sizes =
            std::env::var("RUST_DAOS_MANUAL_POOL_ARGS").unwrap_or_else(|_| "--size=1G".into());
        let mut args = vec!["pool", "create"];
        args.extend(sizes.split_whitespace());
        args.push(&label);
        let reply = dmg_json(&args)?;
        let uuid = json_uuid(&reply).ok_or_else(|| format!("no UUID in the reply: {reply}"))?;
        if uuid.eq_ignore_ascii_case(&kept) {
            return Err(format!("the created pool {uuid} is {keep}; stopped"));
        }
        Ok(ManualPool { uuid })
    }

    /// Destroy the created pool by UUID.
    fn destroy(self) -> Result<(), String> {
        dmg_json(&["pool", "destroy", "--force", "--recursive", &self.uuid]).map(|_| ())
    }
}

/// Evict every handle of pool `uuid` (`dmg pool evict`).
pub fn dmg_pool_evict(uuid: &str) -> Result<(), String> {
    dmg_json(&["pool", "evict", uuid]).map(|_| ())
}

/// Run a case process in its own process group. The leader is polled with
/// `WNOWAIT`, so it stays unreaped and its group id cannot be reused; on
/// exit or timeout the whole group is killed (a case may leave descendants
/// behind), then the leader is reaped and the output collected.
fn run_with_timeout(mut cmd: Command, timeout: Duration) -> (Option<i32>, String, String) {
    use std::os::unix::process::CommandExt;
    cmd.process_group(0);
    let mut child = cmd.spawn().expect("spawn test subprocess");
    let pid = child.id() as libc::pid_t;
    let mut so = child.stdout.take().unwrap();
    let mut se = child.stderr.take().unwrap();
    let to = std::thread::spawn(move || {
        let mut s = String::new();
        let _ = so.read_to_string(&mut s);
        s
    });
    let te = std::thread::spawn(move || {
        let mut s = String::new();
        let _ = se.read_to_string(&mut s);
        s
    });
    let deadline = Instant::now() + timeout;
    loop {
        // SAFETY: zeroed siginfo_t is a valid out-parameter.
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        // SAFETY: waits for our own child without reaping it.
        let r = unsafe {
            libc::waitid(
                libc::P_PID,
                pid as libc::id_t,
                &mut info,
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            )
        };
        if r == 0 && info.si_signo == libc::SIGCHLD {
            break;
        }
        if r != 0 && std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
            break;
        }
        if Instant::now() >= deadline {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    // SAFETY: the group of our unreaped child; its id cannot be reused yet.
    unsafe { libc::kill(-pid, libc::SIGKILL) };
    let status = child.wait().expect("wait");
    let out = to.join().unwrap();
    let mut err = te.join().unwrap();
    let code = status.code();
    if code.is_none() {
        use std::os::unix::process::ExitStatusExt;
        err.push_str(&format!("\n[terminated by signal {:?}]", status.signal()));
    }
    (code, out, err)
}

// ---------------------------------------------------------------------------
// fork helpers

/// Wait for `pid` at most `limit`: the exit status, or minus the signal.
/// Past the deadline the child is killed and reaped. `EINTR` is retried.
pub fn wait_bounded(pid: libc::pid_t, limit: Duration) -> i32 {
    assert!(pid > 0, "no child to wait for");
    let deadline = Instant::now() + limit;
    let mut killed = false;
    loop {
        let mut status = 0;
        // SAFETY: waiting for our own child.
        let r = unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) };
        if r == pid {
            if killed {
                return -libc::SIGKILL;
            }
            return if libc::WIFEXITED(status) {
                libc::WEXITSTATUS(status)
            } else {
                -libc::WTERMSIG(status)
            };
        }
        if r < 0 {
            let e = std::io::Error::last_os_error();
            if e.raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            panic!("waitpid: {e}");
        }
        if !killed && Instant::now() >= deadline {
            // SAFETY: our own child, not reaped yet.
            unsafe { libc::kill(pid, libc::SIGKILL) };
            killed = true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Fork; run `child` in the child and `_exit` with its return value. Returns
/// the child's exit status in the parent (or -signal), waiting at most 30 s.
pub fn fork_and_wait(child: impl FnOnce() -> i32) -> i32 {
    // SAFETY: test helper; the child only runs `child` and then _exit.
    let pid = unsafe { libc::fork() };
    assert!(pid >= 0, "fork failed");
    if pid == 0 {
        // A child that hangs (the failure the fork cases look for) would keep
        // the runner's output pipes open for ever; SIGALRM ends it instead.
        // SAFETY: alarm has no preconditions.
        unsafe { libc::alarm(20) };
        let code = std::panic::catch_unwind(std::panic::AssertUnwindSafe(child)).unwrap_or(99);
        // SAFETY: terminate the child without running atexit handlers or
        // destructors inherited from the parent.
        unsafe { libc::_exit(code) };
    }
    wait_bounded(pid, Duration::from_secs(30))
}

/// A child made with a raw `clone` system call (no atfork handlers run, and
/// on older C libraries `getpid()` would return the parent's id there). The
/// caller must have no other live thread: the child may allocate.
#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub fn raw_clone_and_wait(child: impl FnOnce() -> i32) -> i32 {
    // SAFETY: a clone with only SIGCHLD: a copy of the address space, like
    // fork without the C library's handlers.
    let r = unsafe {
        libc::syscall(
            libc::SYS_clone,
            libc::SIGCHLD as libc::c_long,
            0 as libc::c_long,
            0 as libc::c_long,
            0 as libc::c_long,
            0 as libc::c_long,
        )
    };
    assert!(r >= 0, "clone: {}", std::io::Error::last_os_error());
    if r == 0 {
        // SAFETY: alarm has no preconditions.
        unsafe { libc::alarm(20) };
        let code = std::panic::catch_unwind(std::panic::AssertUnwindSafe(child)).unwrap_or(99);
        // SAFETY: as in fork_and_wait.
        unsafe { libc::_exit(code) };
    }
    wait_bounded(r as libc::pid_t, Duration::from_secs(30))
}

/// True when the kernel clears a page marked `MADV_WIPEONFORK` in a child.
pub fn kernel_wipes_on_fork() -> bool {
    #[cfg(target_os = "linux")]
    {
        const MADV_WIPEONFORK: libc::c_int = 18;
        // SAFETY: sysconf has no preconditions.
        let len = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize;
        // SAFETY: a new private anonymous mapping.
        let p = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if p == libc::MAP_FAILED {
            return false;
        }
        // SAFETY: `p` and `len` are the mapping just made.
        let ok = unsafe {
            libc::madvise(p, len, -1) != 0 && libc::madvise(p, len, MADV_WIPEONFORK) == 0
        };
        let wiped = ok && {
            let cell = p as *mut u64;
            // SAFETY: the page is mapped and writable.
            unsafe { cell.write_volatile(1) };
            // SAFETY: the child only reads the page.
            let read = move || i32::from(unsafe { cell.read_volatile() } != 0);
            #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
            let code = raw_clone_and_wait(read);
            #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
            let code = fork_and_wait(read);
            code == 0
        };
        // SAFETY: the mapping made above, no longer used.
        unsafe { libc::munmap(p, len) };
        wiped
    }
    #[cfg(not(target_os = "linux"))]
    {
        false
    }
}

/// `kernel_wipes_on_fork()`, failing the case when it is false and
/// `RUST_DAOS_REQUIRE_WIPE=1`.
pub fn require_wipe() -> bool {
    let wipes = kernel_wipes_on_fork();
    if !wipes && std::env::var("RUST_DAOS_REQUIRE_WIPE").as_deref() == Ok("1") {
        panic!("RUST_DAOS_REQUIRE_WIPE=1 but the kernel does not clear the page in children");
    }
    wipes
}

/// Exit code of a process whose `unshare` failed (not `SKIP`: a case
/// process that skips for another reason must not be read as this one).
pub const NS_UNSHARE_FAILED: i32 = 76;
/// Exit code of a process whose clone into a new PID namespace failed.
pub const NS_CLONE_FAILED: i32 = 78;

/// Report a namespace setup failure from a child: write the errno to `fd`
/// and exit with `code`.
pub fn ns_fail(fd: libc::c_int, code: i32) -> ! {
    let errno = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
    let bytes = errno.to_ne_bytes();
    // SAFETY: writes four bytes from a local to our own pipe end.
    unsafe { libc::write(fd, bytes.as_ptr().cast(), bytes.len()) };
    // SAFETY: leave without running anything inherited.
    unsafe { libc::_exit(code) }
}

/// A pipe for `ns_fail`: (read end, write end).
pub fn ns_pipe() -> (libc::c_int, libc::c_int) {
    let mut fds = [0; 2];
    // SAFETY: an array of two descriptors as pipe expects.
    assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
    (fds[0], fds[1])
}

/// After the case's child exited with `code`: skip when it reported a
/// namespace setup failure (`NS_UNSHARE_FAILED` or `NS_CLONE_FAILED`) through the pipe.
pub fn ns_skip_on_failure(code: i32, read_fd: libc::c_int) {
    if code != NS_UNSHARE_FAILED && code != NS_CLONE_FAILED {
        return;
    }
    let mut bytes = [0u8; 4];
    // SAFETY: reads at most four bytes into a local.
    let n = unsafe { libc::read(read_fd, bytes.as_mut_ptr().cast(), bytes.len()) };
    let errno = if n == 4 {
        i32::from_ne_bytes(bytes)
    } else {
        -1
    };
    skip(&format!(
        "PID namespaces not available (exit {code}, errno {errno})"
    ));
}

// ---------------------------------------------------------------------------
// C mock library

/// Variants of the C mock pair.
#[derive(Clone, Copy, Debug)]
pub enum MockVariant {
    Full,
    NoReinit,
    NoDfsStat,
    /// Exports only the plain names (`daos_pool_connect`, `daos_cont_open`).
    PlainNames,
    /// Lacks the `daos_kv_*` group.
    NoKv,
    /// Lacks some of the libdfs functions that are resolved one by one
    /// (`dfs_query`, `dfs_readdirplus`, `dfs_move`).
    FewerOptional,
    /// Has `dfs_connect_snap`, by which the crate recognises DAOS 2.8 (the
    /// other variants look like DAOS 2.6.4, `NoReinit` like an older one).
    ConnectSnap,
    /// Lacks the seven event queue functions.
    NoEq,
}

impl MockVariant {
    fn dir_name(self) -> &'static str {
        match self {
            MockVariant::Full => "full",
            MockVariant::NoReinit => "noreinit",
            MockVariant::NoDfsStat => "nostat",
            MockVariant::PlainNames => "plain",
            MockVariant::NoKv => "nokv",
            MockVariant::FewerOptional => "feweropt",
            MockVariant::ConnectSnap => "snap",
            MockVariant::NoEq => "noeq",
        }
    }
}

/// Build the C mock pair (libdaos_mock.so.2 and libdfs_mock.so linked to it)
/// for every variant under `root`. Returns false when no C compiler works.
pub fn build_mocks(root: &Path) -> bool {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/mock");
    let cc = std::env::var("CC").unwrap_or_else(|_| "cc".to_string());
    for v in [
        MockVariant::Full,
        MockVariant::NoReinit,
        MockVariant::NoDfsStat,
        MockVariant::PlainNames,
        MockVariant::NoKv,
        MockVariant::FewerOptional,
        MockVariant::ConnectSnap,
        MockVariant::NoEq,
    ] {
        let dir = root.join(v.dir_name());
        std::fs::create_dir_all(&dir).unwrap();
        let mut daos = Command::new(&cc);
        daos.args([
            "-shared",
            "-fPIC",
            "-O1",
            "-Wall",
            "-Werror",
            "-pthread",
            "-Wl,-soname,libdaos_mock.so.2",
        ]);
        if matches!(v, MockVariant::NoReinit) {
            daos.arg("-DNO_REINIT");
        }
        if matches!(v, MockVariant::PlainNames) {
            daos.arg("-DNO_V2_NAMES");
        }
        if matches!(v, MockVariant::NoKv) {
            daos.arg("-DNO_KV");
        }
        if matches!(v, MockVariant::NoEq) {
            daos.arg("-DNO_EQ");
        }
        daos.arg("-o")
            .arg(dir.join("libdaos_mock.so.2"))
            .arg(src.join("libdaos_mock.c"));
        let mut dfs = Command::new(&cc);
        dfs.args(["-shared", "-fPIC", "-O1", "-Wall", "-Werror", "-pthread"]);
        if matches!(v, MockVariant::NoDfsStat) {
            dfs.arg("-DOMIT_DFS_STAT");
        }
        if matches!(v, MockVariant::ConnectSnap) {
            dfs.arg("-DWITH_CONNECT_SNAP");
        }
        if matches!(v, MockVariant::FewerOptional) {
            dfs.args([
                "-DOMIT_DFS_QUERY",
                "-DOMIT_DFS_READDIRPLUS",
                "-DOMIT_DFS_MOVE",
            ]);
        }
        dfs.arg("-o")
            .arg(dir.join("libdfs_mock.so"))
            .arg(src.join("libdfs_mock.c"))
            .arg("-L")
            .arg(&dir)
            .arg("-l:libdaos_mock.so.2")
            .arg("-Wl,-rpath,$ORIGIN");
        let plugin = |name: &str| {
            let mut c = Command::new(&cc);
            c.args(["-shared", "-fPIC", "-O1", "-Wall", "-Werror", "-o"])
                .arg(dir.join(name))
                .arg(src.join("plugin_mock.c"));
            c
        };
        let (na, other) = (plugin("libna_plugin_mock.so"), plugin("libother_mock.so"));
        for mut c in [daos, dfs, na, other] {
            match c.status() {
                Ok(s) if s.success() => {}
                Ok(s) => panic!("building the C mock failed ({s}): {c:?}"),
                Err(e) => {
                    eprintln!("no C compiler ({cc}): {e}");
                    return false;
                }
            }
        }
    }
    true
}

/// Prepare step for binaries that use the C mock: build it and pass its
/// directory to the children.
pub fn prepare_mocks() -> Vec<(String, String)> {
    let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("daos-c-mock");
    if build_mocks(&root) {
        vec![("RUST_DAOS_MOCK_DIR".to_string(), root.display().to_string())]
    } else if std::env::var("RUST_DAOS_REQUIRE_MOCK").as_deref() == Ok("1") {
        panic!("RUST_DAOS_REQUIRE_MOCK=1 but the C mock could not be built");
    } else {
        Vec::new()
    }
}

/// Build the probe library of `tests/mock/progress_probe.c` into the
/// directory of the mocks. `None`, with the reason printed, when no C
/// compiler works or the build fails.
pub fn build_probe() -> Option<PathBuf> {
    let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("daos-c-mock");
    std::fs::create_dir_all(&root).ok()?;
    let out = root.join("libprogress_probe.so");
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/mock/progress_probe.c");
    let cc = std::env::var("CC").unwrap_or_else(|_| "cc".to_string());
    let status = Command::new(&cc)
        .args([
            "-shared", "-fPIC", "-O1", "-Wall", "-Werror", "-pthread", "-o",
        ])
        .arg(&out)
        .arg(&src)
        .arg("-ldl")
        .status();
    match status {
        Ok(s) if s.success() => Some(out),
        Ok(s) => {
            eprintln!("building the probe library failed ({s})");
            None
        }
        Err(e) => {
            eprintln!("no C compiler ({cc}) for the probe library: {e}");
            None
        }
    }
}

/// Build the program of `tests/real/ec_dir.c` against the installed DAOS
/// client. `Err` is the reason when it cannot be built.
pub fn build_ec_dir() -> Result<PathBuf, String> {
    let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("daos-c-real");
    std::fs::create_dir_all(&root).map_err(|e| format!("{}: {e}", root.display()))?;
    let out = root.join("ec_dir");
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/real/ec_dir.c");
    let cc = std::env::var("CC").unwrap_or_else(|_| "cc".to_string());
    let built = Command::new(&cc)
        .args(["-O1", "-Wall", "-o"])
        .arg(&out)
        .arg(&src)
        .args(["-ldfs", "-ldaos"])
        .output()
        .map_err(|e| format!("no C compiler ({cc}): {e}"))?;
    if built.status.success() {
        return Ok(out);
    }
    let text = String::from_utf8_lossy(&built.stderr);
    let first = text.lines().find(|l| l.contains("error"));
    Err(format!(
        "tests/real/ec_dir.c cannot be built: {}",
        first.unwrap_or("no message").trim()
    ))
}

/// Path of `libdfs_mock.so` of a variant, or skip the case.
pub fn mock_lib(v: MockVariant) -> PathBuf {
    match std::env::var_os("RUST_DAOS_MOCK_DIR") {
        Some(d) => PathBuf::from(d).join(v.dir_name()).join("libdfs_mock.so"),
        None => skip("C mock not built (no C compiler)"),
    }
}

/// Handle on the mock's test controls (looked up through libdfs_mock.so,
/// which reaches libdaos_mock.so.2 as a dependency).
/// `daos_handle_t`.
#[repr(C)]
pub struct RawHandle {
    pub cookie: u64,
}

/// `d_iov_t`.
#[repr(C)]
pub struct RawIov {
    pub buf: *mut libc::c_void,
    pub buf_len: usize,
    pub len: usize,
}

/// `daos_anchor_t`.
#[repr(C)]
pub struct RawAnchor {
    pub kind: u16,
    pub shard: u16,
    pub flags: u32,
    pub sub_anchors: u64,
    pub buf: [u8; 104],
}

impl RawAnchor {
    /// The anchor of a listing that has not started.
    pub fn new() -> RawAnchor {
        RawAnchor {
            kind: 0,
            shard: 0,
            flags: 0,
            sub_anchors: 0,
            buf: [0; 104],
        }
    }

    /// The listing reached its end.
    pub fn at_end(&self) -> bool {
        self.kind == 3
    }
}

/// `daos_recx_t`.
#[repr(C)]
pub struct RawRecx {
    pub idx: u64,
    pub nr: u64,
}

/// `daos_obj_query_key` of a library.
pub type RawQueryFn = unsafe extern "C" fn(
    RawHandle,
    RawHandle,
    u64,
    *mut RawIov,
    *mut RawIov,
    *mut RawRecx,
    *mut libc::c_void,
) -> libc::c_int;

/// What integer key storage holds before a raw query.
pub const RAW_MARK: u64 = 0xA5A5_5A5A_A5A5_5A5A;
pub const RAW_GET_MAX: u64 = 1;
pub const RAW_GET_MIN: u64 = 2;
pub const RAW_GET_DKEY: u64 = 4;
pub const RAW_GET_AKEY: u64 = 8;
pub const RAW_GET_RECX: u64 = 16;

/// A key of a raw query.
pub enum RawKey<'a> {
    /// Looked for: storage for an integer key, preset to [`RAW_MARK`].
    Find,
    /// A given integer key.
    Int(u64),
    /// A given byte key.
    Bytes(&'a [u8]),
}

/// What a raw `daos_obj_query_key` left behind: the return value, the
/// length and the integer storage of the dkey, the integer storage of the
/// akey ([`RAW_MARK`] for a byte akey), and the extent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawQuery {
    pub rc: i32,
    pub dkey: (usize, u64),
    pub akey: u64,
    pub recx: (u64, u64),
}

/// Call `daos_obj_query_key` of a library directly on object handle `oh`
/// (`Object::as_raw`), without a transaction and with an extent pointer.
pub fn raw_query(
    f: RawQueryFn,
    oh: u64,
    flags: u64,
    dkey: RawKey<'_>,
    akey: RawKey<'_>,
) -> RawQuery {
    fn iov(key: &RawKey<'_>, storage: &mut u64) -> RawIov {
        let (buf, len) = match key {
            RawKey::Find => ((storage as *mut u64).cast(), 8),
            RawKey::Int(v) => {
                *storage = *v;
                ((storage as *mut u64).cast(), 8)
            }
            RawKey::Bytes(b) => (b.as_ptr() as *mut libc::c_void, b.len()),
        };
        RawIov {
            buf,
            buf_len: len,
            len,
        }
    }
    let (mut d, mut a) = (RAW_MARK, RAW_MARK);
    let mut dkey = iov(&dkey, &mut d);
    let mut akey = iov(&akey, &mut a);
    let mut recx = RawRecx {
        idx: RAW_MARK,
        nr: RAW_MARK,
    };
    // SAFETY: the prototype of daos_obj_query_key; a live object handle;
    // iovs to locals that outlive the call (byte keys are only read); ev
    // NULL.
    let rc = unsafe {
        f(
            RawHandle { cookie: oh },
            RawHandle { cookie: 0 },
            flags,
            &mut dkey,
            &mut akey,
            &mut recx,
            std::ptr::null_mut(),
        )
    };
    RawQuery {
        rc,
        dkey: (dkey.len, d),
        akey: a,
        recx: (recx.idx, recx.nr),
    }
}

/// `daos_iod_t`.
#[repr(C)]
pub struct RawIod {
    pub name: RawIov,
    pub ty: u32,
    pub size: u64,
    pub flags: u64,
    pub nr: u32,
    pub recxs: *mut RawRecx,
}

/// `daos_obj_update` of a library.
pub type RawUpdateFn = unsafe extern "C" fn(
    RawHandle,
    RawHandle,
    u64,
    *mut RawIov,
    libc::c_uint,
    *mut RawIod,
    *mut libc::c_void,
    *mut libc::c_void,
) -> libc::c_int;

/// Punch `count` records from `index` on under integer dkey `dkey` and
/// `akey`, directly in a library: an update of that extent with record
/// size 0 and no buffer. Returns what the library returned.
pub fn raw_punch_records(
    f: RawUpdateFn,
    oh: u64,
    dkey: u64,
    akey: &[u8],
    index: u64,
    count: u64,
) -> i32 {
    let mut d = dkey;
    let mut dkey = RawIov {
        buf: (&mut d as *mut u64).cast(),
        buf_len: 8,
        len: 8,
    };
    let mut recx = RawRecx {
        idx: index,
        nr: count,
    };
    let mut iod = RawIod {
        name: RawIov {
            buf: akey.as_ptr() as *mut libc::c_void,
            buf_len: akey.len(),
            len: akey.len(),
        },
        // DAOS_IOD_ARRAY
        ty: 2,
        size: 0,
        flags: 0,
        nr: 1,
        recxs: &mut recx,
    };
    // SAFETY: the prototype of daos_obj_update; a live object handle; one
    // iod with one extent, all locals that outlive the call; no buffers
    // (record size 0); ev NULL.
    unsafe {
        f(
            RawHandle { cookie: oh },
            RawHandle { cookie: 0 },
            0,
            &mut dkey,
            1,
            &mut iod,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    }
}

/// See [`MockCtl::park_polls`].
pub struct PollPark<'a>(&'a MockCtl);

impl Drop for PollPark<'_> {
    fn drop(&mut self) {
        self.0.eq_poll_park(false);
        self.0.eq_hold(false);
        self.0.eq_release(0);
    }
}

pub struct MockCtl {
    lib: libloading::Library,
}

impl MockCtl {
    pub fn open(v: MockVariant) -> MockCtl {
        // SAFETY: the mock's only constructor is the load pause, which does
        // nothing unless RUST_DAOS_MOCK_LOAD_PAUSE is set.
        let lib = unsafe { libloading::Library::new(mock_lib(v)) }.expect("open mock");
        MockCtl { lib }
    }

    fn sym<T: Copy>(&self, name: &str) -> T {
        // SAFETY: callers use the prototypes of libdaos_mock.c.
        unsafe { *self.lib.get::<T>(name.as_bytes()).expect("mock symbol") }
    }

    pub fn calls(&self, op: &str) -> u64 {
        let f: unsafe extern "C" fn(*const libc::c_char) -> u64 = self.sym("mock_calls");
        let c = std::ffi::CString::new(op).unwrap();
        // SAFETY: NUL-terminated name.
        unsafe { f(c.as_ptr()) }
    }

    pub fn set_fail(&self, op: &str, rc: i32, skip: u32, times: u32) {
        let f: unsafe extern "C" fn(*const libc::c_char, libc::c_int, libc::c_uint, libc::c_uint) =
            self.sym("mock_set_fail");
        let c = std::ffi::CString::new(op).unwrap();
        // SAFETY: NUL-terminated name.
        unsafe { f(c.as_ptr(), rc, skip, times) }
    }

    pub fn set_delay(&self, op: &str, ms: u32) {
        let f: unsafe extern "C" fn(*const libc::c_char, libc::c_uint) = self.sym("mock_set_delay");
        let c = std::ffi::CString::new(op).unwrap();
        // SAFETY: NUL-terminated name.
        unsafe { f(c.as_ptr(), ms) }
    }

    /// Hold the next calls of `op` inside the mock until `set_hold(op, false)`.
    pub fn set_hold(&self, op: &str, on: bool) {
        let f: unsafe extern "C" fn(*const libc::c_char, libc::c_int) = self.sym("mock_set_hold");
        let c = std::ffi::CString::new(op).unwrap();
        // SAFETY: NUL-terminated name.
        unsafe { f(c.as_ptr(), libc::c_int::from(on)) }
    }

    /// True while a call of `op` waits in a hold.
    pub fn held(&self, op: &str) -> bool {
        let f: unsafe extern "C" fn(*const libc::c_char) -> libc::c_int = self.sym("mock_held");
        let c = std::ffi::CString::new(op).unwrap();
        // SAFETY: NUL-terminated name.
        unsafe { f(c.as_ptr()) != 0 }
    }

    /// A client variable the mock's first `daos_init` applies without
    /// overwriting, like one supplied by the servers.
    pub fn set_client_env(&self, name: &str, value: &str) {
        let f: unsafe extern "C" fn(*const libc::c_char, *const libc::c_char) =
            self.sym("mock_set_client_env");
        let n = std::ffi::CString::new(name).unwrap();
        let v = std::ffi::CString::new(value).unwrap();
        // SAFETY: NUL-terminated strings; the mock copies them.
        unsafe { f(n.as_ptr(), v.as_ptr()) }
    }

    pub fn live_objects(&self) -> i64 {
        let f: unsafe extern "C" fn() -> i64 = self.sym("mock_live_objects");
        // SAFETY: no arguments.
        unsafe { f() }
    }

    /// Live pool handles in libdaos_mock.
    pub fn live_pools(&self) -> i64 {
        self.live_handles(1)
    }

    /// Live container handles in libdaos_mock.
    pub fn live_conts(&self) -> i64 {
        self.live_handles(2)
    }

    /// Property lists from daos_prop_alloc not yet freed.
    pub fn live_props(&self) -> i64 {
        let f: unsafe extern "C" fn() -> libc::c_long = self.sym("mock_live_props");
        // SAFETY: no arguments.
        unsafe { f() as i64 }
    }

    /// Open object, KV and array handles.
    pub fn live_objs(&self) -> i64 {
        let f: unsafe extern "C" fn() -> libc::c_long = self.sym("mock_live_objs");
        // SAFETY: no arguments.
        unsafe { f() as i64 }
    }

    /// Open transactions.
    pub fn live_txs(&self) -> i64 {
        let f: unsafe extern "C" fn() -> libc::c_long = self.sym("mock_live_txs");
        // SAFETY: no arguments.
        unsafe { f() as i64 }
    }

    /// Commits refused because they came from another thread.
    pub fn tx_cross_thread(&self) -> i64 {
        let f: unsafe extern "C" fn() -> libc::c_long = self.sym("mock_tx_cross_thread");
        // SAFETY: no arguments.
        unsafe { f() as i64 }
    }

    /// Existing containers.
    pub fn containers(&self) -> i64 {
        let f: unsafe extern "C" fn() -> libc::c_long = self.sym("mock_containers");
        // SAFETY: no arguments.
        unsafe { f() as i64 }
    }

    /// Force `times` KEY2BIG results reporting `report` (negative: exact fit).
    pub fn set_key2big(&self, times: i32, report: i64) {
        let f: unsafe extern "C" fn(libc::c_int, libc::c_long) = self.sym("mock_set_key2big");
        // SAFETY: plain integer arguments.
        unsafe { f(times, report as libc::c_long) }
    }

    /// Unfinished listings of objects with memory attached to their anchor.
    pub fn attached_listings(&self) -> i64 {
        let f: unsafe extern "C" fn() -> libc::c_long = self.sym("mock_attached_listings");
        // SAFETY: no arguments.
        unsafe { f() as i64 }
    }

    /// Give the directory `path` the object class `class`, as if it had been
    /// made with it.
    pub fn set_dir_class(&self, path: &str, class: u32) {
        let f: unsafe extern "C" fn(*const libc::c_char, u32) = self.sym("mock_set_dir_class");
        let p = std::ffi::CString::new(path).unwrap();
        // SAFETY: NUL-terminated path of a directory of the mock.
        unsafe { f(p.as_ptr(), class) }
    }

    /// Unfinished listings of directories with memory attached to their
    /// anchor.
    pub fn attached_dir_listings(&self) -> i64 {
        let f: unsafe extern "C" fn() -> libc::c_long = self.sym("mock_dfs_attached_listings");
        // SAFETY: no arguments.
        unsafe { f() as i64 }
    }

    /// Whether akey listings of erasure-code objects attach memory too.
    pub fn set_ec_akeys(&self, on: bool) {
        let f: unsafe extern "C" fn(libc::c_int) = self.sym("mock_set_ec_akeys");
        // SAFETY: plain integer argument.
        unsafe { f(libc::c_int::from(on)) }
    }

    /// Keys of one group of an erasure-code object (0: one group). The
    /// memory is freed at the end of each group.
    pub fn set_ec_group_keys(&self, keys: i64) {
        let f: unsafe extern "C" fn(libc::c_long) = self.sym("mock_set_ec_group_keys");
        // SAFETY: plain integer argument.
        unsafe { f(keys as libc::c_long) }
    }

    /// List calls of objects made with a transaction handle.
    pub fn list_calls_in_tx(&self) -> i64 {
        let f: unsafe extern "C" fn() -> libc::c_long = self.sym("mock_list_calls_in_tx");
        // SAFETY: no arguments.
        unsafe { f() as i64 }
    }

    /// Make the next call that starts a listing with attached memory return
    /// `rc` with that memory attached.
    pub fn fail_first_list_attached(&self, rc: i32) {
        let f: unsafe extern "C" fn(libc::c_int) = self.sym("mock_fail_first_list_attached");
        // SAFETY: plain integer argument.
        unsafe { f(rc) }
    }

    /// The client gets a newer pool map, as after the loss of a target.
    pub fn change_pool_map(&self) {
        let f: unsafe extern "C" fn() = self.sym("mock_change_pool_map");
        // SAFETY: no arguments.
        unsafe { f() }
    }

    /// Call `daos_obj_list_dkey` (or, with `dkey`, `daos_obj_list_akey`) of
    /// the mock directly on object handle `oh` with transaction `th` (0:
    /// none), for up to `nr` keys in `bytes` bytes. Returns the result and
    /// the number of keys; after a key that does not fit, its length.
    pub fn raw_list(
        &self,
        oh: u64,
        th: u64,
        dkey: Option<&mut [u8]>,
        anchor: &mut RawAnchor,
        nr: u32,
        bytes: usize,
    ) -> (i32, u64) {
        #[repr(C)]
        #[derive(Clone, Copy)]
        struct Desc {
            len: u64,
            kind: u32,
        }
        #[repr(C)]
        struct Sgl {
            nr: u32,
            nr_out: u32,
            iovs: *mut RawIov,
        }
        let mut got = nr;
        let mut kds = vec![Desc { len: 0, kind: 0 }; nr as usize];
        let mut buf = vec![0u8; bytes];
        let mut iov = RawIov {
            buf: buf.as_mut_ptr().cast(),
            buf_len: bytes,
            len: bytes,
        };
        let mut sgl = Sgl {
            nr: 1,
            nr_out: 0,
            iovs: &mut iov,
        };
        let (oh, th) = (RawHandle { cookie: oh }, RawHandle { cookie: th });
        let rc = match dkey {
            None => {
                let f: unsafe extern "C" fn(
                    RawHandle,
                    RawHandle,
                    *mut u32,
                    *mut Desc,
                    *mut Sgl,
                    *mut RawAnchor,
                    *mut libc::c_void,
                ) -> libc::c_int = self.sym("daos_obj_list_dkey");
                // SAFETY: the prototype of the call; every pointer is to a
                // local that outlives it; ev NULL.
                unsafe {
                    f(
                        oh,
                        th,
                        &mut got,
                        kds.as_mut_ptr(),
                        &mut sgl,
                        anchor,
                        std::ptr::null_mut(),
                    )
                }
            }
            Some(k) => {
                let mut d = RawIov {
                    buf: k.as_mut_ptr().cast(),
                    buf_len: k.len(),
                    len: k.len(),
                };
                let f: unsafe extern "C" fn(
                    RawHandle,
                    RawHandle,
                    *mut RawIov,
                    *mut u32,
                    *mut Desc,
                    *mut Sgl,
                    *mut RawAnchor,
                    *mut libc::c_void,
                ) -> libc::c_int = self.sym("daos_obj_list_akey");
                // SAFETY: as above.
                unsafe {
                    f(
                        oh,
                        th,
                        &mut d,
                        &mut got,
                        kds.as_mut_ptr(),
                        &mut sgl,
                        anchor,
                        std::ptr::null_mut(),
                    )
                }
            }
        };
        (rc, if rc == 0 { u64::from(got) } else { kds[0].len })
    }

    fn live_handles(&self, kind: i32) -> i64 {
        let f: unsafe extern "C" fn(libc::c_int) -> libc::c_long = self.sym("mock_live_handles");
        // SAFETY: plain integer argument.
        unsafe { f(kind) as i64 }
    }

    /// Make the next `dfs_readdirplus` fail in the middle of its batch: the
    /// anchor is past the batch, one entry is filled, the count is not
    /// written.
    pub fn readdirplus_fail_in_batch(&self) {
        let f: unsafe extern "C" fn(libc::c_int) = self.sym("mock_readdirplus_fail_in_batch");
        // SAFETY: plain integer argument.
        unsafe { f(1) }
    }

    /// Make `dfs_obj_get_info` leave the object id of its structure
    /// unwritten, as a library older than DAOS 2.6.4 does.
    pub fn obj_info_without_id(&self, on: bool) {
        let f: unsafe extern "C" fn(libc::c_int) = self.sym("mock_obj_info_without_id");
        // SAFETY: plain integer argument.
        unsafe { f(libc::c_int::from(on)) }
    }

    /// The arguments of the last `dfs_punch` the mock saw:
    /// `<path>|<offset>|<len>`.
    pub fn last_punch(&self) -> String {
        let f: unsafe extern "C" fn(*mut libc::c_char, libc::size_t) -> libc::size_t =
            self.sym("mock_last_punch");
        let mut buf = vec![0u8; 1 << 13];
        // SAFETY: buffer of the given length.
        let n = unsafe { f(buf.as_mut_ptr().cast(), buf.len()) };
        buf.truncate(n);
        String::from_utf8(buf).unwrap()
    }

    /// The arguments of the last `dfs_move` the mock saw:
    /// `<parent path>|<name>|<new parent path>|<new name>|<oid is NULL>`.
    pub fn last_move(&self) -> String {
        let f: unsafe extern "C" fn(*mut libc::c_char, libc::size_t) -> libc::size_t =
            self.sym("mock_last_move");
        let mut buf = vec![0u8; 1 << 14];
        // SAFETY: buffer of the given length.
        let n = unsafe { f(buf.as_mut_ptr().cast(), buf.len()) };
        buf.truncate(n);
        String::from_utf8(buf).unwrap()
    }

    /// The arguments of the last `dfs_osetattr` the mock saw:
    /// `<path of the handle>|<flags>|<st_gid>`.
    pub fn last_setattr(&self) -> String {
        let f: unsafe extern "C" fn(*mut libc::c_char, libc::size_t) -> libc::size_t =
            self.sym("mock_last_setattr");
        let mut buf = vec![0u8; 1 << 13];
        // SAFETY: buffer of the given length.
        let n = unsafe { f(buf.as_mut_ptr().cast(), buf.len()) };
        buf.truncate(n);
        String::from_utf8(buf).unwrap()
    }

    /// Every entry of the mock belongs to the group `gid` from now on.
    pub fn set_group(&self, gid: u32) {
        let f: unsafe extern "C" fn(libc::c_uint) = self.sym("mock_set_group");
        // SAFETY: a plain value; stored under the lock of the mock.
        unsafe { f(gid) }
    }

    /// The flags of the last `dfs_mount` that succeeded.
    pub fn last_mount_flags(&self) -> libc::c_int {
        let f: unsafe extern "C" fn() -> libc::c_int = self.sym("mock_last_mount_flags");
        // SAFETY: no arguments; reads a value under the lock of the mock.
        unsafe { f() }
    }

    /// Make the next POSIX container creation keep `mode` as its `da_mode`
    /// (`DFS_BALANCED` for a container created balanced).
    pub fn set_next_create_mode(&self, mode: u32) {
        let f: unsafe extern "C" fn(u32) = self.sym("mock_set_next_create_mode");
        // SAFETY: a plain value; stored under the lock of the mock.
        unsafe { f(mode) }
    }

    pub fn trace(&self) -> String {
        let f: unsafe extern "C" fn(*mut libc::c_char, libc::size_t) -> libc::size_t =
            self.sym("mock_trace");
        let mut buf = vec![0u8; 1 << 20];
        // SAFETY: buffer of the given length.
        let n = unsafe { f(buf.as_mut_ptr().cast(), buf.len()) };
        buf.truncate(n);
        String::from_utf8(buf).unwrap()
    }

    /// Open a transaction on container handle `coh` directly in the mock
    /// (not through the crate); returns its cookie.
    pub fn raw_tx_open(&self, coh: u64) -> u64 {
        let f: unsafe extern "C" fn(
            RawHandle,
            *mut RawHandle,
            u64,
            *mut libc::c_void,
        ) -> libc::c_int = self.sym("daos_tx_open");
        let mut th = RawHandle { cookie: 0 };
        // SAFETY: the daos_tx_open prototype; out-pointer to a local; ev NULL.
        let rc = unsafe { f(RawHandle { cookie: coh }, &mut th, 0, std::ptr::null_mut()) };
        assert_eq!(rc, 0);
        th.cookie
    }

    /// As [`MockCtl::raw_tx_open`], with `daos_tx_open_snap` for the snapshot `epoch`.
    pub fn raw_tx_open_snap(&self, coh: u64, epoch: u64) -> u64 {
        let f: unsafe extern "C" fn(
            RawHandle,
            u64,
            *mut RawHandle,
            *mut libc::c_void,
        ) -> libc::c_int = self.sym("daos_tx_open_snap");
        let mut th = RawHandle { cookie: 0 };
        // SAFETY: the daos_tx_open_snap prototype; out-pointer to a local; ev NULL.
        let rc = unsafe {
            f(
                RawHandle { cookie: coh },
                epoch,
                &mut th,
                std::ptr::null_mut(),
            )
        };
        assert_eq!(rc, 0);
        th.cookie
    }

    /// Ask for the size of the value of `key` with `daos_kv_get` of the mock directly, on
    /// KV handle `oh` in transaction `th`.
    pub fn raw_kv_size(&self, oh: u64, th: u64, key: &std::ffi::CStr) -> i32 {
        let f: unsafe extern "C" fn(
            RawHandle,
            RawHandle,
            u64,
            *const libc::c_char,
            *mut u64,
            *mut libc::c_void,
            *mut libc::c_void,
        ) -> libc::c_int = self.sym("daos_kv_get");
        let (oh, th) = (RawHandle { cookie: oh }, RawHandle { cookie: th });
        let (mut size, null) = (0, std::ptr::null_mut());
        // SAFETY: the daos_kv_get prototype; the key and the size live through the call;
        // no buffer and no event.
        unsafe { f(oh, th, 0, key.as_ptr(), &mut size, null, null) }
    }

    /// Mount a container with `dfs_mount` of the mock directly and unmount it again.
    /// Returns the errno of the mount.
    pub fn raw_mount(&self, poh: u64, coh: u64) -> i32 {
        type Dfs = *mut libc::c_void;
        let mount: unsafe extern "C" fn(
            RawHandle,
            RawHandle,
            libc::c_int,
            *mut Dfs,
        ) -> libc::c_int = self.sym("dfs_mount");
        let umount: unsafe extern "C" fn(Dfs) -> libc::c_int = self.sym("dfs_umount");
        let (poh, coh) = (RawHandle { cookie: poh }, RawHandle { cookie: coh });
        let mut dfs = std::ptr::null_mut();
        // SAFETY: the prototypes of these calls; an out-pointer to a local, and the mount
        // that it gives is unmounted once.
        unsafe {
            let rc = mount(poh, coh, libc::O_RDWR, &mut dfs);
            if rc == 0 {
                assert_eq!(umount(dfs), 0);
            }
            rc
        }
    }

    /// Call `daos_array_create` of the mock directly, for cells of one byte.
    pub fn raw_array_create(&self, coh: u64, id: ObjectId) -> i32 {
        #[repr(C)]
        struct RawOid {
            lo: u64,
            hi: u64,
        }
        let f: unsafe extern "C" fn(
            RawHandle,
            RawOid,
            RawHandle,
            u64,
            u64,
            *mut RawHandle,
            *mut libc::c_void,
        ) -> libc::c_int = self.sym("daos_array_create");
        let (coh, none) = (RawHandle { cookie: coh }, RawHandle { cookie: 0 });
        let id = RawOid {
            lo: id.lo,
            hi: id.hi,
        };
        let mut oh = RawHandle { cookie: 0 };
        // SAFETY: the daos_array_create prototype; out-pointer to a local; ev NULL.
        unsafe { f(coh, id, none, 1, 64, &mut oh, std::ptr::null_mut()) }
    }

    /// Call `daos_tx_commit`, `_abort`, `_restart` or `_close` of the mock
    /// directly on transaction `th`.
    pub fn raw_tx(&self, op: &str, th: u64) -> i32 {
        let f: unsafe extern "C" fn(RawHandle, *mut libc::c_void) -> libc::c_int = self.sym(op);
        // SAFETY: the prototype of these four calls; ev NULL.
        unsafe { f(RawHandle { cookie: th }, std::ptr::null_mut()) }
    }

    /// What the last `daos_obj_query_key` was called with: the flags and,
    /// for the dkey and then the akey, the buffer address, `iov_len` and
    /// `iov_buf_len`.
    pub fn last_query(&self) -> [u64; 7] {
        let f: unsafe extern "C" fn(*mut u64) = self.sym("mock_last_query");
        let mut out = [0u64; 7];
        // SAFETY: room for the seven values the mock writes.
        unsafe { f(out.as_mut_ptr()) };
        out
    }

    /// The flags of the last `daos_kv_put`.
    pub fn last_put_flags(&self) -> u64 {
        let f: unsafe extern "C" fn() -> u64 = self.sym("mock_last_put_flags");
        // SAFETY: takes nothing and returns a number.
        unsafe { f() }
    }

    /// Make the next call of `op` (`dfs_read`, `dfs_write`,
    /// `daos_array_read` or `daos_array_write`) handle only the leading
    /// `bytes` of its request and return `rc`.
    pub fn partial_next(&self, op: &str, bytes: u64, rc: i32) {
        let f: unsafe extern "C" fn(*const libc::c_char, u64, libc::c_int) =
            self.sym("mock_partial_next");
        let c = std::ffi::CString::new(op).unwrap();
        // SAFETY: NUL-terminated name.
        unsafe { f(c.as_ptr(), bytes, rc) }
    }

    /// Call `daos_array_read` of the mock directly for cells `index` on of
    /// array handle `oh`, into `dst`, with both counters of the request
    /// preset to [`RAW_MARK`]. Returns the result and the two counters
    /// (cells read, cells read short).
    pub fn raw_array_read(
        &self,
        oh: u64,
        index: u64,
        cells: u64,
        dst: &mut [u8],
    ) -> (i32, u64, u64) {
        #[repr(C)]
        struct Range {
            idx: u64,
            len: u64,
        }
        #[repr(C)]
        struct Iod {
            nr: u64,
            rgs: *mut Range,
            nr_short_read: u64,
            nr_read: u64,
        }
        #[repr(C)]
        struct Sgl {
            nr: u32,
            nr_out: u32,
            iovs: *mut RawIov,
        }
        let f: unsafe extern "C" fn(
            RawHandle,
            RawHandle,
            *mut Iod,
            *mut Sgl,
            *mut libc::c_void,
        ) -> libc::c_int = self.sym("daos_array_read");
        let mut range = Range {
            idx: index,
            len: cells,
        };
        let mut iod = Iod {
            nr: 1,
            rgs: &mut range,
            nr_short_read: RAW_MARK,
            nr_read: RAW_MARK,
        };
        let mut iov = RawIov {
            buf: dst.as_mut_ptr().cast(),
            buf_len: dst.len(),
            len: dst.len(),
        };
        let mut sgl = Sgl {
            nr: 1,
            nr_out: 0,
            iovs: &mut iov,
        };
        // SAFETY: the prototype of daos_array_read; a live array handle;
        // descriptors over locals and `dst`; ev NULL.
        let rc = unsafe {
            f(
                RawHandle { cookie: oh },
                RawHandle { cookie: 0 },
                &mut iod,
                &mut sgl,
                std::ptr::null_mut(),
            )
        };
        (rc, iod.nr_read, iod.nr_short_read)
    }

    /// `daos_obj_query_key` of the mock, for [`raw_query`].
    pub fn query_fn(&self) -> RawQueryFn {
        self.sym("daos_obj_query_key")
    }

    /// How running events complete: 0 when a thread makes progress for
    /// the queue, 1 inside the submitting call, 2 on a thread of the mock
    /// after [`MockCtl::eq_delay`].
    pub fn eq_mode(&self, mode: i32) {
        let f: unsafe extern "C" fn(libc::c_int) = self.sym("mock_eq_mode");
        // SAFETY: plain value.
        unsafe { f(mode) }
    }

    /// The delay of a completion in thread mode.
    pub fn eq_delay(&self, ms: u32) {
        let f: unsafe extern "C" fn(libc::c_uint) = self.sym("mock_eq_delay");
        // SAFETY: plain value.
        unsafe { f(ms) }
    }

    /// Keep every later submit running until it is released.
    pub fn eq_hold(&self, on: bool) {
        let f: unsafe extern "C" fn(libc::c_int) = self.sym("mock_eq_hold");
        // SAFETY: plain value.
        unsafe { f(on as libc::c_int) }
    }

    /// Let `n` held operations go, oldest first (0: all); how many.
    pub fn eq_release(&self, n: u32) -> u32 {
        let f: unsafe extern "C" fn(libc::c_uint) -> libc::c_uint = self.sym("mock_eq_release");
        // SAFETY: plain value.
        unsafe { f(n) }
    }

    /// The order of what is let go: 0 as submitted, 1 newest first, 2
    /// shuffled from `seed`.
    pub fn eq_order(&self, order: i32, seed: u64) {
        let f: unsafe extern "C" fn(libc::c_int, u64) = self.sym("mock_eq_order");
        // SAFETY: plain values.
        unsafe { f(order, seed) }
    }

    /// The next call of `op` with an event returns 0 and leaves `rc` on the
    /// event, which stays ready.
    pub fn eq_unlaunched(&self, op: &str, rc: i32) {
        let f: unsafe extern "C" fn(*const libc::c_char, libc::c_int) =
            self.sym("mock_eq_unlaunched");
        let c = std::ffi::CString::new(op).unwrap();
        // SAFETY: NUL-terminated name.
        unsafe { f(c.as_ptr(), rc) }
    }

    /// The next call of `op` with an event completes with `rc` without
    /// running.
    pub fn eq_fail_completion(&self, op: &str, rc: i32) {
        let f: unsafe extern "C" fn(*const libc::c_char, libc::c_int) =
            self.sym("mock_eq_fail_completion");
        let c = std::ffi::CString::new(op).unwrap();
        // SAFETY: NUL-terminated name.
        unsafe { f(c.as_ptr(), rc) }
    }

    /// Queues that exist.
    pub fn eq_open(&self) -> i64 {
        let f: unsafe extern "C" fn() -> libc::c_long = self.sym("mock_eq_open");
        // SAFETY: no arguments.
        unsafe { f() as i64 }
    }

    /// Running and completed events of the `i`-th queue that exists, read
    /// with two calls of `daos_eq_query` of the mock.
    pub fn eq_query(&self, i: i32) -> (i32, i32) {
        let h: unsafe extern "C" fn(libc::c_int) -> u64 = self.sym("mock_eq_handle");
        let q: unsafe extern "C" fn(
            RawHandle,
            libc::c_uint,
            libc::c_uint,
            *mut *mut libc::c_void,
        ) -> libc::c_int = self.sym("daos_eq_query");
        // SAFETY: plain value.
        let cookie = unsafe { h(i) };
        assert_ne!(cookie, 0, "no queue {i}");
        // SAFETY: no array; the mock only counts.
        let running = unsafe { q(RawHandle { cookie }, 2, 0, std::ptr::null_mut()) };
        // SAFETY: as above.
        let completed = unsafe { q(RawHandle { cookie }, 1, 0, std::ptr::null_mut()) };
        (running, completed)
    }

    /// Events initialised and not finalised.
    pub fn live_events(&self) -> i64 {
        let f: unsafe extern "C" fn() -> libc::c_long = self.sym("mock_live_events");
        // SAFETY: no arguments.
        unsafe { f() as i64 }
    }

    /// Tests of an event that began while another thread was inside a poll
    /// of the same queue with a timeout above zero.
    pub fn eq_overlaps(&self) -> u64 {
        let f: unsafe extern "C" fn() -> libc::c_ulong = self.sym("mock_eq_overlaps");
        // SAFETY: no arguments.
        unsafe { f() as u64 }
    }

    /// Hold every poll with a timeout above zero inside the mock, as a
    /// waiting poll, until it is called with `false`.
    pub fn eq_poll_park(&self, on: bool) {
        let f: unsafe extern "C" fn(libc::c_int) = self.sym("mock_eq_poll_park");
        // SAFETY: a plain integer argument.
        unsafe { f(on as libc::c_int) }
    }

    /// Whether a poll is held inside the mock by `eq_poll_park`.
    pub fn eq_poll_parked(&self) -> bool {
        let f: unsafe extern "C" fn() -> libc::c_int = self.sym("mock_eq_poll_parked");
        // SAFETY: no arguments.
        unsafe { f() != 0 }
    }

    /// Hold the completions and park the polls until the returned guard is
    /// dropped, also by a failed assertion or a panic; then both are lifted
    /// and every held operation is let go, so no thread stays parked.
    pub fn park_polls(&self) -> PollPark<'_> {
        self.eq_hold(true);
        self.eq_poll_park(true);
        PollPark(self)
    }

    /// Tests of an event by a thread other than the one that made the last
    /// poll of its queue, apart from the one test by the thread that
    /// launched it; failed tests count too.
    pub fn eq_foreign_tests(&self) -> u64 {
        let f: unsafe extern "C" fn() -> libc::c_ulong = self.sym("mock_eq_foreign_tests");
        // SAFETY: no arguments.
        unsafe { f() as u64 }
    }

    /// `daos_event_fini` calls on an event that was completed and not reaped.
    pub fn eq_fini_unreaped(&self) -> u64 {
        let f: unsafe extern "C" fn() -> libc::c_ulong = self.sym("mock_eq_fini_unreaped");
        // SAFETY: no arguments.
        unsafe { f() as u64 }
    }

    /// `daos_eq_destroy` calls with flags other than 0.
    pub fn eq_forced_destroys(&self) -> u64 {
        let f: unsafe extern "C" fn() -> libc::c_ulong = self.sym("mock_eq_forced_destroys");
        // SAFETY: no arguments.
        unsafe { f() as u64 }
    }

    /// The byte sum of the last buffer a completion read.
    pub fn eq_last_sum(&self) -> u64 {
        let f: unsafe extern "C" fn() -> u64 = self.sym("mock_eq_last_sum");
        // SAFETY: no arguments.
        unsafe { f() }
    }

    /// Completions made for calls of `op`.
    pub fn eq_completions(&self, op: &str) -> u64 {
        let f: unsafe extern "C" fn(*const libc::c_char) -> libc::c_ulong =
            self.sym("mock_eq_completions");
        let c = std::ffi::CString::new(op).unwrap();
        // SAFETY: NUL-terminated name.
        unsafe { f(c.as_ptr()) as u64 }
    }

    /// Read one byte of memory that was freed: what a memory checker must
    /// report.
    pub fn read_after_free(&self) -> u8 {
        let f: unsafe extern "C" fn() -> libc::c_uchar = self.sym("mock_read_after_free");
        // SAFETY: no arguments; the read happens inside the mock.
        unsafe { f() }
    }

    /// Call the mock's daos_fini / daos_init directly (not through the crate).
    pub fn raw_daos(&self, name: &str) -> i32 {
        let f: unsafe extern "C" fn() -> libc::c_int = self.sym(name);
        // SAFETY: no arguments.
        unsafe { f() }
    }
}

/// Initialise the crate against a mock variant.
pub fn init_mock(v: MockVariant) -> &'static daos::InitReport {
    let opts = daos::InitOptions::new().library_path(mock_lib(v));
    // SAFETY: test subprocess, called before any thread is started.
    unsafe { daos::init(&opts) }.expect("init against the C mock")
}

/// `prefix` followed by components of at most 200 bytes, `n` bytes long
/// in total (`n` at least `prefix.len() + 2`).
pub fn path_of_len(prefix: &str, n: usize) -> String {
    let mut p = prefix.to_string();
    while p.len() < n {
        let room = n - p.len();
        let take = if room <= 201 {
            room - 1
        } else {
            200.min(room - 3)
        };
        p.push('/');
        p.push_str(&"x".repeat(take));
    }
    p
}

/// Updates of `o` with every combination of conditions, for keys that are there
/// and keys that are not: refused or stored as a whole. Without `akeys` the
/// dkeys get one akey only.
pub fn check_conditions(c: &Container, o: &Object, in_tx: bool, akeys: bool) {
    let int = o.id().object_type() == Some(ObjectType::ArrayByte);
    let key = |i: u64| {
        if int {
            u64_key(i).to_vec()
        } else {
            vec![b'k', i as u8]
        }
    };
    let (d, none) = (key(1), key(2));
    let one = [Recx::new(7, 3)];
    let update = |dkey: &[u8], names: &[&[u8]], cond: Cond| {
        let tx = in_tx.then(|| c.tx(TxMode::ReadWrite).unwrap());
        let mut u = o.update(dkey).cond(cond);
        for a in names {
            u = match int {
                true => u.records(a, 1, &one, b"new"),
                false => u.single(a, b"new"),
            };
        }
        if let Some(tx) = &tx {
            u = u.tx(tx);
        }
        let r = u.execute();
        if let Some(mut tx) = tx {
            // A condition that does not hold leaves the transaction open.
            tx.commit().unwrap();
            tx.close().unwrap();
        }
        r
    };
    let get = |dkey: &[u8], akey: &[u8]| {
        let mut b = *b"---";
        match int {
            true => o.read_records(None, dkey, akey, 1, 7, &mut b).map(drop),
            false => o.get_single(None, dkey, akey, &mut b).map(drop),
        }
        .unwrap();
        b
    };
    let (a, b): (&[u8], &[u8]) = (b"0", b"1");
    let conds = [
        Cond::NONE,
        Cond::DKEY_INSERT,
        Cond::DKEY_UPDATE,
        Cond::AKEY_INSERT,
        Cond::AKEY_UPDATE,
        Cond::DKEY_INSERT | Cond::DKEY_UPDATE,
        Cond::DKEY_INSERT | Cond::AKEY_INSERT,
        Cond::DKEY_INSERT | Cond::AKEY_UPDATE,
        Cond::DKEY_UPDATE | Cond::AKEY_INSERT,
        Cond::DKEY_UPDATE | Cond::AKEY_UPDATE,
        Cond::AKEY_INSERT | Cond::AKEY_UPDATE,
    ];
    let has = |cond: Cond, of: Cond| cond.bits() & of.bits() != 0;
    let lists: [&[&[u8]]; 4] = [&[a], &[b], &[a, b], &[b, a]];
    let lists = &lists[..if akeys { 4 } else { 1 }];
    for cond in conds {
        for (dkey, there) in [(&d, true), (&none, false)] {
            for names in lists {
                o.punch(None).unwrap();
                match int {
                    true => o.write_records(None, &d, a, 1, 7, b"old").unwrap(),
                    false => o.put_single(None, &d, a, b"old").unwrap(),
                }
                let exists = |name: &&[u8]| there && *name == a;
                let refused = [
                    (Cond::DKEY_INSERT, there, true),
                    (Cond::DKEY_UPDATE, !there, false),
                    (Cond::AKEY_INSERT, names.iter().any(exists), true),
                    (Cond::AKEY_UPDATE, !names.iter().all(exists), false),
                ]
                .into_iter()
                .find(|(of, fails, _)| has(cond, *of) && *fails);
                let r = update(dkey, names, cond);
                let what = format!("{cond:?} {names:?} there: {there} in a transaction: {in_tx}");
                match (&r, refused) {
                    (Ok(()), None) => {}
                    (Err(e), Some((_, _, insert))) => {
                        assert!(e.is_already_exists() || e.is_not_found(), "{what}: {e}");
                        // With several that do not hold either error is right.
                        if cond.bits().count_ones() == 1 {
                            assert_eq!(e.is_already_exists(), insert, "{what}: {e}");
                        }
                    }
                    _ => panic!("{what}: {r:?}"),
                }
                for (key, name) in [(&d, a), (&d, b), (&none, a), (&none, b)] {
                    if !akeys && name == b {
                        continue;
                    }
                    let want = match () {
                        () if r.is_ok() && key == dkey && names.contains(&name) => b"new",
                        () if key == &d && name == a => b"old",
                        () => b"---",
                    };
                    assert_eq!(&get(key, name), want, "{what}: {key:?} {name:?}");
                }
            }
        }
    }
}

/// Punches of `o`, which has no keys, on the condition that the key exists,
/// for values of both kinds.
pub fn check_conditional_punches(c: &Container, o: &Object, in_tx: bool) {
    let ty = o.id().object_type().unwrap();
    let key = |i: u64| {
        if ty.dkey_is_u64() {
            u64_key(i).to_vec()
        } else {
            format!("k{i}").into_bytes()
        }
    };
    let what = format!("{ty:?}, in a transaction: {in_tx}");
    let missing = |r: Result<(), Error>| {
        assert!(matches!(&r, Err(e) if e.is_not_found()), "{what}: {r:?}");
    };
    let akeys: [&[u8]; 2] = [b"a", b"b"];
    let has_akeys = ty == ObjectType::MultiHashed;
    for i in 0..4 {
        match i % 2 {
            0 => o.put_single(None, &key(i), b"0", b"v"),
            _ => o.write_records(None, &key(i), b"0", 1, 500, b"v"),
        }
        .unwrap();
    }
    if has_akeys {
        o.put_single(None, b"d", b"a", b"v").unwrap();
        o.write_records(None, b"d", b"b", 1, 500, b"v").unwrap();
        o.put_single(None, b"d", b"c", b"v").unwrap();
    }
    let tx = in_tx.then(|| c.tx(TxMode::ReadWrite).unwrap());
    let t = tx.as_ref();
    for i in 0..2 {
        o.punch_dkey_with(t, Cond::PUNCH, &key(i))
            .unwrap_or_else(|e| panic!("{what}: {e}"));
    }
    missing(o.punch_dkey_with(t, Cond::PUNCH, &key(9)));
    if has_akeys {
        missing(o.punch_akeys_with(t, Cond::PUNCH, b"d", &[b"c", b"none"]));
        o.punch_akeys_with(t, Cond::PUNCH, b"d", &akeys)
            .unwrap_or_else(|e| panic!("{what}: {e}"));
    }
    if let Some(mut tx) = tx {
        tx.commit().unwrap();
        tx.close().unwrap();
    }
    let mut left: Vec<Vec<u8>> = o.dkeys().unwrap().map(|k| k.unwrap()).collect();
    let mut want = vec![key(2), key(3)];
    if has_akeys {
        want.push(b"d".to_vec());
        let akeys: Vec<_> = o.akeys(b"d").unwrap().map(|k| k.unwrap()).collect();
        assert_eq!(akeys, [b"c".to_vec()], "{what}");
    }
    left.sort();
    want.sort();
    assert_eq!(left, want, "{what}");
    o.punch(None).unwrap();
}

/// `o` keeps one value for a dkey, whatever the name of the akey, and takes one
/// akey in a request.
pub fn check_one_value(o: &Object) {
    let ty = o.id().object_type().unwrap();
    let d = if ty.dkey_is_u64() {
        u64_key(7).to_vec()
    } else {
        b"d".to_vec()
    };
    let refused = |r: Result<(), Error>| {
        assert!(
            matches!(&r, Err(Error::InvalidArgument(_))),
            "{ty:?}: {r:?}"
        );
    };
    let u = o.update(&d).single(b"a", b"one").single(b"b", b"two");
    refused(u.execute());
    assert_eq!(o.dkeys().unwrap().count(), 0);
    o.put_single(None, &d, b"a", b"one").unwrap();
    let (mut x, mut y) = ([0u8; 3], [0u8; 3]);
    let f = o.fetch(&d).single(b"a", &mut x).single(b"b", &mut y);
    refused(f.execute().map(drop));
    // The second name leads to the same value.
    o.put_single(None, &d, b"b", b"two").unwrap();
    for name in [b"a", b"b", b"c"] {
        let v = o.get_single_vec(None, &d, name).unwrap();
        assert_eq!(v.as_deref(), Some(&b"two"[..]), "{ty:?}");
    }
    // No akey can be punched.
    let r = o.punch_akeys(None, &d, &[b"a"]);
    assert!(
        matches!(&r, Err(e) if e.der().is_some_and(|c| c.name() == "DER_INVAL")),
        "{ty:?}: {r:?}"
    );
    // A value of the other kind is refused and does not count as there.
    let r = o.write_records(None, &d, b"a", 1, 0, b"x");
    println!("{ty:?}: records in the place of a single value: {r:?}");
    assert!(r.is_err(), "{ty:?}");
    let v = o.get_single_vec(None, &d, b"a").unwrap();
    assert_eq!(v.as_deref(), Some(&b"two"[..]), "{ty:?}");
}

/// A key that holds records exists for the insert of a single value, and the
/// reverse, and a transaction with such an insert keeps what else it wrote.
pub fn check_other_kind(c: &Container, ty: ObjectType, id: ObjectId) {
    let o = c.object(id, OpenMode::ReadWrite).unwrap();
    let key = |i: u64| {
        if ty.dkey_is_u64() {
            u64_key(i).to_vec()
        } else {
            format!("k{i}").into_bytes()
        }
    };
    // The servers can refuse the other kind under a key also after a punch, so
    // each kind has a key of its own.
    let (records, single, other) = (key(1), key(2), key(3));
    let first = [Recx::new(0, 3)];
    let code = |r: Result<(), Error>| match r {
        Ok(()) => "stored",
        Err(e) => e.der().map_or("no DER code", |c| c.name()),
    };
    for (stored_records, in_tx, cond) in [false, true]
        .into_iter()
        .flat_map(|r| [(r, false), (r, true)])
        .flat_map(|(r, t)| {
            [
                Cond::DKEY_INSERT,
                Cond::DKEY_UPDATE,
                Cond::AKEY_INSERT,
                Cond::AKEY_UPDATE,
            ]
            .map(|cond| (r, t, cond))
        })
    {
        let what = format!("{ty:?} {cond:?} over records: {stored_records}, in a tx: {in_tx}");
        o.punch(None).unwrap();
        let d = if stored_records { &records } else { &single };
        match stored_records {
            true => o.write_records(None, d, b"0", 1, 0, b"old"),
            false => o.put_single(None, d, b"0", b"old"),
        }
        .unwrap();
        let tx = in_tx.then(|| c.tx(TxMode::ReadWrite).unwrap());
        o.put_single(tx.as_ref(), &other, b"0", b"kept").unwrap();
        let mut u = o.update(d).cond(cond);
        u = match stored_records {
            true => u.single(b"0", b"new"),
            false => u.records(b"0", 1, &first, b"new"),
        };
        if let Some(tx) = &tx {
            u = u.tx(tx);
        }
        let r = code(u.execute());
        let insert = cond == Cond::DKEY_INSERT || cond == Cond::AKEY_INSERT;
        let end = match tx {
            None => r,
            Some(mut tx) => {
                assert_eq!(r, if insert { "DER_EXIST" } else { "stored" }, "{what}");
                let end = code(tx.commit());
                tx.close().unwrap();
                end
            }
        };
        let want = match (insert, in_tx) {
            (true, false) => "DER_EXIST",
            (true, true) => "stored",
            (false, _) => "DER_NO_PERM",
        };
        assert_eq!(end, want, "{what}");
        let mut b = *b"---";
        match stored_records {
            true => o.read_records(None, d, b"0", 1, 0, &mut b).map(drop),
            false => o.get_single(None, d, b"0", &mut b).map(drop),
        }
        .unwrap();
        assert_eq!(&b, b"old", "{what}");
        let kept = o.get_single_vec(None, &other, b"0").unwrap();
        assert_eq!(kept.is_some(), !in_tx || insert, "{what}");
    }
    if ty != ObjectType::KvHashed {
        return;
    }
    // A key-value call sees single values only, and replaces nothing else.
    o.punch(None).unwrap();
    let d = &records;
    o.write_records(None, d, b"0", 1, 0, b"old").unwrap();
    let kv = c.kv(id, OpenMode::ReadWrite).unwrap();
    assert_eq!(code(kv.put(None, "k1", b"new")), "DER_NO_PERM");
    let r = kv.put_if_absent(None, "k1", b"new");
    assert_eq!(code(r.map(drop)), "DER_NO_PERM");
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    assert!(kv.put_if_absent(Some(&tx), "k1", b"new").unwrap());
    assert_eq!(code(tx.commit()), "DER_NO_PERM");
    tx.close().unwrap();
    let mut b = *b"---";
    o.read_records(None, d, b"0", 1, 0, &mut b).unwrap();
    assert_eq!(&b, b"old");
}

/// What a request for the other kind of value finds, and the punch of an akey, on an
/// object without erasure code.
pub fn check_reads_of_the_other_kind(c: &Container, ty: ObjectType, id: ObjectId) {
    let o = c.object(id, OpenMode::ReadWrite).unwrap();
    let key = |i: u64| {
        if ty.dkey_is_u64() {
            u64_key(i).to_vec()
        } else {
            format!("k{i}").into_bytes()
        }
    };
    let (records, single, other) = (key(1), key(2), key(3));
    let first = [Recx::new(0, 3)];
    let code = |r: Result<(), Error>| match r {
        Ok(()) => "done",
        Err(e) => e.der().map_or("no DER code", |c| c.name()),
    };
    // A fetch of the other kind finds nothing, and with a condition it says so. Where a
    // dkey has akeys, a condition on the dkey does not look at the kind.
    o.write_records(None, &records, b"0", 1, 0, b"old").unwrap();
    o.put_single(None, &single, b"0", b"old").unwrap();
    let flat = ty != ObjectType::MultiHashed;
    for (cond, found) in [
        (Cond::NONE, true),
        (Cond::DKEY_FETCH, !flat),
        (Cond::AKEY_FETCH, false),
    ] {
        let want = if found { "done" } else { "DER_NONEXIST" };
        let mut b = *b"---";
        let r = o.fetch(&records).cond(cond).single(b"0", &mut b).execute();
        // There is no single value, which the size tells.
        let r = r.map(|got| assert_eq!(got.sizes(), [0], "{ty:?} {cond:?}"));
        assert_eq!(code(r), want, "{ty:?} {cond:?}");
        assert_eq!(&b, b"---", "{ty:?} {cond:?}");
        let f = o.fetch(&single).cond(cond);
        let r = f.records(b"0", 1, &first, &mut b).execute();
        assert_eq!(code(r.map(drop)), want, "{ty:?} {cond:?}");
        assert_eq!(&b, b"---", "{ty:?} {cond:?}");
    }
    // Where a dkey has no akeys, the servers refuse to punch one. A transaction learns it
    // from its commit, which stores nothing.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    o.put_single(Some(&tx), &other, b"0", b"kept").unwrap();
    o.punch_akeys(Some(&tx), &records, &[b"0"]).unwrap();
    let want = if flat { "DER_INVAL" } else { "done" };
    assert_eq!(code(tx.commit()), want, "{ty:?}");
    tx.close().unwrap();
    let mut b = *b"---";
    let left = if flat { b"old" } else { b"---" };
    o.read_records(None, &records, b"0", 1, 0, &mut b).unwrap();
    assert_eq!(&b, left, "{ty:?}");
    let kept = o.get_single_vec(None, &other, b"0").unwrap();
    assert_eq!(kept.is_some(), !flat, "{ty:?}");
}

/// An update of `o`, an object with akeys and without keys, that has an akey twice. The
/// servers refuse it: at once, or in a transaction at its commit, which stores nothing.
fn check_an_akey_twice(c: &Container, o: &Object) {
    let two = [Recx::new(0, 2)];
    let name = |r: Result<(), Error>| r.unwrap_err().der().unwrap().name().to_string();
    for i in 0..3 {
        let twice = || {
            let u = o.update(b"d");
            match i {
                0 => u.single(b"a", b"v").records(b"a", 1, &two, b"rr"),
                1 => u.records(b"a", 1, &two, b"rr").single(b"a", b"v"),
                _ => u.single(b"a", b"v").single(b"a", b"w"),
            }
        };
        assert_eq!(name(twice().execute()), "DER_NO_PERM", "{i}");
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        o.put_single(Some(&tx), b"e", b"a", b"v").unwrap();
        twice().tx(&tx).execute().unwrap();
        assert_eq!(name(tx.commit()), "DER_NO_PERM", "{i}");
        tx.close().unwrap();
        assert_eq!(o.dkeys().unwrap().count(), 0, "{i}");
    }
}

/// Other updates of `o` that the servers refuse in the same way.
pub fn check_refused_updates(c: &Container, o: &Object) {
    check_an_akey_twice(c, o);
    let name = |r: Result<(), Error>| r.unwrap_err().der().unwrap().name().to_string();
    // Records of another size than those that are there, or that another writer
    // stored before the commit.
    o.write_records(None, b"d", b"a", 1, 0, b"one").unwrap();
    let other_size =
        |tx: Option<&Tx<'_>>, akey: &[u8]| o.write_records(tx, b"d", akey, 2, 8, b"22");
    assert_eq!(name(other_size(None, b"a")), "DER_INVAL");
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    o.put_single(Some(&tx), b"e", b"a", b"v").unwrap();
    other_size(Some(&tx), b"b").unwrap();
    o.write_records(None, b"d", b"b", 1, 0, b"one").unwrap();
    assert_eq!(name(tx.commit()), "DER_INVAL");
    tx.close().unwrap();
    // Of both sizes in one transaction.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    o.put_single(Some(&tx), b"e", b"a", b"v").unwrap();
    for _ in 0..2 {
        o.write_records(Some(&tx), b"d", b"c", 1, 0, b"one")
            .unwrap();
    }
    other_size(Some(&tx), b"c").unwrap();
    assert_eq!(name(tx.commit()), "DER_INVAL");
    tx.close().unwrap();
    for (akey, stored) in [(b"a", b"one"), (b"b", b"one"), (b"c", b"---")] {
        for (index, stored) in [(0, stored), (8, b"---")] {
            let mut b = *b"---";
            o.read_records(None, b"d", akey, 1, index, &mut b).unwrap();
            assert_eq!(&b, stored, "{akey:?}, {index}");
        }
    }
    let listed = |keys: daos::obj::KeyIter| {
        let mut keys = keys.collect::<Result<Vec<_>, _>>().unwrap();
        keys.sort();
        keys
    };
    assert_eq!(listed(o.dkeys().unwrap()), [b"d"]);
    assert_eq!(listed(o.akeys(b"d").unwrap()), [b"a", b"b"]);
}

/// A punch of cells of an array leaves what the object has under other dkeys. `id` is for
/// a new array.
pub fn check_a_punch_of_cells(c: &Container, id: ObjectId) {
    let a = c.array_create(id, 1, 64).unwrap();
    let o = c.object(id, OpenMode::ReadWrite).unwrap();
    let keys = [7, 8].map(u64_key);
    for key in &keys {
        o.write_records(None, key, b"other", 1, 0, b"kept").unwrap();
    }
    for in_tx in [false, true] {
        a.write_at(None, 0, b"cells").unwrap();
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        a.punch(in_tx.then_some(&tx), &[ArrayRange::new(0, 2)])
            .unwrap();
        tx.commit().unwrap();
        tx.close().unwrap();
        // A read leaves the bytes of a cell that is not there as they are.
        let mut cells = *b"-----";
        a.read_at(None, 0, &mut cells).unwrap();
        assert_eq!(&cells, b"--lls", "{in_tx}");
        for key in &keys {
            let mut b = *b"----";
            o.read_records(None, key, b"other", 1, 0, &mut b).unwrap();
            assert_eq!(&b, b"kept", "{in_tx}, {key:?}");
        }
    }
}

/// The servers can keep the size of the cells of a chunk also when the array has been
/// destroyed. In one with the same id and another cell size a write to this chunk then
/// fails, in a transaction at the commit. `id` is for a new array.
pub fn check_another_cell_size(c: &Container, id: ObjectId) {
    let name = |r: Result<(), Error>| r.unwrap_err().der().unwrap().name();
    let a = c.array_create(id, 1, 64).unwrap();
    a.write_at(None, 0, b"x").unwrap();
    a.destroy(None).unwrap();
    let a = c.array_create(id, 2, 64).unwrap();
    assert_eq!(name(a.write_at(None, 0, b"ab")), "DER_INVAL");
    assert_eq!(name(a.set_size(None, 2)), "DER_INVAL");
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    a.write_at(Some(&tx), 0, b"ab").unwrap();
    assert_eq!(name(tx.commit()), "DER_INVAL");
    tx.close().unwrap();
    assert_eq!(a.size(None).unwrap(), 0);
}

/// Arrays whose last chunk ends with the last possible cell lose their cells there when they
/// get smaller. `id` gives ids for new arrays.
pub fn check_the_last_cells(c: &Container, id: impl Fn() -> ObjectId) {
    let last = u64::MAX - 1;
    for in_tx in [false, true] {
        for size in [0, 3, last] {
            let what = format!("{size}, {in_tx}");
            let a = c.array_create(id(), 1, 64).unwrap();
            a.write_at(None, 0, b"cells").unwrap();
            a.write_at(None, last - 1, b"xy").unwrap();
            assert_eq!(a.size(None).unwrap(), u64::MAX, "{what}");
            let mut tx = c.tx(TxMode::ReadWrite).unwrap();
            a.set_size(in_tx.then_some(&tx), size).unwrap();
            tx.commit().unwrap();
            tx.close().unwrap();
            assert_eq!(a.size(None).unwrap(), size, "{what}");
            let mut cells = *b"--";
            a.read_at(None, last - 1, &mut cells).unwrap();
            let kept = if size == last { b"x-" } else { b"--" };
            assert_eq!(&cells, kept, "{what}");
        }
    }
}

/// The servers forget the handle of a container when `evict` runs. It does not count among
/// the open handles any more, and the container can be destroyed without force. That is the
/// container `uuid` of `pool` with the label `label`, which nobody has opened.
pub fn check_an_evicted_handle(pool: &Pool, label: &str, uuid: Uuid, evict: impl FnOnce()) {
    let c = pool.open_container(label).unwrap();
    assert_eq!(c.uuid(), uuid);
    assert_eq!(c.query().unwrap().open_handles, 1);
    evict();
    assert_eq!(c.probe().unwrap(), Health::ContainerHandleGone);
    let again = pool.open_container(label).unwrap();
    assert_eq!(again.uuid(), uuid);
    assert_ne!(again.as_raw(), c.as_raw());
    assert_eq!(again.query().unwrap().open_handles, 1);
    // By its UUID the crate does not see that it has the container open, so the servers decide.
    let uuid = uuid.to_string();
    let e = pool.destroy_container(&uuid, false).unwrap_err();
    assert!(e.to_string().contains("DER_BUSY"), "{e}");
    let t = Duration::from_secs(60);
    again.close(t).unwrap();
    pool.destroy_container(&uuid, false).unwrap();
    c.close(t).unwrap();
}

/// What the handles of `c` can do after `destroy` has destroyed the container with force:
/// they can be closed. `c` was created with a chunk size of 4 MiB, which is no default. `id`
/// is for an object with akeys and without integer keys.
pub fn check_after_a_forced_destroy(c: Container, id: ObjectId, destroy: impl FnOnce()) {
    let o = c.object(id, OpenMode::ReadWrite).unwrap();
    o.put_single(None, b"d", b"a", b"v").unwrap();
    c.create_snapshot().unwrap();
    let ids = c.oid_allocator();
    let array_id = || {
        ids.next(ObjectType::Array, ObjectClass::S1, ClassHints::default())
            .unwrap()
    };
    let (array_id, new_array_id) = (array_id(), array_id());
    c.array_create(array_id, 1, 64).unwrap().close().unwrap();
    let mount = c.mount_dfs().unwrap();
    let attributes = mount.attributes().unwrap();
    assert_eq!(attributes.chunk_size, 4 << 20);
    let t = Duration::from_secs(60);
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    o.put_single(Some(&tx), b"d", b"a", b"w").unwrap();
    let mut reads = c.tx(TxMode::ReadWrite).unwrap();
    o.get_single_vec(Some(&reads), b"d", b"a").unwrap();
    let mut empty = c.tx(TxMode::ReadWrite).unwrap();
    destroy();
    let name = |r: Result<(), Error>| match r {
        Ok(()) => "done".to_string(),
        Err(e) => match e.der() {
            Some(code) => code.to_string().split('(').next().unwrap().to_string(),
            None => format!("errno {}", e.raw_os_error().unwrap()),
        },
    };
    let ids = c.oid_allocator();
    let new_id = ids.next(ObjectType::Array, ObjectClass::S1, ClassHints::default());
    let got = [
        // Calls that stay in this process.
        ("object", name(c.object(id, OpenMode::ReadWrite).map(drop))),
        ("transaction", name(c.tx(TxMode::ReadWrite).map(drop))),
        ("empty commit", name(empty.commit())),
        (
            "attributes",
            name(mount.attributes().map(|a| assert_eq!(a, attributes))),
        ),
        // Calls with data.
        ("update", name(o.put_single(None, b"d", b"a", b"w"))),
        ("fetch", name(o.get_single_vec(None, b"d", b"a").map(drop))),
        ("commit", name(tx.commit())),
        ("commit of reads", name(reads.commit())),
        (
            "array",
            name(c.array_open(array_id, OpenMode::ReadOnly).map(drop)),
        ),
        (
            "new array",
            name(c.array_create(new_array_id, 1, 64).map(drop)),
        ),
        // Calls about the container.
        ("id", name(new_id.map(drop))),
        ("new snapshot", name(c.create_snapshot().map(drop))),
        ("snapshots", name(c.list_snapshots().map(drop))),
        ("probe", name(c.probe().map(drop))),
        ("unmount", name(mount.close(t))),
        ("mount", name(c.mount_dfs().map(drop))),
    ];
    let want = [
        "done",
        "done",
        "done",
        "done",
        "DER_NO_HDL",
        "DER_NO_HDL",
        "DER_NO_HDL",
        "DER_NO_HDL",
        "DER_NO_HDL",
        "DER_NO_HDL",
        "DER_NONEXIST",
        "DER_NONEXIST",
        "DER_NONEXIST",
        "DER_NONEXIST",
        "done",
        "errno 2",
    ];
    assert_eq!(got.clone().map(|(_, result)| result), want, "{got:?}");
    for tx in [tx, reads, empty] {
        tx.close().unwrap();
    }
    o.close().unwrap();
    c.close(t).unwrap();
}

/// The akeys of an object that has one value for a dkey are listed in a
/// snapshot transaction only. `false`: other objects are listed in any.
pub fn check_akey_listing_in_a_transaction(c: &Container, o: &Object, refused: bool) {
    let what = o.id().object_type();
    let ty = what.unwrap();
    let (d, e) = match ty.dkey_is_u64() {
        true => (u64_key(7).to_vec(), u64_key(8).to_vec()),
        false => (b"d".to_vec(), b"e".to_vec()),
    };
    let (d, e) = (&d[..], &e[..]);
    // A single value and records; the listing of an object with one value for a
    // dkey shows the kind that belongs to its type.
    let array = matches!(
        ty,
        ObjectType::Array | ObjectType::ArrayAttr | ObjectType::ArrayByte
    );
    let (single, records) = if array { (e, d) } else { (d, e) };
    o.put_single(None, single, b"0", b"v").unwrap();
    o.write_records(None, records, b"0", 1, 0, b"r").unwrap();
    assert_eq!(o.dkeys().unwrap().count(), 2, "{what:?}");
    let one = [b"0".to_vec()];
    let other = if refused { &[][..] } else { &one[..] };
    let listed = |keys: daos::obj::KeyIter| keys.collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(listed(o.akeys(d).unwrap()), one, "{what:?}");
    assert_eq!(listed(o.akeys(e).unwrap()), other, "{what:?}");
    let v = o.get_single_vec(None, single, b"0").unwrap();
    assert_eq!(v.as_deref(), Some(&b"v"[..]), "{what:?}");
    let mut b = *b"-";
    o.read_records(None, records, b"0", 1, 0, &mut b).unwrap();
    assert_eq!(&b, b"r", "{what:?}");
    for mode in [TxMode::ReadWrite, TxMode::ReadOnly] {
        let mut tx = c.tx(mode).unwrap();
        match o.akeys_in(&tx, d) {
            Ok(keys) => {
                let keys: Result<Vec<_>, _> = keys.collect();
                assert!(!refused && keys.unwrap() == one, "{what:?}");
            }
            Err(e) => assert!(
                refused && matches!(e, Error::Unsupported { .. }),
                "{what:?}: {e}"
            ),
        }
        tx.commit().unwrap();
        tx.close().unwrap();
    }
    let s = c.create_snapshot().unwrap();
    let tx = c.snapshot_tx(s.epoch).unwrap();
    for (dkey, want) in [(d, &one[..]), (e, other)] {
        let keys: Result<Vec<_>, _> = o.akeys_in(&tx, dkey).unwrap().collect();
        assert_eq!(keys.unwrap(), want, "{what:?}");
    }
    tx.close().unwrap();
    c.destroy_snapshot(s.epoch).unwrap();
}
