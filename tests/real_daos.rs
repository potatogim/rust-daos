// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Integration tests against a real DAOS system. Skipped unless `DAOS_POOL`
//! and `DAOS_CONT` are set (optional `DAOS_SYS`); with
//! `RUST_DAOS_REQUIRE_REAL=1` a missing variable is a failure.
//!
//! ```text
//! CRT_MRC_ENABLE=0 DAOS_POOL=tank DAOS_CONT=posix cargo test --test real_daos
//! ```
//!
//! With feature `eq` the suite also runs the `eq_*` cases, which do file
//! reads and writes through event queues; `eq_cases_are_built` fails without
//! the feature when `RUST_DAOS_REQUIRE_EQ=1`. See tests/README.md.
//!
//! Every case runs in its own subprocess and works below
//! `/daos-crate-test/<case>-<pid>-<nanos>`, removed at the end; the last case
//! removes `/daos-crate-test` itself.

mod common;

use std::ffi::OsStr;
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::*;
use daos::{
    ConnectOptions, Consistency, CreateLayout, Dfs, DirDefaults, EffectiveConsistency, Error,
    ErrorClass, ErrorScope, FileType, Health, InitOptions, OpenOptions,
};

const ROOT: &str = "/daos-crate-test";
const T: Duration = Duration::from_secs(60);

struct Env {
    pool: String,
    cont: String,
    sys: Option<String>,
}

fn env() -> Env {
    let pool = std::env::var("DAOS_POOL").ok();
    let cont = std::env::var("DAOS_CONT").ok();
    match (pool, cont) {
        (Some(pool), Some(cont)) => Env {
            pool,
            cont,
            sys: std::env::var("DAOS_SYS").ok(),
        },
        _ => {
            if std::env::var("RUST_DAOS_REQUIRE_REAL").as_deref() == Ok("1") {
                panic!("RUST_DAOS_REQUIRE_REAL=1 but DAOS_POOL or DAOS_CONT is not set");
            }
            skip("DAOS_POOL and DAOS_CONT are not set");
        }
    }
}

/// `RUST_DAOS_EXPECT_DAOS`: the client version under test, either a line
/// (`2.6`, `2.8`) or an exact release (`2.6.4`, `2.8.1`). `None` when unset.
fn expected_daos() -> Option<(u32, u32, Option<u32>)> {
    let v = std::env::var("RUST_DAOS_EXPECT_DAOS").ok()?;
    let parts: Vec<u32> = v
        .split('.')
        .map(|p| {
            p.parse()
                .unwrap_or_else(|_| panic!("RUST_DAOS_EXPECT_DAOS={v:?}"))
        })
        .collect();
    match parts[..] {
        [major, minor] => Some((major, minor, None)),
        [major, minor, patch] => Some((major, minor, Some(patch))),
        _ => panic!("RUST_DAOS_EXPECT_DAOS={v:?}: expected 2.6, 2.8 or a release like 2.6.4"),
    }
}

/// The library is older than DAOS 2.6.4, where the crate refuses to resize and
/// punch files and to choose the classes and defaults of directories.
fn before_2_6_4() -> bool {
    !daos::library_info().unwrap().has_reinit
}

/// `RUST_DAOS_SERVER_CLIENT_ENV`: the `client_env_vars` of the servers'
/// configuration, as space-separated `NAME=VALUE` items (empty: none). The
/// value the servers supply for `name`, or `None`; panics when the variable
/// is not set, because the caller's answer depends on it.
fn server_client_env(name: &str) -> Option<String> {
    let list = std::env::var("RUST_DAOS_SERVER_CLIENT_ENV").unwrap_or_else(|_| {
        panic!(
            "set RUST_DAOS_SERVER_CLIENT_ENV to the servers' client_env_vars \
             (empty when there are none)"
        )
    });
    list.split_whitespace()
        .filter_map(|item| item.split_once('='))
        .find(|(n, _)| *n == name)
        .map(|(_, v)| v.to_string())
}

/// Init (first statement of every case, before threads) and connect.
fn setup() -> (Env, Dfs, String) {
    let e = env();
    // SAFETY: called first in a single-threaded test subprocess.
    let report = unsafe { daos::init(&InitOptions::default()) }.expect("daos::init");
    println!("init report: {report:?}");
    let dfs = connect(&e, false);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let case = std::env::var("RUST_DAOS_CASE").unwrap();
    let base = format!("{ROOT}/{case}-{}-{nanos}", std::process::id());
    // A case that fails leaves it there. The case `cleanup_root` removes it.
    println!("directory of this case: {base}");
    dfs.create_dir_all(ROOT).unwrap();
    // The case removes it at its end, so it must not be there already.
    dfs.create_dir(&base).unwrap();
    (e, dfs, base)
}

fn connect(e: &Env, read_only: bool) -> Dfs {
    let mut o = ConnectOptions::new(&e.pool, &e.cont).read_only(read_only);
    if let Some(s) = &e.sys {
        o = o.sys_name(s);
    }
    Dfs::connect_with(&o).expect("connect")
}

/// A read-write mount of the test container with a consistency request.
fn connect_mode(e: &Env, mode: Consistency) -> Dfs {
    let mut o = ConnectOptions::new(&e.pool, &e.cont).consistency(mode);
    if let Some(s) = &e.sys {
        o = o.sys_name(s);
    }
    Dfs::connect_with(&o).expect("connect")
}

fn finish(dfs: Dfs, base: &str) {
    dfs.remove_all(base).unwrap();
    assert!(!dfs.exists(base).unwrap());
    dfs.close(T).unwrap();
}

fn pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u32).wrapping_mul(2_654_435_761).to_le_bytes()[2] ^ seed)
        .collect()
}

// ---------------------------------------------------------------------------

fn capabilities() {
    let _ = env();
    let r = unsafe { daos::init(&InitOptions::default()) }.unwrap();
    println!("report: {r:#?}");
    // daos_reinit exists from 2.6.4, dfs_connect_snap from 2.8. Set
    // RUST_DAOS_EXPECT_DAOS to check them.
    let (reinit, snap) = (r.library.has_reinit, r.library.has_connect_snap);
    match expected_daos() {
        Some((2, 6, Some(patch))) => assert_eq!((reinit, snap), (patch >= 4, false)),
        Some((2, 6, None)) => assert!(!snap, "2.6 has no dfs_connect_snap"),
        Some((2, 8, _)) => assert_eq!((reinit, snap), (true, true)),
        _ => println!("has_reinit = {reinit}, has_connect_snap = {snap}"),
    }
    assert_eq!(daos::library_info().unwrap(), r.library);
    // Open item: daos_init is reachable through the libdfs handle itself.
    // SAFETY: the real client library; only a symbol lookup.
    let lib = unsafe {
        libloading::os::unix::Library::open(
            Some("libdfs.so"),
            libloading::os::unix::RTLD_NOW | libloading::os::unix::RTLD_LOCAL,
        )
    }
    .unwrap();
    let reinit = reinit.then_some("daos_reinit");
    for sym in ["daos_init", "daos_fini"].into_iter().chain(reinit) {
        let found = unsafe { lib.get::<unsafe extern "C" fn() -> i32>(sym.as_bytes()) }.is_ok();
        println!("dlsym(libdfs handle, {sym}) = {found}");
        assert!(found);
    }
}

fn write_read_sizes_and_sparse() {
    let (_e, dfs, base) = setup();
    for (len, name) in [(1usize, "one"), (1 << 20, "mib"), (64 << 20, "64mib")] {
        let p = format!("{base}/{name}");
        let data = pattern(len, len as u8);
        dfs.write(&p, &data).unwrap();
        let back = dfs.read(&p).unwrap();
        assert!(back == data, "pattern mismatch for {name}");
        assert_eq!(dfs.metadata(&p).unwrap().len(), len as u64);
        let f = dfs.open(&p).unwrap();
        assert_eq!(f.size().unwrap(), len as u64);
        assert_eq!(f.metadata().unwrap().len(), len as u64);
        let mut tail = vec![0u8; 100];
        let n = f.read_at(&mut tail, len as u64 - 1).unwrap();
        assert_eq!(n, 1, "short read at end of file");
        assert!(matches!(
            f.read_exact_at(&mut tail, len as u64 - 1),
            Err(Error::ShortRead { .. })
        ));
        assert_eq!(f.read_at(&mut [], 0).unwrap(), 0);
    }
    // Sparse offsets read back as zeros.
    let f = dfs
        .open_with(
            &format!("{base}/sparse"),
            OpenOptions::new().read(true).write(true).create(true),
        )
        .unwrap();
    f.write_all_at(b"tail", 10 << 20).unwrap();
    f.write_all_at(b"head", 0).unwrap();
    assert_eq!(f.size().unwrap(), (10 << 20) + 4);
    let mut mid = vec![1u8; 4096];
    f.read_exact_at(&mut mid, 5 << 20).unwrap();
    assert!(mid.iter().all(|b| *b == 0));
    let mut t = [0u8; 4];
    f.read_exact_at(&mut t, 10 << 20).unwrap();
    assert_eq!(&t, b"tail");
    f.close().unwrap();
    // Streaming writer.
    let mut w = dfs.writer(&format!("{base}/w/stream")).unwrap();
    for i in 0..10u8 {
        w.write_all(&pattern(100_000, i)).unwrap();
    }
    assert_eq!(w.finish().unwrap(), 1_000_000);
    assert_eq!(
        dfs.metadata(&format!("{base}/w/stream")).unwrap().len(),
        1_000_000
    );
    finish(dfs, &base);
}

fn errors_and_directories() {
    let (_e, dfs, base) = setup();
    let f = format!("{base}/exists");
    dfs.write(&f, b"1").unwrap();
    let e = dfs
        .open_with(&f, OpenOptions::new().write(true).create_new(true))
        .unwrap_err();
    assert!(e.is_already_exists(), "{e}");
    assert_eq!(e.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(e.class(), ErrorClass::AlreadyExists, "{e}");
    assert_eq!(e.scope(), ErrorScope::Entry, "{e}");
    assert!(!e.is_transient(), "{e}");
    let e = dfs.open(&format!("{base}/missing")).unwrap_err();
    assert!(e.is_not_found(), "{e}");
    assert_eq!(e.class(), ErrorClass::NotFound, "{e}");
    assert_eq!(e.scope(), ErrorScope::Entry, "{e}");
    assert!(!e.is_transient(), "{e}");
    println!("not found: {e}");
    let deep = format!("{base}/d1/d2/d3/d4/d5/d6/d7/d8");
    dfs.create_dir_all(&deep).unwrap();
    dfs.create_dir_all(&deep).unwrap();
    let md = dfs.metadata(&deep).unwrap();
    assert!(md.is_dir(), "mkdir result is a directory");
    assert_eq!(md.mode() & 0o777, 0o755);
    assert!(dfs.metadata(&f).unwrap().is_file());
    assert_eq!(dfs.metadata(&f).unwrap().mode() & 0o777, 0o644);
    assert!(dfs.create_dir_all(&f).unwrap_err().is_already_exists());
    assert!(dfs.try_metadata(&format!("{f}/below")).unwrap().is_none());
    let e = dfs.remove_dir(&format!("{base}/d1")).unwrap_err();
    assert_eq!(e.raw_os_error(), Some(libc::ENOTEMPTY), "{e}");
    assert_eq!(
        dfs.remove_file(&format!("{base}/d1"))
            .unwrap_err()
            .raw_os_error(),
        Some(libc::EISDIR)
    );
    assert_eq!(
        dfs.remove_dir(&f).unwrap_err().raw_os_error(),
        Some(libc::ENOTDIR)
    );
    assert_eq!(
        dfs.remove_all("/").unwrap_err().raw_os_error(),
        Some(libc::EBUSY)
    );
    dfs.remove_dir_all(&format!("{base}/d1")).unwrap();
    assert!(!dfs.exists(&format!("{base}/d1")).unwrap());
    // Remove and recreate under a cached parent handle.
    dfs.write(&format!("{base}/cache/x/f"), b"1").unwrap();
    dfs.metadata(&format!("{base}/cache/x/f")).unwrap();
    dfs.remove_dir_all(&format!("{base}/cache/x")).unwrap();
    dfs.write(&format!("{base}/cache/x/g"), b"2").unwrap();
    assert_eq!(dfs.read(&format!("{base}/cache/x/g")).unwrap(), b"2");
    // O_TRUNC overwrite with shorter content.
    let t = format!("{base}/trunc");
    dfs.write(&t, &pattern(1 << 20, 9)).unwrap();
    dfs.write(&t, b"short").unwrap();
    assert_eq!(dfs.read(&t).unwrap(), b"short");
    assert_eq!(dfs.metadata(&t).unwrap().len(), 5);
    // Root metadata.
    assert!(dfs.metadata("/").unwrap().is_dir());
    finish(dfs, &base);
}

fn read_dir_3000() {
    let (_e, dfs, base) = setup();
    let dir = format!("{base}/many");
    dfs.create_dir(&dir).unwrap();
    for i in 0..3000 {
        let p = format!("{dir}/entry-{i:05}");
        if i % 2 == 0 {
            dfs.write(&p, b"").unwrap();
        } else {
            dfs.create_dir(&p).unwrap();
        }
    }
    let mut names: Vec<String> = dfs
        .read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(names.len(), 3000);
    assert!(
        !names.iter().any(|n| n == "." || n == ".."),
        "no dot entries"
    );
    let want: Vec<String> = (0..3000).map(|i| format!("entry-{i:05}")).collect();
    assert_eq!(names, want);
    let empty = format!("{base}/empty");
    dfs.create_dir(&empty).unwrap();
    assert_eq!(dfs.read_dir(&empty).unwrap().count(), 0);
    finish(dfs, &base);
}

/// libdfs accepts a 4095-byte path (`DFS_MAX_PATH - 1`); the crate refuses
/// 4096 bytes before any call.
fn path_limits() {
    let (_e, dfs, base) = setup();
    let at = common::path_of_len(&base, daos::path::MAX_PATH - 1);
    assert_eq!(at.len(), 4095);
    dfs.write(&at, b"edge").unwrap();
    assert_eq!(dfs.read(&at).unwrap(), b"edge");
    assert!(dfs.metadata(&at).unwrap().is_file());
    let over = common::path_of_len(&base, daos::path::MAX_PATH);
    assert_eq!(over.len(), 4096);
    assert!(matches!(
        dfs.write(&over, b"x"),
        Err(Error::InvalidPath { .. })
    ));
    assert!(matches!(
        dfs.metadata(&over),
        Err(Error::InvalidPath { .. })
    ));
    finish(dfs, &base);
}

fn read_only_mount() {
    let e = env();
    unsafe { daos::init(&InitOptions::default()) }.unwrap();
    let ro = connect(&e, true);
    assert!(ro.is_read_only());
    assert!(ro.metadata("/").unwrap().is_dir());
    let _ = ro.read_dir("/").unwrap().count();
    let err = ro.write(&format!("{ROOT}-ro-probe"), b"1").unwrap_err();
    assert!(err.is_permission_denied(), "{err}");
    println!(
        "write on read-only mount: {err} (class {:?}, scope {:?})",
        err.class(),
        err.scope()
    );
    assert_eq!(err.class(), ErrorClass::PermissionDenied, "{err}");
    assert_eq!(err.scope(), ErrorScope::Entry, "{err}");
    let err = ro.create_dir(&format!("{ROOT}-ro-dir")).unwrap_err();
    assert!(err.is_permission_denied(), "{err}");
    println!(
        "create_dir on read-only mount: {err} (class {:?}, scope {:?})",
        err.class(),
        err.scope()
    );
    assert_eq!(err.class(), ErrorClass::PermissionDenied, "{err}");
    assert_eq!(err.scope(), ErrorScope::Entry, "{err}");
    // The other mode on the same pool and container is a separate mount on
    // its own pool and container handles; both work side by side.
    let rw = connect(&e, false);
    assert!(!rw.is_read_only());
    let probe = format!("{ROOT}-ro-visible-{}", std::process::id());
    rw.write(&probe, b"seen").unwrap();
    assert_eq!(ro.read(&probe).unwrap(), b"seen");
    rw.remove_file(&probe).unwrap();
    assert!(ro.metadata("/").unwrap().is_dir());
    ro.close(T).unwrap();
    assert!(!rw.is_closed());
    rw.close(T).unwrap();
}

fn unknown_pool_and_system_conflict() {
    let e = env();
    unsafe { daos::init(&InitOptions::default()) }.unwrap();
    let err = Dfs::connect("no-such-pool-daos-crate", &e.cont).unwrap_err();
    println!("unknown pool: {err}");
    assert!(
        matches!(
            err,
            Error::Daos {
                op: "daos_pool_connect",
                ..
            }
        ),
        "{err}"
    );
    assert!(err
        .to_string()
        .starts_with("daos_pool_connect(\"no-such-pool-daos-crate\") failed: DER_"));
    assert_eq!(err.class(), ErrorClass::NotFound, "{err}");
    assert_eq!(err.scope(), ErrorScope::Pool, "{err}");
    let mut o = ConnectOptions::new(&e.pool, "no-such-container-daos-crate");
    if let Some(s) = &e.sys {
        o = o.sys_name(s);
    }
    let err = Dfs::connect_with(&o).unwrap_err();
    println!("unknown container: {err}");
    assert!(
        matches!(
            err,
            Error::Daos {
                op: "daos_cont_open",
                ..
            }
        ),
        "{err}"
    );
    assert!(err.is_not_found(), "{err}");
    assert_eq!(err.class(), ErrorClass::NotFound, "{err}");
    assert_eq!(err.scope(), ErrorScope::Container, "{err}");
    let dfs = connect(&e, false);
    let err = Dfs::connect_with(&ConnectOptions::new(&e.pool, &e.cont).sys_name("other_system"))
        .unwrap_err();
    assert!(
        matches!(err, Error::Conflict { what: "system", .. }),
        "{err}"
    );
    assert_eq!(err.class(), ErrorClass::Local, "{err}");
    assert_eq!(err.scope(), ErrorScope::Runtime, "{err}");
    // Same key: the live mount is shared.
    let again = connect(&e, false);
    again.close(T).unwrap();
    assert!(dfs.is_closed(), "clones of one mount close together");
}

fn threads_one_file_and_own_files() {
    let (_e, dfs, base) = setup();
    let data = pattern(16 << 20, 7);
    let p = format!("{base}/shared");
    dfs.write(&p, &data).unwrap();
    let file = Arc::new(dfs.open(&p).unwrap());
    let data = Arc::new(data);
    let hs: Vec<_> = (0..16usize)
        .map(|t| {
            let file = file.clone();
            let data = data.clone();
            let dfs = dfs.clone();
            let base = base.clone();
            thread::spawn(move || {
                let mut buf = vec![0u8; 1 << 20];
                for k in 0..16usize {
                    let off = ((t + k) % 16) << 20;
                    file.read_exact_at(&mut buf, off as u64).unwrap();
                    assert!(buf[..] == data[off..off + (1 << 20)]);
                }
                let own = format!("{base}/own-{t}");
                let mine = pattern(4 << 20, t as u8);
                dfs.write(&own, &mine).unwrap();
                assert!(dfs.read(&own).unwrap() == mine);
            })
        })
        .collect();
    for h in hs {
        h.join().unwrap();
    }
    drop(file);
    assert_eq!(dfs.read_dir(&base).unwrap().count(), 17);
    finish(dfs, &base);
}

/// MR cache stress: threads repeatedly allocate a 64 MiB buffer, read into
/// it, and free it. Run twice by the case table: with CRT_MRC_ENABLE=0 and
/// with the variable removed from the environment. Scale with
/// `RUST_DAOS_MR_STRESS_THREADS` (default 8) and `RUST_DAOS_MR_STRESS_ITERS` (12).
fn mr_stress() {
    let (_e, dfs, base) = setup();
    let r = daos::init_report().unwrap();
    println!(
        "CRT_MRC_ENABLE before={:?} after={:?} FI_MR_CACHE_MAX_COUNT after={:?} warnings={:?}",
        r.crt_mrc_enable_before, r.crt_mrc_enable_after, r.fi_mr_cache_max_count_after, r.warnings
    );
    let p = format!("{base}/big");
    let data = pattern(64 << 20, 3);
    dfs.write(&p, &data).unwrap();
    let file = Arc::new(dfs.open(&p).unwrap());
    let num = |k: &str, d: usize| {
        std::env::var(k)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(d)
    };
    let threads = num("RUST_DAOS_MR_STRESS_THREADS", 8);
    let iterations = num("RUST_DAOS_MR_STRESS_ITERS", 12);
    let start = Instant::now();
    let hs: Vec<_> = (0..threads)
        .map(|t| {
            let file = file.clone();
            let check = data[..4096].to_vec();
            thread::spawn(move || {
                for i in 0..iterations {
                    let mut buf = vec![0u8; 64 << 20];
                    file.read_exact_at(&mut buf, 0).unwrap();
                    assert!(buf[..4096] == check[..], "thread {t} iteration {i}");
                    drop(buf);
                }
            })
        })
        .collect();
    for h in hs {
        h.join().unwrap();
    }
    let secs = start.elapsed().as_secs_f64();
    let gib = (threads * iterations * 64) as f64 / 1024.0;
    println!(
        "mr_stress: {threads} threads x {iterations} reads of 64 MiB in {secs:.1}s ({:.2} GiB/s)",
        gib / secs
    );
    drop(file);
    finish(dfs, &base);
}

fn fork_child_refused() {
    let (_e, dfs, base) = setup();
    let p = format!("{base}/f");
    dfs.write(&p, b"parent").unwrap();
    let file = dfs.open(&p).unwrap();
    let parent = std::process::id();
    let d = dfs.clone();
    let p2 = p.clone();
    let lib_path = daos::library_info().unwrap().path;
    let code = fork_and_wait(move || {
        let f = |r: Result<(), Error>| matches!(r, Err(Error::Forked { created_pid, .. }) if created_pid == parent);
        let mut ok = true;
        ok &= matches!(daos::init_state(), daos::InitState::Forked);
        ok &= f(Dfs::connect("x", "y").map(|_| ()));
        ok &= f(d.metadata(&p2).map(|_| ()));
        ok &= f(d.write(&p2, b"child").map(|_| ()));
        ok &= f(file.read_at(&mut [0u8; 6], 0).map(|_| ()));
        ok &= f(unsafe { daos::init(&InitOptions::default()) }.map(|_| ()));
        // The observers answer from the parent's stored report.
        ok &= daos::library_info().is_ok_and(|i| i.path == lib_path);
        ok &= daos::is_available();
        ok &= daos::init_report().is_some();
        drop(file);
        drop(d);
        i32::from(!ok)
    });
    assert_eq!(code, 0);
    // The parent continues on the same mount.
    assert_eq!(dfs.read(&p).unwrap(), b"parent");
    finish(dfs, &base);
}

/// The init state around a real `init`, and the MR cache request. The case
/// table launches it with `CRT_MRC_ENABLE=0` and `FI_MR_CACHE_MAX_COUNT`
/// removed; `UCX_RCACHE_ENABLE` is removed in one entry and `y` in the other.
///
/// With a zero request, DAOS 2.6.5 and 2.8 set `UCX_RCACHE_ENABLE=n` over any
/// value. DAOS 2.6.4 never writes it, so it keeps the launch value; when the
/// launch left it unset, the servers' client variables may fill it, and
/// `RUST_DAOS_SERVER_CLIENT_ENV` says what they supply. A version given only
/// as `2.6` does not tell the two releases apart, and the check is skipped.
fn init_state_and_mr_cache() {
    let _ = env();
    assert!(matches!(
        daos::init_state(),
        daos::InitState::NotInitialized
    ));
    let ucx_before = std::env::var("UCX_RCACHE_ENABLE").ok();
    // SAFETY: first call in a single-threaded test subprocess.
    let r = unsafe { daos::init(&InitOptions::default()) }.unwrap();
    println!(
        "mr_cache {:?}, CRT_MRC_ENABLE {:?} -> {:?}, FI_MR_CACHE_MAX_COUNT after {:?}, \
         UCX_RCACHE_ENABLE {ucx_before:?} -> {:?}",
        r.mr_cache,
        r.crt_mrc_enable_before,
        r.crt_mrc_enable_after,
        r.fi_mr_cache_max_count_after,
        r.ucx_rcache_enable_after
    );
    match daos::init_state() {
        daos::InitState::Ready(s) => assert!(std::ptr::eq(s, r)),
        other => panic!("{other:?}"),
    }
    assert!(std::ptr::eq(daos::init_report().unwrap(), r));
    assert_eq!(r.crt_mrc_enable_before.as_deref(), Some("0"));
    assert_eq!(r.mr_cache, daos::MrCacheState::RequestedDisabled);
    assert_eq!(r.fi_mr_cache_max_count_after.as_deref(), Some("0"));
    match expected_daos() {
        Some((2, 8, _)) => assert_eq!(r.ucx_rcache_enable_after.as_deref(), Some("n")),
        Some((2, 6, Some(patch))) if patch >= 5 => {
            assert_eq!(r.ucx_rcache_enable_after.as_deref(), Some("n"))
        }
        Some((2, 6, Some(_))) => {
            let expected = ucx_before
                .clone()
                .or_else(|| server_client_env("UCX_RCACHE_ENABLE"));
            assert_eq!(r.ucx_rcache_enable_after, expected);
        }
        Some((2, 6, None)) => {
            println!("UCX_RCACHE_ENABLE not checked: 2.6.4 and 2.6.5 differ, give the release")
        }
        _ => {}
    }
    let strict = InitOptions::new().require_mr_cache_disabled(true);
    // SAFETY: still the single thread of this test subprocess.
    let again = unsafe { daos::init(&strict) }.unwrap();
    assert!(std::ptr::eq(again, r));
}

fn connect_close_connect() {
    let (e, dfs, base) = setup();
    let p = format!("{base}/f");
    dfs.write(&p, b"one").unwrap();
    let held = dfs.open(&p).unwrap();
    dfs.close(T).unwrap();
    assert!(matches!(held.read_at(&mut [0u8; 3], 0), Err(Error::Closed)));
    drop(held);
    for round in 0..3 {
        let d = connect(&e, false);
        assert_eq!(d.read(&p).unwrap(), b"one", "round {round}");
        d.close(T).unwrap();
    }
    finish(connect(&e, false), &base);
}

/// Generations on live handles: a retired mount keeps working next to the
/// new one that a connect of the same key makes.
fn generations_and_probe_on_live_handles() {
    let (e, dfs, base) = setup();
    let p = format!("{base}/g");
    dfs.write(&p, b"gen").unwrap();
    let cont = dfs.container_handle().unwrap();
    let pool = dfs.pool_handle().unwrap();
    assert_eq!(dfs.probe().unwrap(), Health::Ok);
    assert_eq!(cont.probe().unwrap(), Health::Ok);
    println!(
        "generations: mount {} container {} pool {}",
        dfs.generation(),
        cont.generation(),
        pool.generation()
    );
    dfs.retire();
    assert!(dfs.is_retired());
    assert!(!cont.is_retired() && !pool.is_retired());
    let d2 = connect(&e, false);
    assert!(d2.generation() > dfs.generation());
    assert!(!d2.is_retired());
    assert_eq!(
        d2.container_handle().unwrap().generation(),
        cont.generation()
    );
    assert_eq!(dfs.read(&p).unwrap(), b"gen");
    assert_eq!(d2.read(&p).unwrap(), b"gen");
    drop((cont, pool));
    d2.close(T).unwrap();
    finish(dfs, &base);
}

fn close_all_then_reconnect() {
    let (e, dfs, base) = setup();
    let p = format!("{base}/c");
    dfs.write(&p, b"before").unwrap();
    let (gm, gc) = (
        dfs.generation(),
        dfs.container_handle().unwrap().generation(),
    );
    let r = daos::close_all(T).unwrap();
    println!("close_all: {r:?}");
    assert_eq!(
        (r.mounts_closed, r.containers_closed, r.pools_closed),
        (1, 1, 1)
    );
    assert_eq!(r.remaining, daos::Remaining::default());
    let again = connect(&e, false);
    assert!(again.generation() > gm);
    assert!(again.container_handle().unwrap().generation() > gc);
    assert_eq!(again.read(&p).unwrap(), b"before");
    finish(again, &base);
}

fn shutdown_is_terminal_on_real_daos() {
    let (e, dfs, base) = setup();
    dfs.remove_all(&base).unwrap();
    let r = daos::shutdown(T);
    println!("shutdown: {r:?}");
    assert!(r.first_error.is_none());
    let opts = ConnectOptions::new(&e.pool, &e.cont);
    assert!(matches!(Dfs::connect_with(&opts), Err(Error::ShuttingDown)));
    assert!(matches!(
        daos::Pool::connect(&e.pool),
        Err(Error::ShuttingDown)
    ));
    assert!(matches!(
        daos::Container::open(&e.pool, &e.cont),
        Err(Error::ShuttingDown)
    ));
    assert!(matches!(daos::init_state(), daos::InitState::Ready(_)));
}

/// Run by hand only (see tests/README.md): the runner makes a pool with
/// `dmg` and destroys it afterwards; this case evicts its handles, checks
/// what the crate answers and what it counts, and prints the rest.
fn manual_evicted_pool_handles() {
    use daos::cont::{ContainerCreate, Layout};
    use daos::obj::{ClassHints, ObjectClass, ObjectType, OpenMode};
    let uuid = std::env::var("RUST_DAOS_MANUAL_POOL").expect("RUST_DAOS_MANUAL_POOL");
    // SAFETY: called first in a single-threaded test subprocess.
    unsafe { daos::init(&InitOptions::default()) }.expect("daos::init");
    let retired_before = daos::stats().retired.pools;
    let pool = daos::Pool::connect(&uuid).expect("pool connect");
    pool.create_container(&ContainerCreate::new().label("manual").layout(Layout::Posix))
        .expect("container create");
    let cont = pool.open_container("manual").expect("container open");
    let dfs = cont.mount_dfs().expect("mount");
    dfs.write("/m", b"1").unwrap();
    let oid = cont
        .oid_allocator()
        .next(
            ObjectType::KvHashed,
            ObjectClass::UNKNOWN,
            ClassHints::default(),
        )
        .unwrap();
    let kv = cont.kv(oid, OpenMode::ReadWrite).unwrap();
    kv.put(None, "k", b"v").unwrap();
    common::dmg_pool_evict(&uuid).expect("dmg pool evict");
    let r = kv.put(None, "k", b"w");
    println!("object call after the eviction: {r:?}");
    assert!(matches!(&r, Err(e) if e.is_no_handle()), "{r:?}");
    let h = cont.probe();
    println!("probe: {h:?}");
    assert_eq!(h.unwrap(), Health::PoolHandleGone);
    assert!(pool.is_retired() && cont.is_retired() && dfs.is_retired());
    let fresh = daos::Container::open(&uuid, "manual").expect("connect after the eviction");
    println!(
        "generations: old container {} new container {}",
        cont.generation(),
        fresh.generation()
    );
    assert!(fresh.generation() > cont.generation());
    fresh.query().expect("query on the new connection");
    // What was written before the eviction is read through the new one.
    let again = fresh.mount_dfs().expect("mount on the new connection");
    assert_eq!(again.read("/m").unwrap(), b"1");
    again.close(T).expect("close of the new mount");
    drop(again);
    fresh.close(T).expect("close of the new connection");
    drop(fresh);
    // Children first.
    println!("object close: {:?}", kv.close());
    drop(dfs);
    println!("open before Container::close: {:?}", daos::stats().open);
    let rc = cont.close(T);
    println!("first Container::close: {rc:?}");
    println!("open after Container::close: {:?}", daos::stats().open);
    let rp = pool.close(T);
    println!("first Pool::close: {rp:?}");
    println!("open after Pool::close: {:?}", daos::stats().open);
    assert!(rc.is_ok() && rp.is_ok(), "{rc:?} {rp:?}");
    drop((cont, pool));
    let s = daos::stats();
    println!("probes {} gone {}", s.probes, s.probes_gone);
    assert_eq!(s.retired.pools, retired_before + 1, "{:?}", s.retired);
    assert_eq!(
        (s.open.pools, s.open.containers, s.open.mounts),
        (0, 0, 0),
        "{:?}",
        s.open
    );
}

/// On real DAOS, a last close must not re-initialise the library: thread A does I/O and stays alive parked on a
/// channel; B closes the last mount and connects again; A then does I/O on a
/// file opened from the new mount.
fn last_close_no_reinit() {
    let (e, dfs, base) = setup();
    let p1 = format!("{base}/a");
    let p2 = format!("{base}/b");
    let d1 = pattern(1 << 20, 1);
    let d2 = pattern(1 << 20, 2);
    dfs.write(&p1, &d1).unwrap();
    let (to_a, a_rx) = mpsc::channel::<daos::File>();
    let (to_b, b_rx) = mpsc::channel::<Result<Vec<u8>, String>>();
    let a_dfs = dfs.clone();
    let p1a = p1.clone();
    let a = thread::spawn(move || {
        let first = a_dfs.read(&p1a).map_err(|e| e.to_string());
        drop(a_dfs);
        to_b.send(first).unwrap();
        let file = a_rx.recv().unwrap();
        let mut buf = vec![0u8; 1 << 20];
        let r = file
            .read_exact_at(&mut buf, 0)
            .map(|_| buf)
            .map_err(|e| e.to_string());
        to_b.send(r).unwrap();
    });
    assert!(b_rx.recv().unwrap().unwrap() == d1);
    dfs.close(T).unwrap();
    drop(dfs);
    let dfs = connect(&e, false);
    dfs.write(&p2, &d2).unwrap();
    to_a.send(dfs.open(&p2).unwrap()).unwrap();
    let r = b_rx.recv().unwrap();
    a.join().unwrap();
    assert!(r.expect("thread A I/O after reconnect") == d2);
    finish(dfs, &base);
}

/// A process that exits while its threads read ends with its exit status:
/// the network plugin whose code they run stays loaded. Without that, about
/// half of such processes crashed.
fn exit_while_threads_read() {
    let (_e, dfs, base) = setup();
    let p = format!("{base}/data");
    dfs.write(&p, &pattern(32 << 20, 3)).unwrap();
    for i in 0..20 {
        assert!(
            run_helper("exit_while_reading", &[("RUST_DAOS_HELPER_PATH", &p)]),
            "run {i}"
        );
    }
    finish(dfs, &base);
}

/// Another process (or mount) removes and recreates a directory that this
/// mount has a cached handle for. Creates, listings and lookups through this
/// mount must then reach the new directory, as seen from a third process.
fn two_mounts_external_remove_recreate() {
    let (_e, dfs, base) = setup();
    let d = format!("{base}/d");
    dfs.write(&format!("{d}/f0"), b"0").unwrap();
    dfs.create_dir(&format!("{d}/sub0")).unwrap();
    // Cache the handle of `d` in this mount.
    assert!(dfs.metadata(&format!("{d}/f0")).unwrap().is_file());
    assert_eq!(dfs.read_dir(&d).unwrap().count(), 2);

    // Process B removes `d` and creates a new, empty `d`.
    assert!(run_helper(
        "remove_recreate",
        &[("RUST_DAOS_HELPER_PATH", d.as_str())]
    ));

    // Creates through this mount land in the new directory (the first call
    // after the external change uses the cached parent handle).
    let f1 = format!("{d}/f1");
    dfs.write(&f1, b"one").unwrap();
    let sub = format!("{d}/sub1");
    dfs.create_dir(&sub).unwrap();
    let f2 = format!("{d}/f2");
    let w = dfs
        .open_with(&f2, OpenOptions::new().write(true).create_new(true))
        .unwrap();
    w.write_all_at(b"two", 0).unwrap();
    w.close().unwrap();
    for p in [&f1, &sub, &f2] {
        assert!(
            run_helper("exists", &[("RUST_DAOS_HELPER_PATH", p.as_str())]),
            "{p} not visible from another process"
        );
    }
    // The old entries are gone.
    assert!(dfs.open(&format!("{d}/f0")).unwrap_err().is_not_found());
    let mut names: Vec<String> = dfs
        .read_dir(&d)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(names, ["f1", "f2", "sub1"]);
    // Second round: external remove and recreate, then list first.
    dfs.metadata(&f1).unwrap();
    assert!(run_helper(
        "remove_recreate",
        &[("RUST_DAOS_HELPER_PATH", d.as_str())]
    ));
    assert!(run_helper(
        "create",
        &[("RUST_DAOS_HELPER_PATH", &format!("{d}/new"))]
    ));
    let names: Vec<String> = dfs
        .read_dir(&d)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names, ["new"], "listing through a stale handle");
    dfs.write(&f1, b"one").unwrap();
    dfs.create_dir(&sub).unwrap();
    dfs.write(&f2, b"two").unwrap();
    assert_eq!(dfs.read_dir(&d).unwrap().count(), 4);
    assert_eq!(dfs.read(&f1).unwrap(), b"one");
    finish(dfs, &base);
}

/// Timing of creates, stats and reads at depth 5 with the directory cache
/// (capacity from `RUST_DAOS_BENCH_DIR_CACHE`). Prints numbers only.
fn bench_dir_cache() {
    let e = env();
    unsafe { daos::init(&InitOptions::default()) }.unwrap();
    let cap: usize = std::env::var("RUST_DAOS_BENCH_DIR_CACHE")
        .unwrap()
        .parse()
        .unwrap();
    let mut o = ConnectOptions::new(&e.pool, &e.cont).dir_cache_capacity(cap);
    if let Some(s) = &e.sys {
        o = o.sys_name(s);
    }
    let dfs = Dfs::connect_with(&o).unwrap();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base = format!("{ROOT}/bench-{cap}-{}-{nanos}", std::process::id());
    let dir = format!("{base}/a/b/c/d");
    dfs.create_dir_all(&dir).unwrap();
    let n = 300;
    let t0 = Instant::now();
    for i in 0..n {
        dfs.write(&format!("{dir}/f{i}"), b"x").unwrap();
    }
    let create = t0.elapsed();
    let t0 = Instant::now();
    for i in 0..n {
        dfs.metadata(&format!("{dir}/f{i}")).unwrap();
    }
    let stat = t0.elapsed();
    let t0 = Instant::now();
    for i in 0..n {
        dfs.read(&format!("{dir}/f{i}")).unwrap();
    }
    let read = t0.elapsed();
    println!(
        "dir_cache_capacity={cap}: {n} creates {:.1} us/op, stats {:.1} us/op, reads {:.1} us/op",
        create.as_secs_f64() * 1e6 / n as f64,
        stat.as_secs_f64() * 1e6 / n as f64,
        read.as_secs_f64() * 1e6 / n as f64
    );
    finish(dfs, &base);
}

/// The mode a mount of the test container (created relaxed) runs in, for
/// each request and for `DFS_USE_DTX` set in helper processes.
fn mount_consistency_on_a_relaxed_container() {
    let (e, dfs, base) = setup();
    assert_eq!(dfs.requested_consistency(), Consistency::Auto);
    assert_eq!(dfs.effective_consistency(), EffectiveConsistency::NoDtx);
    let relaxed = connect_mode(&e, Consistency::Relaxed);
    assert_eq!(relaxed.effective_consistency(), EffectiveConsistency::NoDtx);
    let balanced = connect_mode(&e, Consistency::Balanced);
    assert_eq!(balanced.requested_consistency(), Consistency::Balanced);
    assert_eq!(balanced.effective_consistency(), EffectiveConsistency::Dtx);
    // Three requests are three mounts of one container.
    assert_ne!(dfs.generation(), balanced.generation());
    assert_ne!(dfs.generation(), relaxed.generation());
    balanced.write(&format!("{base}/b"), b"balanced").unwrap();
    assert_eq!(dfs.read(&format!("{base}/b")).unwrap(), b"balanced");
    // The variable overrides the request on a container created relaxed.
    for (value, request, want) in [
        ("0", "balanced", "nodtx"),
        ("1", "auto", "dtx"),
        ("00", "balanced", "nodtx"),
        ("0 ", "auto", "dtx"),
    ] {
        assert!(
            run_helper(
                "mount_mode",
                &[
                    ("DFS_USE_DTX", value),
                    ("RUST_DAOS_HELPER_REQUEST", request),
                    ("RUST_DAOS_HELPER_WANT", want),
                ],
            ),
            "DFS_USE_DTX={value:?} {request}"
        );
    }
    // The container itself was created relaxed, whatever a mount asks for.
    assert_eq!(
        balanced.attributes().unwrap().consistency,
        Consistency::Relaxed
    );
    relaxed.close(T).unwrap();
    balanced.close(T).unwrap();
    // The answers stay after the unmount.
    assert_eq!(balanced.effective_consistency(), EffectiveConsistency::Dtx);
    finish(dfs, &base);
}

fn dfs_errno(r: Result<(), Error>, op: &str) -> i32 {
    match r {
        Err(Error::Dfs { op: got, errno, .. }) if got == op => errno,
        other => panic!("{other:?}"),
    }
}

fn is_unsupported(r: Result<(), Error>) -> bool {
    match r {
        Err(Error::Unsupported { what, .. }) => {
            println!("unsupported: {what}");
            true
        }
        other => {
            println!("not refused: {other:?}");
            false
        }
    }
}

fn sorted_names(dfs: &Dfs, dir: &str) -> Vec<String> {
    let mut v: Vec<String> = dfs
        .read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    v.sort();
    v
}

/// Moves of files and directories on a mount without a distributed
/// transaction and on one with it.
fn rename_files_and_directories() {
    let (e, plain, base) = setup();
    assert_eq!(plain.effective_consistency(), EffectiveConsistency::NoDtx);
    let at = |rest: &str| format!("{base}/{rest}");
    let data = pattern(300_000, 7);
    plain.write(&at("a/one"), &data).unwrap();
    plain.create_dir(&at("b")).unwrap();
    // A file to a fresh name in another directory, without a transaction. It
    // keeps the time of its last write.
    let written = plain.metadata(&at("a/one")).unwrap().modified();
    std::thread::sleep(Duration::from_millis(50));
    plain.rename(&at("a/one"), &at("b/uno")).unwrap();
    assert_eq!(plain.read(&at("b/uno")).unwrap(), data);
    let moved = plain.metadata(&at("b/uno")).unwrap();
    assert_eq!(moved.modified(), written, "the time of the last write");
    assert_eq!(sorted_names(&plain, &at("a")), Vec::<String>::new());
    assert_eq!(sorted_names(&plain, &at("b")), ["uno"]);
    assert!(plain.metadata(&at("a/one")).unwrap_err().is_not_found());
    // A replace and a directory move are refused there, before any change.
    plain.write(&at("b/other"), b"other").unwrap();
    assert!(is_unsupported(plain.rename(&at("b/uno"), &at("b/other"))));
    assert!(is_unsupported(plain.rename_dir(&at("a"), &at("moved"))));
    assert_eq!(plain.read(&at("b/other")).unwrap(), b"other");
    assert!(plain.exists(&at("a")).unwrap());

    let dtx = connect_mode(&e, Consistency::Balanced);
    assert_eq!(dtx.effective_consistency(), EffectiveConsistency::Dtx);
    // A replace with a reader on the destination and one on the source.
    let on_dst = dtx.open(&at("b/other")).unwrap();
    let on_src = dtx.open(&at("b/uno")).unwrap();
    let mut buf = vec![0u8; 16];
    assert_eq!(on_dst.read_at(&mut buf, 0).unwrap(), 5);
    dtx.rename(&at("b/uno"), &at("b/other")).unwrap();
    let got = on_dst.read_at(&mut buf, 0);
    let size = on_dst.size();
    println!("reader of the replaced destination: read {got:?}, size {size:?}");
    assert_eq!(got.unwrap(), 0, "the old destination reads as empty");
    assert_eq!(dtx.read(&at("b/other")).unwrap(), data);
    assert!(!dtx.exists(&at("b/uno")).unwrap());
    let mut all = vec![0u8; data.len()];
    on_src.read_exact_at(&mut all, 0).unwrap();
    assert_eq!(all, data, "the reader of the source keeps its object");
    assert_eq!(on_src.size().unwrap(), data.len() as u64);
    let meta = on_src.metadata();
    println!("metadata through the handle opened before the move: {meta:?}");
    assert_eq!(meta.unwrap_err().raw_os_error(), Some(libc::ENOENT));
    on_src.close().unwrap();
    on_dst.close().unwrap();
    // The same entry twice.
    dtx.rename(&at("b/other"), &at("b/other")).unwrap();
    dtx.rename(&at("b/other"), &at("b/./other")).unwrap();
    plain.rename(&at("b/other"), &at("b/other")).unwrap();
    dtx.rename_dir(&at("b"), &at("b")).unwrap();
    assert_eq!(dtx.read(&at("b/other")).unwrap(), data);

    // Directories. The first mount caches the directory that will move.
    plain.write(&at("tree/in/f"), b"deep").unwrap();
    plain.metadata(&at("tree/in/f")).unwrap();
    dtx.rename_dir(&at("tree"), &at("tree2")).unwrap();
    assert_eq!(dtx.read(&at("tree2/in/f")).unwrap(), b"deep");
    let stale = plain.metadata(&at("tree/in/f"));
    println!("old path through the mount that had cached it: {stale:?}");
    assert!(stale.unwrap_err().is_not_found());
    assert_eq!(plain.read(&at("tree2/in/f")).unwrap(), b"deep");
    dtx.create_dir(&at("empty")).unwrap();
    dtx.rename_dir(&at("tree2"), &at("empty")).unwrap();
    assert_eq!(dtx.read(&at("empty/in/f")).unwrap(), b"deep");
    assert!(!dtx.exists(&at("tree2")).unwrap());
    // What libdfs would allow and the crate refuses.
    assert_eq!(
        dfs_errno(dtx.rename_dir(&at("empty"), &at("b/other")), "rename"),
        libc::ENOTDIR
    );
    assert_eq!(
        dfs_errno(dtx.rename(&at("b/other"), &at("empty")), "rename"),
        libc::EISDIR
    );
    assert_eq!(
        dfs_errno(
            dtx.rename_dir(&at("empty"), &at("empty/in/below")),
            "rename"
        ),
        libc::EINVAL
    );
    let e2 = dtx.rename_dir(&at("a"), &at("empty")).unwrap_err();
    println!("a directory over a directory with entries: {e2}");
    assert_eq!(e2.raw_os_error(), Some(libc::ENOTEMPTY));
    assert_eq!(dtx.read(&at("empty/in/f")).unwrap(), b"deep");
    assert_eq!(dtx.read(&at("b/other")).unwrap(), data);
    assert!(dtx.exists(&at("a")).unwrap());

    // The two names that a replace left just now. The servers of DAOS 2.6
    // and 2.8 take them for absent in some requests for a while; the crate
    // neither puts something else in their place nor empties them.
    for (name, mount) in [("plain", &plain), ("dtx", &dtx)] {
        let mut create = OpenOptions::new();
        let f = mount
            .open_with(&at("b/other"), create.write(true).create(true))
            .unwrap();
        assert_eq!(f.size().unwrap(), data.len() as u64, "{name}");
        f.close().unwrap();
        for path in [at("b/other"), at("empty")] {
            let mut new = OpenOptions::new();
            let e = mount.open_with(&path, new.write(true).create_new(true));
            assert!(e.unwrap_err().is_already_exists(), "{name} {path}");
            let e = mount.create_dir(&path);
            assert!(e.unwrap_err().is_already_exists(), "{name} {path}");
        }
        mount.create_dir_all(&at("empty")).unwrap();
        assert_eq!(mount.read(&at("b/other")).unwrap(), data, "{name}");
        assert_eq!(mount.read(&at("empty/in/f")).unwrap(), b"deep", "{name}");
        // The defaults of such a directory cannot be set for a while.
        let mut chunk = DirDefaults::default();
        chunk.chunk_size = Some(64 << 10);
        let set = mount.set_dir_defaults(&at("empty"), &chunk);
        println!("defaults of a directory that replaced another, {name}: {set:?}");
        if before_2_6_4() {
            assert!(is_unsupported(set));
        } else if set.is_err() {
            assert_eq!(dfs_errno(set, "dfs_obj_set_chunk_size"), libc::ENOENT);
        }
    }
    let moved = plain.rename(&at("b/other"), &at("b/another"));
    println!("move of a replaced file without a transaction: {moved:?}");
    if moved.is_ok() {
        dtx.rename(&at("b/another"), &at("b/other")).unwrap();
    } else {
        assert!(is_unsupported(moved));
        assert!(!dtx.exists(&at("b/another")).unwrap());
    }
    for (path, is_dir) in [(at("b/other"), false), (at("empty"), true)] {
        let through_plain = if is_dir {
            plain.remove_dir_all(&path)
        } else {
            plain.remove_file(&path)
        };
        println!("removal of a replaced entry without a transaction: {through_plain:?}");
        if through_plain.is_err() {
            assert!(is_unsupported(through_plain));
            if !is_dir {
                assert_eq!(dtx.read(&path).unwrap(), data, "the file kept its content");
            }
            dtx.remove_all(&path).unwrap();
        }
        assert!(!plain.exists(&path).unwrap());
    }
    dtx.close(T).unwrap();
    finish(plain, &base);
}

/// Remove the file `path` when it is there and create it when it is not, for
/// four seconds. The number of removals, of those that came too late, and of
/// those that ended with `EAGAIN`, as with another new file at each attempt.
fn remove_and_create(dfs: &Dfs, path: &str) -> (u32, u32, u32) {
    let (mut removed, mut gone, mut again) = (0, 0, 0);
    let end = Instant::now() + Duration::from_secs(4);
    while Instant::now() < end {
        let mut new = OpenOptions::new();
        match dfs.open_with(path, new.write(true).create_new(true)) {
            Ok(f) => f.close().unwrap(),
            Err(e) if e.is_already_exists() => match dfs.remove_file(path) {
                Ok(()) => removed += 1,
                Err(e) if e.is_not_found() => gone += 1,
                Err(Error::Dfs {
                    op: "dfs_remove",
                    errno: libc::EAGAIN,
                    ..
                }) => again += 1,
                Err(e) => panic!("{e}"),
            },
            Err(e) => panic!("{e}"),
        }
    }
    (removed, gone, again)
}

/// Clients without a transaction that keep removing and creating one name: an
/// entry that was made anew is not taken for one that a replace left. First
/// threads of one mount, then processes with a mount of their own.
fn clients_that_share_a_name() {
    let (_e, plain, base) = setup();
    assert_eq!(plain.effective_consistency(), EffectiveConsistency::NoDtx);
    let path = format!("{base}/one");
    let counts: Vec<_> = thread::scope(|s| {
        let running: Vec<_> = (0..4)
            .map(|_| s.spawn(|| remove_and_create(&plain, &path)))
            .collect();
        running.into_iter().map(|t| t.join().unwrap()).collect()
    });
    println!("removed, already gone, EAGAIN, by each thread: {counts:?}");
    assert!(counts.iter().any(|(removed, ..)| *removed > 0));
    let helper = || {
        let out = helper_output("remove_and_create", &[("RUST_DAOS_HELPER_PATH", &path)]);
        let out = out.expect("the helper succeeds");
        let counts = out.lines().find_map(|l| l.strip_prefix("counts "));
        let counts = counts.expect("the helper prints its counts").split(' ');
        counts.map(|n| n.parse().unwrap()).collect::<Vec<u32>>()
    };
    let counts: Vec<_> = thread::scope(|s| {
        let running: Vec<_> = (0..4).map(|_| s.spawn(helper)).collect();
        running.into_iter().map(|t| t.join().unwrap()).collect()
    });
    println!("removed, already gone, EAGAIN, by each process: {counts:?}");
    assert!(counts.iter().any(|c| c[0] > 0));
    finish(plain, &base);
}

/// The objects of the files below a removed directory are empty: the
/// recursion of libdfs before DAOS 2.6.5 left some of them with their data.
fn remove_dir_all_empties_every_file() {
    let (e, plain, base) = setup();
    let dtx = connect_mode(&e, Consistency::Balanced);
    let c = plain.container_handle().unwrap();
    let keys = |id: daos::ObjectId| {
        let o = c.object(id, daos::obj::OpenMode::ReadOnly).unwrap();
        o.dkeys().unwrap().inspect(|k| assert!(k.is_ok())).count()
    };
    for (name, dfs) in [("plain", &plain), ("dtx", &dtx)] {
        let top = format!("{base}/{name}");
        let mut ids = Vec::new();
        for i in 0..60usize {
            // Names of different lengths, in three directories.
            let long = "abcdefghijklmnopqrstuvwxyz".split_at(i % 17).0;
            let path = format!("{top}/d{}/{long}{i}", i % 3);
            dfs.write(&path, &pattern(4096, i as u8)).unwrap();
            ids.push(dfs.layout(&path).unwrap().object_id);
        }
        assert!(ids.iter().all(|id| keys(*id) > 0));
        dfs.create_dir_all(&format!("{top}/deep/er")).unwrap();
        let t0 = Instant::now();
        dfs.remove_dir_all(&top).unwrap();
        println!("remove_dir_all of 60 files, {name}: {:?}", t0.elapsed());
        assert!(!dfs.exists(&top).unwrap());
        let left = ids.iter().filter(|id| keys(**id) > 0).count();
        assert_eq!(left, 0, "{name}: files that still hold data");
    }
    drop(c); // a close would end the mounts of the connection too
    dtx.close(T).unwrap();
    finish(plain, &base);
}

/// The listing with metadata against one `metadata` call per entry.
fn read_dir_plus_matches_metadata() {
    let (_e, dfs, base) = setup();
    let dir = format!("{base}/plus");
    dfs.create_dir(&dir).unwrap();
    assert_eq!(dfs.read_dir_plus(&dir).unwrap().count(), 0);
    // 300 entries: files of several sizes and modes, directories, and names
    // of more than one byte per character.
    for i in 0..300usize {
        let name = match i % 5 {
            0 => format!("이름-{i:03}"),
            1 => format!("é-{i:03}"),
            _ => format!("e{i:03}"),
        };
        let path = format!("{dir}/{name}");
        if i % 7 == 0 {
            dfs.create_dir(&path).unwrap();
            continue;
        }
        let mode = [0o644, 0o600, 0o640, 0o755][i % 4];
        let f = dfs
            .open_with(
                &path,
                OpenOptions::new().write(true).create_new(true).mode(mode),
            )
            .unwrap();
        f.write_all_at(&pattern(i * 37, i as u8), 0).unwrap();
        f.close().unwrap();
    }
    let t0 = Instant::now();
    let listed: Vec<(daos::DirEntry, daos::Metadata)> = dfs
        .read_dir_plus(&dir)
        .unwrap()
        .map(|e| e.unwrap())
        .collect();
    println!("read_dir_plus of 300 entries: {:?}", t0.elapsed());
    assert_eq!(listed.len(), 300);
    let mut names: Vec<Vec<u8>> = listed
        .iter()
        .map(|(e, _)| e.name_bytes().to_vec())
        .collect();
    names.sort();
    names.dedup();
    assert_eq!(names.len(), 300, "every name once");
    let t0 = Instant::now();
    let (mut files, mut dirs) = (0, 0);
    for (entry, plus) in &listed {
        let md = dfs.metadata(&entry.path()).unwrap();
        assert_eq!(plus.file_type(), md.file_type(), "{}", entry.path());
        assert_eq!(plus.len(), md.len(), "{}", entry.path());
        assert_eq!(plus.mode(), md.mode(), "{}", entry.path());
        assert_eq!(plus.modified(), md.modified(), "{}", entry.path());
        if md.is_dir() {
            dirs += 1;
        } else {
            files += 1;
        }
    }
    println!("300 metadata calls: {:?}", t0.elapsed());
    assert_eq!((files, dirs), (300 - 43, 43));
    let total: u64 = listed.iter().map(|(_, m)| m.len()).sum();
    let expected: u64 = (0..300u64).filter(|i| i % 7 != 0).map(|i| i * 37).sum();
    assert_eq!(total, expected);
    finish(dfs, &base);
}

/// Layouts by handle and by path.
fn layout_and_write_with() {
    use daos::ObjectClass;
    let (_e, dfs, base) = setup();
    let path = format!("{base}/plain");
    dfs.write(&path, &pattern(10_000, 3)).unwrap();
    let f = dfs.open(&path).unwrap();
    let by_handle = f.layout().unwrap();
    let by_path = dfs.layout(&path).unwrap();
    println!("layout of a file with the defaults of the container: {by_path:?}");
    assert_eq!(by_handle, by_path);
    assert!(!by_path.object_id.is_nil());
    assert_eq!(by_path.object_id.class(), by_path.object_class);
    assert!(by_path.chunk_size > 0);
    let geometry = by_path
        .object_id
        .geometry()
        .expect("a class of DAOS 2.6 or 2.8");
    println!("geometry: {geometry:?}");
    assert_eq!(geometry.groups, by_path.object_id.groups());
    assert!(geometry.groups >= 1 && geometry.shards_per_group >= 1);
    f.close().unwrap();
    let dir = dfs.layout(&base).unwrap();
    let root = dfs.layout("/").unwrap();
    println!("layout of the case directory: {dir:?}\nlayout of the root: {root:?}");
    assert_ne!(dir.object_id, root.object_id);
    assert!(dir.file_default_class.is_some() && root.dir_default_class.is_some());
    let attributes = dfs.attributes().unwrap();
    println!("attributes: {attributes:?}");
    assert_eq!(attributes.consistency, Consistency::Relaxed);
    assert_eq!(attributes.chunk_size, dir.chunk_size);

    // A file with a class and a chunk size of its own. The class has the
    // redundancy the container uses by default and one group, so it fits
    // whatever the pool looks like.
    let one_group = ObjectClass::from_id((by_path.object_class.id() >> 24) << 24 | 1);
    let mut wanted = CreateLayout::default();
    wanted.object_class = Some(one_group);
    wanted.chunk_size = Some(64 << 10);
    wanted.mode = Some(0o600);
    let made = format!("{base}/made/with/layout");
    let first = pattern(200_000, 5);
    dfs.write_with(&made, &first, &wanted).unwrap();
    assert_eq!(dfs.read(&made).unwrap(), first);
    let layout = dfs.layout(&made).unwrap();
    println!("layout of the file made with {wanted:?}: {layout:?}");
    assert_eq!(layout.object_class, one_group);
    assert_eq!(layout.chunk_size, 64 << 10);
    assert_eq!(layout.object_id.groups(), 1);
    assert_eq!(dfs.metadata(&made).unwrap().mode() & 0o7777, 0o600);
    // An overwrite with another class and chunk size replaces the bytes
    // and keeps the layout.
    let mut other = CreateLayout::default();
    other.object_class = Some(by_path.object_class);
    other.chunk_size = Some(1 << 20);
    let second = pattern(1_000, 6);
    dfs.write_with(&made, &second, &other).unwrap();
    assert_eq!(dfs.read(&made).unwrap(), second);
    assert_eq!(dfs.layout(&made).unwrap(), layout);
    assert_eq!(dfs.metadata(&made).unwrap().mode() & 0o7777, 0o600);
    // The class is one for a new file: a class the pool cannot place does
    // not keep the call from replacing the bytes of a file that exists.
    let mut unplaceable = CreateLayout::default();
    unplaceable.object_class = Some(ObjectClass::EC_16P2G1);
    let third = pattern(500, 9);
    dfs.write_with(&made, &third, &unplaceable).unwrap();
    assert_eq!(dfs.read(&made).unwrap(), third);
    assert_eq!(dfs.layout(&made).unwrap(), layout);
    // A new file with it is refused, and no name is left.
    let fresh = format!("{base}/made/never");
    match dfs.write_with(&fresh, b"x", &unplaceable) {
        Err(err) => {
            println!("a new file with a class the pool cannot place: {err}");
            assert!(!dfs.exists(&fresh).unwrap());
        }
        Ok(()) => {
            println!("this pool places EC 16+2: the refusal was not seen");
            let class = dfs.layout(&fresh).unwrap().object_class;
            assert_eq!(class, ObjectClass::EC_16P2G1);
        }
    }
    finish(dfs, &base);
}

/// Defaults of a directory that the mount has in its handle cache.
fn directory_defaults_on_a_warm_directory() {
    use daos::ObjectClass;
    let (_e, dfs, base) = setup();
    let dir = format!("{base}/defaults");
    let at = |rest: &str| format!("{dir}/{rest}");
    dfs.write(&at("old"), b"old").unwrap();
    // The mount now holds a handle of the directory.
    dfs.metadata(&at("old")).unwrap();
    let old = dfs.layout(&at("old")).unwrap();
    let before = dfs.layout(&dir).unwrap();
    println!("directory before: {before:?}");
    // A class with the redundancy the container uses and another group
    // count than its default, so that it fits the pool and shows.
    let default_class = before.file_default_class.unwrap();
    let groups = if old.object_id.groups() >= 2 { 2 } else { 1 };
    let class = ObjectClass::from_id((default_class.id() >> 24) << 24 | groups);
    let mut wanted = DirDefaults::default();
    wanted.object_class = Some(class);
    wanted.chunk_size = Some(128 << 10);
    if before_2_6_4() {
        assert!(is_unsupported(dfs.set_dir_defaults(&dir, &wanted)));
        assert!(is_unsupported(dfs.create_dir_with(&at("classed"), class)));
        assert!(!dfs.exists(&at("classed")).unwrap());
        assert_eq!(dfs.layout(&dir).unwrap(), before);
        return finish(dfs, &base);
    }
    dfs.set_dir_defaults(&dir, &wanted).unwrap();
    let after = dfs.layout(&dir).unwrap();
    println!("directory after {wanted:?}: {after:?}");
    assert_eq!(after.file_default_class, Some(class));
    assert_eq!(after.dir_default_class, Some(class));
    assert_eq!(after.chunk_size, 128 << 10);
    assert_eq!(after.object_id, before.object_id);
    // New entries have them; the older file does not change.
    dfs.write(&at("new"), b"new").unwrap();
    dfs.create_dir(&at("sub")).unwrap();
    let new = dfs.layout(&at("new")).unwrap();
    let sub = dfs.layout(&at("sub")).unwrap();
    println!("new file: {new:?}\nnew directory: {sub:?}");
    assert_eq!(new.object_class, class);
    assert_eq!(new.chunk_size, 128 << 10);
    assert_eq!(new.object_id.groups(), groups);
    assert_eq!(sub.object_class, class);
    assert_eq!(sub.file_default_class, Some(class));
    assert_eq!(sub.chunk_size, 128 << 10);
    assert_eq!(dfs.layout(&at("old")).unwrap(), old);
    assert_eq!(dfs.read(&at("old")).unwrap(), b"old");
    // The reset values bring the choice of the container back.
    let mut reset = DirDefaults::default();
    reset.object_class = Some(ObjectClass::UNKNOWN);
    reset.chunk_size = Some(0);
    dfs.set_dir_defaults(&dir, &reset).unwrap();
    let back = dfs.layout(&dir).unwrap();
    println!("directory after the reset: {back:?}");
    assert_eq!(back.chunk_size, before.chunk_size);
    dfs.write(&at("after-reset"), b"x").unwrap();
    assert_eq!(
        dfs.layout(&at("after-reset")).unwrap().chunk_size,
        before.chunk_size
    );
    // A directory made with a class of its own.
    dfs.create_dir_with(&at("classed"), class).unwrap();
    assert_eq!(dfs.layout(&at("classed")).unwrap().object_class, class);
    assert!(is_unsupported(
        dfs.create_dir_with(&at("ec"), ObjectClass::EC_2P1G1)
    ));
    assert!(!dfs.exists(&at("ec")).unwrap());
    // DAOS 2.6 would hand an erasure-code default on to sub-directories.
    if !daos::library_info().unwrap().has_connect_snap {
        let mut ec = DirDefaults::default();
        ec.object_class = Some(ObjectClass::EC_2P1G1);
        assert!(is_unsupported(dfs.set_dir_defaults(&dir, &ec)));
        assert_eq!(dfs.layout(&dir).unwrap(), back);
    }
    // The defaults of the root stay those of the container.
    let root = dfs.layout("/").unwrap();
    let mut chunk = DirDefaults::default();
    chunk.chunk_size = Some(64 << 10);
    assert!(is_unsupported(dfs.set_dir_defaults("/", &chunk)));
    assert!(is_unsupported(dfs.set_dir_defaults("/", &wanted)));
    dfs.set_dir_defaults("/", &DirDefaults::default()).unwrap();
    assert_eq!(dfs.layout("/").unwrap(), root);
    finish(dfs, &base);
}

/// Size and content of an open file, through its handle and through a new
/// open.
fn file_content(dfs: &Dfs, f: &daos::File) -> Vec<u8> {
    let size = f.size().unwrap() as usize;
    let mut through_handle = vec![0u8; size];
    f.read_exact_at(&mut through_handle, 0).unwrap();
    let reopened = dfs.read(f.path()).unwrap();
    assert!(through_handle == reopened, "handle and new open differ");
    assert_eq!(dfs.metadata(f.path()).unwrap().len(), size as u64);
    reopened
}

/// Resizes and punches on a file with chunks of 4 bytes and on one with
/// the chunk size of the container.
fn file_resize_and_punch() {
    let (_e, dfs, base) = setup();
    let open_new = |name: &str, chunk: u64, data: &[u8]| {
        let f = dfs
            .open_with(
                &format!("{base}/{name}"),
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create_new(true)
                    .chunk_size(chunk),
            )
            .unwrap();
        f.write_all_at(data, 0).unwrap();
        f
    };
    let f = open_new("four", 4, b"ABCDEFGH");
    assert_eq!(f.layout().unwrap().chunk_size, 4);
    if before_2_6_4() {
        assert!(is_unsupported(f.set_len(2)));
        assert!(is_unsupported(f.punch(2, 2)));
        assert_eq!(file_content(&dfs, &f), b"ABCDEFGH");
        f.close().unwrap();
        return finish(dfs, &base);
    }
    f.set_len(2).unwrap();
    assert_eq!(file_content(&dfs, &f), b"AB");
    f.set_len(6).unwrap();
    assert_eq!(file_content(&dfs, &f), b"AB\0\0\0\0");
    // Written again, so that both punches have data to remove.
    f.write_all_at(b"ABCDEFGH", 0).unwrap();
    assert_eq!(file_content(&dfs, &f), b"ABCDEFGH");
    f.punch(2, 2).unwrap();
    assert_eq!(file_content(&dfs, &f), b"AB\0\0EFGH");
    f.punch(6, 10).unwrap();
    assert_eq!(file_content(&dfs, &f), b"AB\0\0EF");
    // At the end, and empty ranges (which the crate does not send:
    // libdaos does not return from a punch of zero bytes inside a file):
    // nothing changes.
    f.punch(6, 1).unwrap();
    f.punch(3, 0).unwrap();
    f.punch(5, 0).unwrap();
    assert_eq!(file_content(&dfs, &f), b"AB\0\0EF");
    f.punch(2, u64::MAX - 1).unwrap();
    assert_eq!(file_content(&dfs, &f), b"AB");
    f.set_len(0).unwrap();
    assert_eq!(file_content(&dfs, &f), b"");
    f.set_len(4).unwrap();
    assert_eq!(file_content(&dfs, &f), b"\0\0\0\0");
    f.close().unwrap();

    // The chunk size of the container, across a chunk border.
    let data = pattern(3 << 20, 4);
    let big = open_new("default", 0, &data);
    let chunk = big.layout().unwrap().chunk_size;
    println!("chunk size of the container: {chunk}");
    big.set_len(2 * chunk + 2).unwrap();
    let kept = file_content(&dfs, &big);
    assert!(kept == data[..(2 * chunk + 2) as usize]);
    big.set_len(chunk + 2).unwrap();
    assert!(file_content(&dfs, &big) == data[..(chunk + 2) as usize]);
    // A hole over a chunk border, then growth: both read as zeros.
    big.punch(chunk - 3, 5).unwrap();
    big.set_len(chunk + 10).unwrap();
    let mut expected = data[..(chunk + 2) as usize].to_vec();
    expected[(chunk - 3) as usize..(chunk + 2) as usize].fill(0);
    expected.resize((chunk + 10) as usize, 0);
    assert!(file_content(&dfs, &big) == expected);
    big.close().unwrap();

    // Sizes one byte past the start of a chunk are refused, and nothing
    // is sent.
    let abc = open_new("abc", 0, b"ABC");
    assert!(is_unsupported(abc.set_len(1)));
    assert!(is_unsupported(abc.punch(1, 2)));
    assert!(is_unsupported(abc.set_len(chunk + 1)));
    assert!(matches!(
        abc.punch(0, u64::MAX),
        Err(Error::InvalidArgument(_))
    ));
    assert_eq!(file_content(&dfs, &abc), b"ABC");
    abc.close().unwrap();
    // A file opened read-only.
    let ro = dfs.open(&format!("{base}/abc")).unwrap();
    for r in [ro.set_len(2), ro.punch(0, 2)] {
        let e = r.unwrap_err();
        println!("on a file opened read-only: {e}");
        assert_eq!(e.raw_os_error(), Some(libc::EPERM), "{e}");
        assert!(e.is_permission_denied());
    }
    assert_eq!(dfs.read(&format!("{base}/abc")).unwrap(), b"ABC");
    ro.close().unwrap();
    finish(dfs, &base);
}

/// A link to the directory above, which `dfs_lookup` refuses.
fn links_to_the_parent_are_followed() {
    use std::os::unix::fs::symlink;
    needs_copy();
    let (e, dfs, base) = setup();
    let local = LocalDir::new("up");
    let local = &local.0;
    std::fs::create_dir_all(local.join("up/a/b")).unwrap();
    std::fs::write(local.join("up/a/one"), b"1").unwrap();
    symlink("..", local.join("up/a/b/up")).unwrap();
    copy_into(&e, &local.join("up"), &base);
    let link = format!("{base}/up/a/b/up");
    assert_eq!(dfs.file_type(&link).unwrap(), FileType::Symlink);
    let mut listed: Vec<String> = dfs
        .read_dir_plus(&link)
        .unwrap()
        .map(|e| e.unwrap().0.file_name().to_string_lossy().into_owned())
        .collect();
    listed.sort();
    assert_eq!(listed, ["b", "one"]);
    let mut defaults = DirDefaults::default();
    defaults.chunk_size = Some(256 << 10);
    let set = dfs.set_dir_defaults(&link, &defaults);
    let a = dfs.layout(&format!("{base}/up/a")).unwrap();
    if before_2_6_4() {
        assert!(is_unsupported(set));
    } else {
        set.unwrap();
        assert_eq!(a.chunk_size, 256 << 10);
    }
    assert_eq!(dfs.layout(&link).unwrap(), a);
    assert_eq!(sorted_names(&dfs, &link), ["b", "one"]);
    assert_eq!(dfs.read(&format!("{link}/one")).unwrap(), b"1");
    dfs.remove_file(&format!("{link}/one")).unwrap();
    assert_eq!(sorted_names(&dfs, &format!("{base}/up/a")), ["b"]);
    finish(dfs, &base);
}

/// Build a small local tree with symbolic links and copy it to
/// `<base>/tree` of the test container with `daos filesystem copy`, which
/// stores each link value as it is. Returns the path of the copy.
///
/// ```text
/// tree/data/f              a file
/// tree/dir                 an empty directory
/// tree/sub/rel       ->    ../data/f
/// tree/sub/abs       ->    <base>/tree/data/f
/// tree/sub/absdir    ->    <base>/tree/data
/// tree/sub/reldir    ->    ../data
/// tree/sub/dangling  ->    nowhere
/// ```
fn copy_link_tree(e: &Env, base: &str) -> String {
    use std::os::unix::fs::symlink;
    let local = LocalDir::new("links");
    let local = &local.0;
    let tree = local.join("tree");
    let copy = format!("{base}/tree");
    for dir in ["data", "dir", "sub"] {
        std::fs::create_dir_all(tree.join(dir)).unwrap();
    }
    std::fs::write(tree.join("data/f"), b"payload").unwrap();
    symlink("../data/f", tree.join("sub/rel")).unwrap();
    symlink(format!("{copy}/data/f"), tree.join("sub/abs")).unwrap();
    symlink(format!("{copy}/data"), tree.join("sub/absdir")).unwrap();
    symlink("../data", tree.join("sub/reldir")).unwrap();
    symlink("nowhere", tree.join("sub/dangling")).unwrap();
    copy_into(e, &tree, base);
    copy
}

/// A directory for local files that this case has made, removed at its end,
/// also when it fails.
struct LocalDir(std::path::PathBuf);

impl LocalDir {
    fn new(name: &str) -> LocalDir {
        let pid = std::process::id();
        for n in 0.. {
            let dir = std::env::temp_dir().join(format!("rust-daos-{name}-{pid}-{n}"));
            match std::fs::create_dir(&dir) {
                Ok(()) => return LocalDir(dir),
                // Left by an earlier run, or of somebody else.
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => panic!("{}: {e}", dir.display()),
            }
        }
        unreachable!()
    }
}

impl Drop for LocalDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Skip the case where [`copy_into`] cannot work, before it makes anything.
/// On DAOS 2.6.0 `daos filesystem copy` has no option for another DAOS system.
/// Later releases have one, but do not use it.
fn needs_copy() {
    if let Some(sys) = env().sys.filter(|s| s != "daos_server") {
        skip(&format!(
            "the copy tool uses the system of `daos_agent`, which may not be {sys} \
             (leave DAOS_SYS unset when it is)"
        ));
    }
    daos_tool(&["version"]);
}

/// Copy the local directory `src` into the directory `dir` of the test
/// container, below its own name. Entries with other names stay there.
fn copy_into(e: &Env, src: &std::path::Path, dir: &str) {
    let dst = format!("daos://{}/{}{dir}", e.pool, e.cont);
    let args = ["filesystem", "copy", "--dst", &dst, "--src"].map(OsStr::new);
    // Not a reason to skip the case, which has made its directory by now.
    let out =
        start_daos_tool(&[&args[..], &[src.as_os_str()]].concat()).expect("starting the daos tool");
    assert!(
        out.status.success(),
        "daos filesystem copy: {:?}\n{}{}",
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// A link on the paths of a live mount leads elsewhere from one call to the next.
/// The mount is not told of it.
fn a_replaced_link_leads_to_the_new_directory() {
    use std::os::unix::fs::symlink;
    needs_copy();
    let (e, dfs, base) = setup();
    let local = LocalDir::new("relink");
    let local = &local.0;
    let tree = local.join("t");
    for v in ["v1", "v2"] {
        std::fs::create_dir_all(tree.join(v).join("sub")).unwrap();
        std::fs::create_dir_all(tree.join(v).join("empty")).unwrap();
        for name in ["read", "removed", "written", "sub/removed"] {
            std::fs::write(tree.join(v).join(name), v).unwrap();
        }
    }
    symlink("v1", tree.join("current")).unwrap();
    copy_into(&e, &tree, &base);
    let at = |rest: &str| format!("{base}/t/{rest}");
    let names = |dir: &str| {
        let list = dfs.read_dir(&at(dir)).unwrap();
        let mut names: Vec<String> = list
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    };
    // The directories behind the link are in use.
    for name in ["read", "removed", "sub/removed"] {
        assert_eq!(dfs.read(&at(&format!("current/{name}"))).unwrap(), b"v1");
    }
    let before = names("v1");

    // The tool of DAOS makes the new link, in a process of its own.
    let other = connect_mode(&e, Consistency::Relaxed);
    other.remove_file(&at("current")).unwrap();
    other.close(T).unwrap();
    std::fs::remove_dir_all(&tree).unwrap();
    std::fs::create_dir_all(&tree).unwrap();
    symlink("v2", tree.join("current")).unwrap();
    copy_into(&e, &tree, &base);

    assert_eq!(dfs.read(&at("current/read")).unwrap(), b"v2");
    dfs.remove_file(&at("current/removed")).unwrap();
    dfs.remove_file(&at("current/sub/removed")).unwrap();
    dfs.remove_dir(&at("current/empty")).unwrap();
    dfs.write(&at("current/written"), b"new").unwrap();
    dfs.create_dir(&at("current/made")).unwrap();
    assert_eq!(names("v1"), before);
    assert_eq!(names("v1/sub"), ["removed"]);
    assert_eq!(dfs.read(&at("v1/written")).unwrap(), b"v1");
    assert_eq!(names("v2"), ["made", "read", "sub", "written"]);
    assert_eq!(names("current"), names("v2"));
    assert_eq!(names("v2/sub"), Vec::<String>::new());
    assert_eq!(dfs.read(&at("v2/written")).unwrap(), b"new");
    finish(dfs, &base);
}

/// Links that lead up, on to another link of the same directory and up again.
/// libdfs takes the second `..` from the wrong directory:
///
/// ```text
/// t/a/b/p    ->    ../q        that is t/a/q
/// t/a/q      ->    r           that is t/a/r
/// t/a/r      ->    ../z        that is t/z, and not t/a/z
/// ```
fn links_that_lead_up_twice() {
    use std::os::unix::fs::symlink;
    needs_copy();
    let (e, dfs, base) = setup();
    let local = LocalDir::new("up-twice");
    let tree = local.0.join("t");
    std::fs::create_dir_all(tree.join("a/b")).unwrap();
    for (dir, content) in [("z", "right"), ("a/z", "wrong")] {
        std::fs::create_dir_all(tree.join(dir)).unwrap();
        for name in ["read", "written", content] {
            std::fs::write(tree.join(dir).join(name), content).unwrap();
        }
    }
    std::fs::write(tree.join("z/removed"), "right").unwrap();
    // Of another kind, so that a look at it is noticed.
    std::fs::create_dir(tree.join("a/z/removed")).unwrap();
    symlink("../q", tree.join("a/b/p")).unwrap();
    symlink("r", tree.join("a/q")).unwrap();
    symlink("../z", tree.join("a/r")).unwrap();
    copy_into(&e, &tree, &base);
    let at = |rest: &str| format!("{base}/t/{rest}");
    let names = |dir: &str| sorted_names(&dfs, &at(dir));
    let through = "a/b/p";
    let wrong = names("a/z");
    let listed = names(through);
    let read = dfs.read(&at("a/b/p/read")).unwrap();
    dfs.write(&at("a/b/p/written"), b"over").unwrap();
    dfs.write(&at("a/b/p/created"), b"new").unwrap();
    dfs.remove_file(&at("a/b/p/removed")).unwrap();
    assert_eq!(names("a/z"), wrong);
    assert_eq!(listed, ["read", "removed", "right", "written"]);
    assert_eq!(read, b"right");
    assert_eq!(names("z"), ["created", "read", "right", "written"]);
    assert_eq!(dfs.read(&at("z/written")).unwrap(), b"over");
    assert_eq!(dfs.read(&at("z/created")).unwrap(), b"new");
    assert_eq!(dfs.read(&at("a/z/written")).unwrap(), b"wrong");
    let id = |path: &str| dfs.layout(&at(path)).unwrap().object_id;
    assert_eq!(id(through), id("z"));
    finish(dfs, &base);
}

/// `link/y` fails as `file/y` does when `link` leads to `file`. `dfs_lookup` can
/// corrupt the memory there.
fn a_link_to_a_file_is_no_directory() {
    needs_copy();
    let (e, dfs, base) = setup();
    let local = LocalDir::new("link-to-file");
    let tree = local.0.join("t");
    std::fs::create_dir_all(&tree).unwrap();
    std::fs::write(tree.join("file"), b"content").unwrap();
    std::os::unix::fs::symlink("file", tree.join("link")).unwrap();
    copy_into(&e, &tree, &base);
    let at = |rest: &str| format!("{base}/t/{rest}");
    assert_eq!(dfs.file_type(&at("link")).unwrap(), FileType::Symlink);
    let id = |name: &str| dfs.layout(&at(name)).unwrap().object_id;
    assert_eq!(id("link"), id("file"));
    for below in ["y", "y/z", "y/z/more"] {
        let answers = |name: &str| {
            let path = at(&format!("{name}/{below}"));
            assert!(!dfs.exists(&path).unwrap());
            [
                dfs.metadata(&path).map(drop),
                dfs.read(&path).map(drop),
                dfs.read_dir(&path).map(drop),
                dfs.layout(&path).map(drop),
                dfs.write(&path, b"new"),
                dfs.create_dir(&path),
                dfs.create_dir_all(&path),
                dfs.remove_file(&path),
                dfs.remove_dir_all(&path),
                dfs.rename(&at("file"), &path),
                dfs.rename(&path, &at("new")),
            ]
            .map(|answer| answer.unwrap_err().raw_os_error())
        };
        let (link, file) = (answers("link"), answers("file"));
        println!("{below}: {link:?}");
        assert_eq!(link, file, "{below}");
    }
    assert_eq!(sorted_names(&dfs, &at("")), ["file", "link"]);
    assert_eq!(dfs.read(&at("file")).unwrap(), b"content");
    finish(dfs, &base);
}

/// Another process moves a directory away and puts another one in its place,
/// while this one has handles of the old directories in its cache.
fn a_moved_directory_is_left_alone() {
    let (e, dfs, base) = setup();
    let names = |dfs: &Dfs, dir: &str| {
        let list = dfs.read_dir(dir).unwrap();
        let mut names: Vec<String> = list
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    };
    // Each call has a tree of its own: the first one that finds the new
    // directory drops the handles of the old one.
    type Call = fn(&Dfs, &str) -> daos::Result<()>;
    let calls: [(&str, Call, &[&str]); 6] = [
        (
            "remove_file",
            |d, p| d.remove_file(&format!("{p}/f")),
            &["d"],
        ),
        // The old directory has a directory of this name.
        (
            "other_kind",
            |d, p| d.remove_file(&format!("{p}/f")),
            &["d"],
        ),
        ("remove_all", |d, p| d.remove_all(&format!("{p}/f")), &["d"]),
        (
            "remove_dir_all",
            |d, p| d.remove_dir_all(&format!("{p}/d")),
            &["f"],
        ),
        (
            "write",
            |d, p| d.write(&format!("{p}/f"), b"new"),
            &["d", "f"],
        ),
        (
            "create_dir",
            |d, p| d.create_dir(&format!("{p}/made")),
            &["d", "f", "made"],
        ),
    ];
    // A mount of its own, without anything in its cache.
    let other = connect_mode(&e, Consistency::Balanced);
    for (name, call, left) in calls {
        let at = |rest: &str| format!("{base}/{name}/{rest}");
        let old = [if name == "other_kind" { "f/in" } else { "f" }, "d/a/b"];
        for (v, files) in [("v1", old), ("v2", ["f", "d/a/b"])] {
            for file in files {
                let path = at(&format!("{v}/p/{file}"));
                dfs.write(&path, v.as_bytes()).unwrap();
            }
        }
        for file in old {
            assert_eq!(dfs.read(&at(&format!("v1/p/{file}"))).unwrap(), b"v1");
        }
        for (from, to) in [("v1", "old"), ("v2", "v1")] {
            assert!(run_helper(
                "move_dir",
                &[
                    ("RUST_DAOS_HELPER_PATH", &at(from)),
                    ("RUST_DAOS_HELPER_TO", &at(to)),
                ],
            ));
        }
        call(&dfs, &at("v1/p")).unwrap_or_else(|e| panic!("{name}: {e}"));

        assert_eq!(names(&other, &at("old/p")), ["d", "f"], "{name}");
        for file in old {
            let path = at(&format!("old/p/{file}"));
            assert_eq!(other.read(&path).unwrap(), b"v1", "{name}");
        }
        assert_eq!(names(&other, &at("v1/p")), left, "{name}");
        if left.contains(&"f") {
            let expected: &[u8] = if name == "write" { b"new" } else { b"v2" };
            assert_eq!(other.read(&at("v1/p/f")).unwrap(), expected, "{name}");
        }
    }
    other.close(T).unwrap();
    finish(dfs, &base);
}

/// Entry types of a tree with symbolic links, by path and from a listing.
fn links_types_and_layout() {
    needs_copy();
    let (e, dfs, base) = setup();
    let tree = copy_link_tree(&e, &base);
    let at = |rest: &str| format!("{tree}/{rest}");
    for (rest, want) in [
        ("data/f", FileType::File),
        ("data", FileType::Dir),
        ("dir", FileType::Dir),
        ("sub/rel", FileType::Symlink),
        ("sub/abs", FileType::Symlink),
        ("sub/absdir", FileType::Symlink),
        ("sub/reldir", FileType::Symlink),
        ("sub/dangling", FileType::Symlink),
    ] {
        assert_eq!(dfs.file_type(&at(rest)).unwrap(), want, "{rest}");
        assert_eq!(dfs.try_file_type(&at(rest)).unwrap(), Some(want), "{rest}");
    }
    assert_eq!(dfs.file_type("/").unwrap(), FileType::Dir);
    assert_eq!(dfs.try_file_type(&at("missing")).unwrap(), None);
    assert_eq!(dfs.try_file_type(&at("missing/below")).unwrap(), None);
    let e2 = dfs.file_type(&at("sub/dangling/x")).unwrap_err();
    println!("a dangling link used as a directory: {e2}");

    // The same answers from a listing, by the bytes of each name.
    let types_in = |dir: &str| {
        let mut listing = dfs.read_dir(&at(dir)).unwrap();
        let entries: Vec<daos::DirEntry> = listing.by_ref().map(|e| e.unwrap()).collect();
        let mut found: Vec<(String, FileType)> = entries
            .iter()
            .map(|e| {
                (
                    e.file_name().to_string_lossy().into_owned(),
                    listing.file_type_of(e).unwrap(),
                )
            })
            .collect();
        found.sort_by(|a, b| a.0.cmp(&b.0));
        found
    };
    let named = |names: &[(&str, FileType)]| -> Vec<(String, FileType)> {
        names.iter().map(|(n, t)| (n.to_string(), *t)).collect()
    };
    assert_eq!(
        types_in(""),
        named(&[
            ("data", FileType::Dir),
            ("dir", FileType::Dir),
            ("sub", FileType::Dir)
        ])
    );
    assert_eq!(types_in("data"), named(&[("f", FileType::File)]));
    assert_eq!(
        types_in("sub"),
        named(&[
            ("abs", FileType::Symlink),
            ("absdir", FileType::Symlink),
            ("dangling", FileType::Symlink),
            ("rel", FileType::Symlink),
            ("reldir", FileType::Symlink),
        ])
    );

    // Moves: a link itself is not moved, and links in the directories of a
    // path are followed when the crate looks for a directory below itself.
    let dtx = connect_mode(&e, Consistency::Balanced);
    assert_eq!(dtx.effective_consistency(), EffectiveConsistency::Dtx);
    assert!(is_unsupported(dtx.rename(&at("sub/rel"), &at("sub/rel2"))));
    assert!(is_unsupported(
        dtx.rename_dir(&at("sub/reldir"), &at("sub/reldir2"))
    ));
    assert!(is_unsupported(dfs.rename(&at("sub/dangling"), &at("d2"))));
    for through in ["sub/reldir/new", "sub/absdir/new"] {
        assert_eq!(
            dfs_errno(dtx.rename_dir(&at("data"), &at(through)), "rename"),
            libc::EINVAL,
            "{through}"
        );
    }
    // The same file through a relative and an absolute link in its path.
    dtx.rename(&at("data/f"), &at("sub/reldir/f")).unwrap();
    dtx.rename(&at("sub/absdir/f"), &at("data/f")).unwrap();
    // A file moved through such links arrives in the real directory.
    dtx.rename(&at("data/f"), &at("sub/absdir/g")).unwrap();
    assert_eq!(dtx.read(&at("data/g")).unwrap(), b"payload");
    dtx.rename(&at("sub/reldir/g"), &at("dir/f")).unwrap();
    assert_eq!(dtx.read(&at("dir/f")).unwrap(), b"payload");
    dtx.rename(&at("dir/f"), &at("data/f")).unwrap();
    assert_eq!(types_in("data"), named(&[("f", FileType::File)]));
    dtx.close(T).unwrap();

    // Layout through links. The crate resolves the path itself, so a link
    // with an absolute value works below the root directory too.
    let file = dfs.layout(&at("data/f")).unwrap();
    println!("layout of the file: {file:?}");
    assert!(!file.object_id.is_nil());
    assert_eq!(file.object_id.class(), file.object_class);
    assert_eq!(
        (file.dir_default_class, file.file_default_class),
        (None, None)
    );
    for through in ["sub/abs", "sub/rel", "sub/absdir/f", "sub/reldir/f"] {
        assert_eq!(dfs.layout(&at(through)).unwrap(), file, "{through}");
    }
    let dir = dfs.layout(&at("data")).unwrap();
    println!("layout of the directory: {dir:?}");
    assert!(dir.dir_default_class.is_some() && dir.file_default_class.is_some());
    for through in ["sub/absdir", "sub/reldir"] {
        assert_eq!(dfs.layout(&at(through)).unwrap(), dir, "{through}");
    }
    let dangling = dfs.layout(&at("sub/dangling")).unwrap_err();
    assert!(
        matches!(
            dangling,
            Error::Dfs {
                op: "layout",
                errno: libc::ENOENT,
                ..
            }
        ),
        "{dangling}"
    );
    // The calls that hand the last name to libdfs see the link itself.
    assert_eq!(
        dfs.metadata(&at("sub/abs")).unwrap().file_type(),
        FileType::Symlink
    );
    assert_eq!(
        dfs.metadata(&at("sub/dangling")).unwrap().file_type(),
        FileType::Symlink
    );
    for dir in ["sub/reldir", "sub/absdir"] {
        let path = at(&format!("{dir}/f"));
        assert_eq!(dfs.read(&path).unwrap(), b"payload");
        assert!(dfs.metadata(&path).unwrap().is_file());
        assert_eq!(sorted_names(&dfs, &at(dir)), ["f"]);
    }
    finish(dfs, &base);
}

fn helper_mount_mode() {
    let e = env();
    unsafe { daos::init(&InitOptions::default()) }.unwrap();
    let request = match std::env::var("RUST_DAOS_HELPER_REQUEST").unwrap().as_str() {
        "auto" => Consistency::Auto,
        "relaxed" => Consistency::Relaxed,
        "balanced" => Consistency::Balanced,
        other => panic!("{other}"),
    };
    let want = match std::env::var("RUST_DAOS_HELPER_WANT").unwrap().as_str() {
        "dtx" => EffectiveConsistency::Dtx,
        "nodtx" => EffectiveConsistency::NoDtx,
        other => panic!("{other}"),
    };
    let dfs = connect_mode(&e, request);
    let got = dfs.effective_consistency();
    println!(
        "DFS_USE_DTX={:?} request {request:?}: {got:?}",
        std::env::var_os("DFS_USE_DTX")
    );
    dfs.close(T).unwrap();
    std::process::exit(i32::from(got != want));
}

fn helper_remove_and_create() {
    let e = env();
    unsafe { daos::init(&InitOptions::default()) }.unwrap();
    let dfs = connect(&e, false);
    assert_eq!(dfs.effective_consistency(), EffectiveConsistency::NoDtx);
    let p = std::env::var("RUST_DAOS_HELPER_PATH").unwrap();
    let (removed, gone, again) = remove_and_create(&dfs, &p);
    dfs.close(T).unwrap();
    println!("counts {removed} {gone} {again}");
    assert!(removed + gone + again > 0);
}

fn helper_remove_recreate() {
    let e = env();
    unsafe { daos::init(&InitOptions::default()) }.unwrap();
    let dfs = connect(&e, false);
    let p = std::env::var("RUST_DAOS_HELPER_PATH").unwrap();
    dfs.remove_all(&p).unwrap();
    dfs.create_dir(&p).unwrap();
    dfs.close(T).unwrap();
}

/// Six threads read without a pause until the process ends.
fn helper_exit_while_reading() {
    let e = env();
    unsafe { daos::init(&InitOptions::default()) }.unwrap();
    let dfs = connect(&e, false);
    let p = std::env::var("RUST_DAOS_HELPER_PATH").unwrap();
    let (tx, rx) = mpsc::channel();
    for t in 0..6u64 {
        let (file, tx) = (dfs.open(&p).unwrap(), tx.clone());
        thread::spawn(move || {
            let mut buf = vec![0u8; 4 << 20];
            file.read_at(&mut buf, 0).unwrap();
            tx.send(()).unwrap();
            let mut i = t;
            loop {
                let _ = file.read_at(&mut buf, (i % 8) << 22);
                i += 1;
            }
        });
    }
    for _ in 0..6 {
        rx.recv().unwrap();
    }
    thread::sleep(Duration::from_millis(100));
    std::process::exit(0);
}

fn helper_create() {
    let e = env();
    unsafe { daos::init(&InitOptions::default()) }.unwrap();
    let dfs = connect(&e, false);
    let p = std::env::var("RUST_DAOS_HELPER_PATH").unwrap();
    dfs.write(&p, b"new").unwrap();
    dfs.close(T).unwrap();
}

fn helper_move_dir() {
    let e = env();
    unsafe { daos::init(&InitOptions::default()) }.unwrap();
    let dfs = connect_mode(&e, Consistency::Balanced);
    let path = |name: &str| std::env::var(name).unwrap();
    dfs.rename_dir(&path("RUST_DAOS_HELPER_PATH"), &path("RUST_DAOS_HELPER_TO"))
        .unwrap();
    dfs.close(T).unwrap();
}

fn helper_exists() {
    let e = env();
    unsafe { daos::init(&InitOptions::default()) }.unwrap();
    let dfs = connect(&e, false);
    let p = std::env::var("RUST_DAOS_HELPER_PATH").unwrap();
    let found = dfs.exists(&p).unwrap();
    dfs.close(T).unwrap();
    std::process::exit(i32::from(!found));
}

fn cleanup_root() {
    let e = env();
    unsafe { daos::init(&InitOptions::default()) }.unwrap();
    let dfs = connect(&e, false);
    match dfs.remove_all(ROOT) {
        Ok(()) => println!("removed {ROOT}"),
        Err(err) if err.is_not_found() => println!("{ROOT} already absent"),
        Err(err) => panic!("{err}"),
    }
    assert!(!dfs.exists(ROOT).unwrap());
    dfs.close(T).unwrap();
}

// ---------------------------------------------------------------------------
// Event queues (feature `eq`)

/// Passes when the suite was built with feature `eq`. Without it the case
/// is skipped, or fails with `RUST_DAOS_REQUIRE_EQ=1`, so that a run built
/// without the feature cannot pass as a run of the queue cases.
fn eq_cases_are_built() {
    #[cfg(feature = "eq")]
    println!("the event queue cases are built");
    #[cfg(not(feature = "eq"))]
    {
        if std::env::var("RUST_DAOS_REQUIRE_EQ").as_deref() == Ok("1") {
            panic!("RUST_DAOS_REQUIRE_EQ=1 but the suite was built without feature `eq`");
        }
        skip("the suite was built without feature `eq`");
    }
}

#[cfg(feature = "eq")]
mod queues {
    use super::*;
    use std::collections::VecDeque;
    use std::ffi::{c_char, c_int, c_void, CStr, CString};
    use std::path::PathBuf;
    use std::process::{Command, Stdio};
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

    use daos::eq::{Eq, EqOptions, EqStats, IoBuf, IoBufMut, Reaper, Waited};
    use daos::OpenOptions;

    const K: usize = 4096;
    const M: usize = 1 << 20;

    /// Operations of the stress parts (`RUST_DAOS_EQ_OPS`, 2,000 by default).
    fn ops() -> usize {
        std::env::var("RUST_DAOS_EQ_OPS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(2000)
    }

    /// The bytes at `offset..offset + len` of a file written with `seed`.
    fn pat(offset: u64, len: usize, seed: u8) -> Vec<u8> {
        (0..len as u64)
            .map(|i| ((offset + i).wrapping_mul(2_654_435_761) >> 13) as u8 ^ seed)
            .collect()
    }

    /// The client log of this case, when `RUST_DAOS_EQ_LOG_DIR` is set.
    fn log_file() -> Option<PathBuf> {
        let dir = std::env::var_os("RUST_DAOS_EQ_LOG_DIR")?;
        let case = std::env::var("RUST_DAOS_CASE").unwrap_or_default();
        Some(PathBuf::from(dir).join(format!("{case}-{}.log", std::process::id())))
    }

    /// The counts of the process when a case began.
    struct Start {
        queues_open: usize,
        queues_leaked: u64,
    }

    /// Before the runtime starts: a client log of this case alone at level
    /// WARN. Then init, connect and the case's directory.
    fn start() -> (Env, Dfs, String, Start) {
        if let Some(log) = log_file() {
            std::env::set_var("D_LOG_FILE", &log);
            std::env::set_var("D_LOG_MASK", "WARN");
        }
        let (e, dfs, base) = setup();
        let info = daos::library_info().unwrap();
        assert!(
            info.missing_symbols.is_empty(),
            "missing symbols: {:?}",
            info.missing_symbols
        );
        let s = daos::stats();
        let st = Start {
            queues_open: s.queues_open,
            queues_leaked: s.queues_leaked,
        };
        (e, dfs, base, st)
    }

    /// Make a queue and print which context it got, from what the client
    /// log gained during `Eq::new`: "shared" when the warning of the
    /// fallback to the global context was added, "own" when it was not,
    /// "unknown" without a log to read.
    fn queue(name: &str, o: &EqOptions) -> (Eq, &'static str) {
        let log = log_file();
        let before = log
            .as_ref()
            .and_then(|p| std::fs::metadata(p).ok())
            .map(|m| m.len() as usize);
        let q = Eq::new(o).unwrap_or_else(|e| panic!("{name}: Eq::new: {e}"));
        let ctx = match (&log, before) {
            (Some(p), Some(b)) => match std::fs::read(p) {
                Ok(t) if t.len() >= b => {
                    let added = String::from_utf8_lossy(&t[b..]);
                    if added.contains("Failed to create CART context") {
                        "shared"
                    } else {
                        "own"
                    }
                }
                _ => "unknown",
            },
            _ => "unknown",
        };
        println!("{name}: context: {ctx}");
        (q, ctx)
    }

    /// The checks at the end of every queue, then its close. `submitted`:
    /// the submits that returned `Ok` with a length above zero.
    fn end_queue(name: &str, q: &Eq, submitted: u64) -> EqStats {
        let t0 = Instant::now();
        while q.in_flight() > 0 && t0.elapsed() < T {
            thread::sleep(Duration::from_millis(1));
        }
        let s = q.stats();
        println!("{name}: {s:?}");
        println!(
            "{name}: claimed_at_submit {}, tests_beside_poll {}",
            s.claimed_at_submit, s.tests_beside_poll
        );
        assert_eq!(s.submitted, submitted, "{name}: submitted");
        assert_eq!(s.submitted, s.completed + s.failed, "{name}: reaped");
        assert_eq!(s.failed, 0, "{name}: failed");
        assert_eq!(s.poll_errors, 0, "{name}: poll_errors");
        assert_eq!(s.event_test_errors, 0, "{name}: event_test_errors");
        assert_eq!(s.fini_errors, 0, "{name}: fini_errors");
        assert_eq!(s.stuck, 0, "{name}: stuck");
        assert_eq!(q.in_flight(), 0, "{name}: in_flight");
        assert_eq!(q.abandoned(), 0, "{name}: abandoned");
        q.close(T).unwrap_or_else(|e| panic!("{name}: close: {e}"));
        s
    }

    /// After every queue of the case was closed.
    fn end(st: &Start) {
        let s = daos::stats();
        assert_eq!(s.queues_open, st.queues_open, "queues_open");
        assert_eq!(s.queues_leaked, st.queues_leaked, "queues_leaked");
    }

    fn done<T: std::fmt::Debug, B>(w: Waited<T, B>) -> (Result<T, Error>, B) {
        match w {
            Waited::Done(d) => (d.result, d.buf),
            Waited::Pending(_) => panic!("not completed within {T:?}"),
            Waited::Lost(e) => panic!("lost: {e}"),
        }
    }

    fn vm_rss() -> String {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|s| {
                s.lines()
                    .find(|l| l.starts_with("VmRSS:"))
                    .map(|l| l.split_whitespace().skip(1).collect::<Vec<_>>().join(" "))
            })
            .unwrap_or_else(|| "unknown".into())
    }

    /// Counts of the I/O through the queues of a case.
    #[derive(Default)]
    struct Calls {
        reads: u64,
        writes: u64,
    }

    /// `n` writes of `size` bytes on `qs` in turn with at most `depth` in
    /// flight, then reads of the same places and one read past the end.
    /// Each read is compared with a blocking read of the same range.
    #[allow(clippy::too_many_arguments)]
    fn file_round(
        dfs: &Dfs,
        path: &str,
        qs: &[Eq],
        sub: &mut [u64],
        calls: &mut Calls,
        depth: usize,
        size: usize,
        n: usize,
    ) {
        let seed = (size % 251) as u8;
        let file = dfs.create(path).unwrap();
        let mut ring = VecDeque::new();
        for i in 0..n {
            let k = i % qs.len();
            let off = (i * size) as u64;
            let op = qs[k]
                .write_at(&file, pat(off, size, seed), off)
                .unwrap_or_else(|r| panic!("write {i} of {size} bytes: {}", r.error));
            if size > 0 {
                sub[k] += 1;
                calls.writes += 1;
            }
            ring.push_back(op);
            if ring.len() >= depth {
                done(ring.pop_front().unwrap().wait(T)).0.unwrap();
            }
        }
        for op in ring.drain(..) {
            done(op.wait(T)).0.unwrap();
        }
        let len = (n * size) as u64;
        let check = |calls: &mut Calls, off: u64, op: daos::eq::Op<usize, Vec<u8>>| {
            let (got, buf) = done(op.wait(T));
            let got = got.unwrap();
            let mut twin = vec![0u8; size];
            let want = file.read_at(&mut twin, off).unwrap();
            if size > 0 {
                calls.reads += 1;
            }
            assert_eq!(got, want, "read of {size} bytes at {off}");
            assert_eq!(got, size.min(len.saturating_sub(off) as usize));
            assert!(buf[..got] == twin[..want], "read of {size} bytes at {off}");
            assert!(buf[..got] == pat(off, got, seed)[..], "read at {off}");
        };
        let mut ring = VecDeque::new();
        for i in 0..=n {
            let k = i % qs.len();
            let off = if i < n {
                (i * size) as u64
            } else {
                len.saturating_sub(size as u64 / 2)
            };
            let op = qs[k]
                .read_at(&file, vec![0u8; size], off)
                .unwrap_or_else(|r| panic!("read {i} of {size} bytes: {}", r.error));
            if size > 0 {
                sub[k] += 1;
                calls.reads += 1;
            }
            ring.push_back((off, op));
            if ring.len() >= depth {
                let (off, op) = ring.pop_front().unwrap();
                check(calls, off, op);
            }
        }
        for (off, op) in ring.drain(..) {
            check(calls, off, op);
        }
        file.close().unwrap();
        dfs.remove_file(path).unwrap();
    }

    /// Both reapers, one and four queues, depth 1, 64 and 256, the sizes of
    /// the blocking cases; the file counters rise by the calls made.
    pub(super) fn eq_file_io() {
        let (_e, dfs, base, st) = start();
        let io0 = daos::stats().io;
        let mut calls = Calls::default();
        let mut r = 0;
        for reaper in [Reaper::Thread, Reaper::Caller] {
            for nq in [1usize, 4] {
                let qs: Vec<Eq> = (0..nq)
                    .map(|i| {
                        queue(
                            &format!("{reaper:?} {i} of {nq}"),
                            &EqOptions::new().reaper(reaper),
                        )
                        .0
                    })
                    .collect();
                let mut sub = vec![0u64; nq];
                // (depth, size, operations)
                let mut rounds: Vec<(usize, usize, usize)> = Vec::new();
                for size in [0, 1, K, M - 1, M, M + 1] {
                    rounds.push((1, size, 4));
                }
                for size in [0, 1, K] {
                    rounds.push((64, size, 128));
                }
                rounds.push((256, K, 512));
                // One large round at depth 64 for two of the four
                // combinations, and 16 MiB plus 1 once: at most 64 MiB
                // stored and 256 MiB written by the case.
                match (reaper, nq) {
                    (Reaper::Thread, 1) => {
                        rounds.push((64, M - 1, 64));
                        rounds.push((1, 16 * M + 1, 1));
                    }
                    (Reaper::Caller, 4) => rounds.push((64, M, 64)),
                    _ => {}
                }
                for (depth, size, n) in rounds {
                    r += 1;
                    let path = format!("{base}/r{r}");
                    file_round(&dfs, &path, &qs, &mut sub, &mut calls, depth, size, n);
                }
                for (i, q) in qs.iter().enumerate() {
                    end_queue(&format!("{reaper:?} {i} of {nq}"), q, sub[i]);
                }
            }
        }
        let io1 = daos::stats().io;
        println!("file calls: {} reads, {} writes", calls.reads, calls.writes);
        assert_eq!(io1.file_read.calls - io0.file_read.calls, calls.reads);
        assert_eq!(io1.file_write.calls - io0.file_write.calls, calls.writes);
        end(&st);
        finish(dfs, &base);
    }

    /// Refused submits give the error of the blocking call and the buffer.
    pub(super) fn eq_file_refusals() {
        let (e, dfs, base, st) = start();
        let p = format!("{base}/f");
        dfs.write(&p, &pat(0, K, 1)).unwrap();
        let (q, _) = queue("refusals", &EqOptions::new());
        let wo = dfs.open_with(&p, OpenOptions::new().write(true)).unwrap();
        let twin = wo.read_at(&mut [0u8; 16], 0).unwrap_err();
        match q.read_at(&wo, vec![7u8; 16], 0) {
            Err(r) => {
                println!("read through a write-only handle: {}", r.error);
                assert_eq!(format!("{:?}", r.error), format!("{twin:?}"));
                assert_eq!(r.buf, vec![7u8; 16]);
            }
            Ok(op) => panic!("accepted: {op:?}"),
        }
        let ro = connect(&e, true);
        let f = ro.open(&p).unwrap();
        let twin = f.write_all_at(&[1u8; 16], 0).unwrap_err();
        match q.write_at(&f, vec![3u8; 16], 0) {
            Err(r) => {
                println!("write on a read-only mount: {}", r.error);
                assert_eq!(format!("{:?}", r.error), format!("{twin:?}"));
                assert_eq!(r.buf, vec![3u8; 16]);
            }
            Ok(op) => panic!("accepted: {op:?}"),
        }
        let s = end_queue("refusals", &q, 0);
        assert_eq!(s.rejected, 2);
        drop(f);
        drop(wo);
        ro.close(T).unwrap();
        assert_eq!(dfs.read(&p).unwrap(), pat(0, K, 1));
        end(&st);
        finish(dfs, &base);
    }

    /// Caller mode: nothing polls for a while, then the program does.
    pub(super) fn eq_caller_mode_progress() {
        let (_e, dfs, base, st) = start();
        let (q, _) = queue("caller", &EqOptions::new().reaper(Reaper::Caller));
        let file = dfs.create(&format!("{base}/f")).unwrap();
        let size = 64 << 10;
        let mut ops: VecDeque<_> = (0..64u64)
            .map(|i| {
                let off = i * size as u64;
                q.write_at(&file, pat(off, size, 2), off).unwrap()
            })
            .collect();
        thread::sleep(Duration::from_millis(200));
        match ops.pop_front().unwrap().wait(Duration::ZERO) {
            Waited::Pending(op) => {
                println!("wait(0): pending");
                done(op.wait(T)).0.unwrap();
            }
            Waited::Done(d) => {
                println!("wait(0): done");
                d.result.unwrap();
            }
            Waited::Lost(e) => panic!("lost: {e}"),
        }
        let t0 = Instant::now();
        while q.in_flight() > 0 {
            assert!(t0.elapsed() < T, "operations still in flight after {T:?}");
            q.poll(T).unwrap();
        }
        for op in ops {
            assert!(op.is_done());
            done(op.wait(T)).0.unwrap();
        }
        let mut back = vec![0u8; 64 * size];
        file.read_exact_at(&mut back, 0).unwrap();
        assert!(back == pat(0, 64 * size, 2));
        end_queue("caller", &q, 64);
        drop(file);
        end(&st);
        finish(dfs, &base);
    }

    /// Many queues at once, and many made and closed one after another.
    pub(super) fn eq_many_queues() {
        let (_e, dfs, base, st) = start();
        let file = dfs.create(&format!("{base}/f")).unwrap();
        let mut off = 0u64;
        let mut one = |q: &Eq| {
            let op = q.write_at(&file, pat(off, K, 6), off).unwrap();
            done(op.wait(T)).0.unwrap();
            off += K as u64;
        };
        let mut qs = Vec::new();
        for reaper in [Reaper::Thread, Reaper::Caller] {
            for i in 0..16 {
                let name = format!("{reaper:?} {i}");
                let (q, _) = queue(&name, &EqOptions::new().reaper(reaper));
                one(&q);
                qs.push((name, q));
            }
        }
        for (name, q) in &qs {
            end_queue(name, q, 1);
        }
        drop(qs);
        assert_eq!(daos::stats().queues_open, st.queues_open);
        for r in 0..100 {
            let reaper = if r % 2 == 0 {
                Reaper::Thread
            } else {
                Reaper::Caller
            };
            let name = format!("round {r}");
            let (q, _) = queue(&name, &EqOptions::new().reaper(reaper));
            one(&q);
            end_queue(&name, &q, 1);
            drop(q);
            assert_eq!(daos::stats().queues_open, st.queues_open, "round {r}");
        }
        let mut back = vec![0u8; off as usize];
        file.read_exact_at(&mut back, 0).unwrap();
        assert!(back == pat(0, off as usize, 6));
        drop(file);
        end(&st);
        finish(dfs, &base);
    }

    /// Every `Op` dropped right after its submit.
    pub(super) fn eq_abandon() {
        let (_e, dfs, base, st) = start();
        let n = ops();
        let (q, _) = queue("abandon", &EqOptions::new().max_in_flight(256));
        let file = dfs.create(&format!("{base}/f")).unwrap();
        println!("VmRSS before: {}", vm_rss());
        let mut full = 0u64;
        for i in 0..n {
            let off = (i * K) as u64;
            let mut buf = pat(off, K, 8);
            loop {
                match q.write_at(&file, buf, off) {
                    Ok(op) => {
                        drop(op);
                        break;
                    }
                    Err(r) if matches!(r.error, Error::QueueFull { .. }) => {
                        full += 1;
                        buf = r.buf;
                        thread::sleep(Duration::from_millis(1));
                    }
                    Err(r) => panic!("write {i}: {}", r.error),
                }
            }
        }
        let t0 = Instant::now();
        while q.in_flight() > 0 || q.abandoned() > 0 {
            assert!(
                t0.elapsed() < T,
                "in_flight {}, abandoned {}",
                q.in_flight(),
                q.abandoned()
            );
            thread::sleep(Duration::from_millis(5));
        }
        println!("VmRSS after: {}; submits refused as full: {full}", vm_rss());
        for i in (0..n).step_by(97) {
            let off = (i * K) as u64;
            let mut b = vec![0u8; K];
            file.read_exact_at(&mut b, off).unwrap();
            assert!(b == pat(off, K, 8), "write {i}");
        }
        end_queue("abandon", &q, n as u64);
        drop(file);
        end(&st);
        finish(dfs, &base);
    }

    /// `Eq::close(0)` while writes run: one of three outcomes.
    pub(super) fn eq_close_while_busy() {
        let (_e, dfs, base, st) = start();
        let (q, _) = queue("close while busy", &EqOptions::new());
        let file = dfs.create(&format!("{base}/f")).unwrap();
        let errors0 = daos::stats().deferred_release_errors;
        let mut ops: Vec<_> = (0..64u64)
            .map(|i| {
                let off = i * M as u64;
                q.write_at(&file, pat(off, M, 9), off).unwrap()
            })
            .collect();
        let mut submitted = 64;
        let stored = 64 * M;
        let outcome = match q.close(Duration::ZERO) {
            Ok(()) => "Ok".to_string(),
            Err(Error::Busy {
                async_in_flight, ..
            }) => {
                assert!(async_in_flight > 0);
                // The same bytes again inside the file, so nothing more is
                // stored and the order of the two writes does not matter.
                let off = 0;
                ops.push(q.write_at(&file, pat(off, K, 9), off).unwrap());
                submitted += 1;
                format!("Busy with async_in_flight {async_in_flight}")
            }
            Err(Error::TimedOut { op, .. }) => {
                assert_eq!(op, "daos_eq_destroy");
                match q.write_at(&file, vec![0u8; 16], 0) {
                    Err(r) => assert!(matches!(r.error, Error::Closed), "{}", r.error),
                    Ok(op) => panic!("accepted after the close: {op:?}"),
                }
                "TimedOut".to_string()
            }
            Err(e) => panic!("close(0): {e}"),
        };
        println!("close(0): {outcome}");
        for op in ops {
            done(op.wait(T)).0.unwrap();
        }
        file.close().unwrap();
        end_queue("close while busy", &q, submitted);
        let t0 = Instant::now();
        while daos::stats().deferred_pending > 0 {
            assert!(t0.elapsed() < T, "deferred work still pending");
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(daos::stats().deferred_release_errors, errors0);
        let back = dfs.read(&format!("{base}/f")).unwrap();
        assert!(back == pat(0, stored, 9));
        end(&st);
        finish(dfs, &base);
    }

    /// A buffer that records whether the thread that drops it made it.
    struct Tracked {
        data: Vec<u8>,
        owner: thread::ThreadId,
        same: Arc<AtomicUsize>,
        other: Arc<AtomicUsize>,
    }

    impl Drop for Tracked {
        fn drop(&mut self) {
            if thread::current().id() == self.owner {
                self.same.fetch_add(1, Ordering::SeqCst);
            } else {
                self.other.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    // SAFETY: the bytes are those of a `Vec` that is never resized or
    // replaced while the value lives, so the length and the address stay
    // the same also when the value moves.
    unsafe impl IoBuf for Tracked {
        fn stable_ptr(&self) -> *const u8 {
            self.data.as_ptr()
        }
        fn len(&self) -> usize {
            self.data.len()
        }
    }

    // SAFETY: as for `IoBuf`; nothing else writes the bytes.
    unsafe impl IoBufMut for Tracked {
        fn stable_mut_ptr(&mut self) -> *mut u8 {
            self.data.as_mut_ptr()
        }
    }

    /// The shape of `mr_stress` through a thread-mode queue: reads that are
    /// waited for, and writes of 1 MiB whose `Op` is dropped at once, so
    /// that the queue frees their buffers.
    pub(super) fn eq_mr_stress() {
        let (_e, dfs, base, st) = start();
        let r = daos::init_report().unwrap();
        println!(
            "CRT_MRC_ENABLE before={:?} after={:?} FI_MR_CACHE_MAX_COUNT after={:?} warnings={:?}",
            r.crt_mrc_enable_before,
            r.crt_mrc_enable_after,
            r.fi_mr_cache_max_count_after,
            r.warnings
        );
        const BIG: usize = 48 << 20;
        let p = format!("{base}/big");
        let data = Arc::new(pat(0, BIG, 3));
        dfs.write(&p, &data).unwrap();
        let file = Arc::new(dfs.open(&p).unwrap());
        let wpath = format!("{base}/writes");
        let wfile = Arc::new(dfs.create(&wpath).unwrap());
        let (q, _) = queue("mr stress", &EqOptions::new());
        let num = |k: &str, d: usize| {
            std::env::var(k)
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(d)
        };
        let threads = num("RUST_DAOS_MR_STRESS_THREADS", 8);
        let iterations = num("RUST_DAOS_MR_STRESS_ITERS", 12);
        let same = Arc::new(AtomicUsize::new(0));
        let other = Arc::new(AtomicUsize::new(0));
        let start = Instant::now();
        let hs: Vec<_> = (0..threads)
            .map(|t| {
                let (q, file, wfile, data) = (q.clone(), file.clone(), wfile.clone(), data.clone());
                let (same, other) = (same.clone(), other.clone());
                thread::spawn(move || {
                    let me = thread::current().id();
                    let tracked = |data: Vec<u8>| Tracked {
                        data,
                        owner: me,
                        same: same.clone(),
                        other: other.clone(),
                    };
                    for i in 0..iterations {
                        let op = q.read_at(&file, tracked(vec![0u8; BIG]), 0).unwrap();
                        let off = (((t * iterations + i) % 16) * M) as u64;
                        drop(q.write_at(&wfile, tracked(pat(off, M, 3)), off).unwrap());
                        let (n, b) = done(op.wait(T));
                        assert_eq!(n.unwrap(), BIG);
                        assert!(b.data == data[..], "thread {t} iteration {i}");
                    }
                })
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
        let secs = start.elapsed().as_secs_f64();
        let t0 = Instant::now();
        while q.in_flight() > 0 {
            assert!(t0.elapsed() < T);
            thread::sleep(Duration::from_millis(5));
        }
        let (same, other) = (same.load(Ordering::SeqCst), other.load(Ordering::SeqCst));
        println!(
            "eq mr_stress: {threads} threads x {iterations} reads of 48 MiB and writes of 1 MiB in {secs:.1}s; \
             buffers dropped by their submitting thread {same}, by another thread {other}"
        );
        assert!(
            other >= 16,
            "only {other} buffers were dropped by another thread"
        );
        let written = (threads * iterations).min(16) * M;
        let mut back = vec![0u8; written];
        wfile.read_exact_at(&mut back, 0).unwrap();
        assert!(back == pat(0, written, 3));
        end_queue("mr stress", &q, (2 * threads * iterations) as u64);
        drop((file, wfile));
        end(&st);
        finish(dfs, &base);
    }

    /// `shutdown` with an idle queue left open.
    pub(super) fn eq_shutdown_with_a_queue() {
        let (_e, dfs, base, st) = start();
        let (q, _) = queue("shutdown", &EqOptions::new());
        let p = format!("{base}/f");
        let file = dfs.create(&p).unwrap();
        for i in 0..4u64 {
            let off = i * K as u64;
            done(q.write_at(&file, pat(off, K, 4), off).unwrap().wait(T))
                .0
                .unwrap();
        }
        let (n, b) = done(q.read_at(&file, vec![0u8; 4 * K], 0).unwrap().wait(T));
        assert_eq!(n.unwrap(), 4 * K);
        assert!(b == pat(0, 4 * K, 4));
        // Nothing can be removed after the shutdown.
        dfs.remove_all(&base).unwrap();
        let r = daos::shutdown(T);
        println!("shutdown: {r:?}");
        assert!(r.first_error.is_none());
        assert_eq!(r.remaining.queues, 1);
        match q.write_at(&file, vec![1u8; 16], 0) {
            Err(r) => assert!(matches!(r.error, Error::ShuttingDown), "{}", r.error),
            Ok(op) => panic!("accepted after the shutdown: {op:?}"),
        }
        assert!(matches!(
            Eq::new(&EqOptions::new()),
            Err(Error::ShuttingDown)
        ));
        end_queue("shutdown", &q, 5);
        drop(file);
        end(&st);
    }

    /// A fork child of a process with an operation in flight.
    pub(super) fn eq_fork_child_is_refused() {
        let (_e, dfs, base, st) = start();
        let (q, _) = queue("fork", &EqOptions::new().reaper(Reaper::Caller));
        let file = Arc::new(dfs.create(&format!("{base}/f")).unwrap());
        let size = 8 * M;
        let mut submitted = 0;
        let op = loop {
            let op = q.write_at(&file, pat(0, size, 7), 0).unwrap();
            submitted += 1;
            if !op.is_done() {
                break op;
            }
            done(op.wait(T)).0.unwrap();
            assert!(submitted < 10, "every write completed inside its submit");
        };
        assert!(q.in_flight() > 0);
        let parent = std::process::id();
        let (qc, fc) = (q.clone(), file.clone());
        let code = fork_and_wait(move || {
            let forked = |e: &Error| matches!(e, Error::Forked { created_pid, .. } if *created_pid == parent);
            let mut ok = true;
            match qc.write_at(&fc, vec![5u8; 64], 0) {
                Err(r) => ok &= forked(&r.error) && r.buf == vec![5u8; 64],
                Ok(_) => ok = false,
            }
            ok &= qc.poll(Duration::ZERO).is_err_and(|e| forked(&e));
            ok &= qc.close(T).is_err_and(|e| forked(&e));
            drop(qc);
            drop(fc);
            i32::from(!ok)
        });
        assert_eq!(code, 0);
        done(op.wait(T)).0.unwrap();
        let mut back = vec![0u8; size];
        file.read_exact_at(&mut back, 0).unwrap();
        assert!(back == pat(0, size, 7));
        end_queue("fork", &q, submitted);
        drop(file);
        end(&st);
        finish(dfs, &base);
    }

    // -- A test at submit beside a waiting poll ------------------------------

    /// The functions of the probe library, found in this process.
    struct Probe {
        bind: extern "C" fn() -> c_int,
        bind_text: extern "C" fn() -> *const c_char,
        window: extern "C" fn(c_int),
        calls: extern "C" fn() -> u64,
        met: extern "C" fn() -> u64,
        callbacks: extern "C" fn() -> u64,
        contexts: extern "C" fn() -> u64,
        poll_context: extern "C" fn() -> *mut c_void,
        global_context: extern "C" fn() -> *mut c_void,
    }

    impl Probe {
        fn find() -> Option<Probe> {
            fn sym(name: &str) -> Option<*mut c_void> {
                let c = CString::new(name).unwrap();
                // SAFETY: a lookup of a name in the objects of the process.
                let p = unsafe { libc::dlsym(libc::RTLD_DEFAULT, c.as_ptr()) };
                (!p.is_null()).then_some(p)
            }
            macro_rules! f {
                ($name:literal, $t:ty) => {
                    // SAFETY: the name is a function of
                    // tests/mock/progress_probe.c with this signature.
                    unsafe { std::mem::transmute::<*mut c_void, $t>(sym($name)?) }
                };
            }
            Some(Probe {
                bind: f!("probe_bind", extern "C" fn() -> c_int),
                bind_text: f!("probe_bind_text", extern "C" fn() -> *const c_char),
                window: f!("probe_window", extern "C" fn(c_int)),
                calls: f!("probe_calls", extern "C" fn() -> u64),
                met: f!("probe_met", extern "C" fn() -> u64),
                callbacks: f!("probe_callbacks", extern "C" fn() -> u64),
                contexts: f!("probe_contexts", extern "C" fn() -> u64),
                poll_context: f!("probe_poll_context", extern "C" fn() -> *mut c_void),
                global_context: f!("probe_global_context", extern "C" fn() -> *mut c_void),
            })
        }

        fn text(&self) -> String {
            // SAFETY: the probe returns a NUL-terminated buffer of its own.
            unsafe { CStr::from_ptr((self.bind_text)()) }
                .to_string_lossy()
                .into_owned()
        }
    }

    /// One round: a thread-mode queue that polls with a slice of 200 ms;
    /// 8 threads write and read back operations of `size` bytes, up to 16
    /// each in flight; `blockers` more threads make blocking reads of
    /// another file all the while. With a probe, its window is open while
    /// the submitters run, and then nothing makes a blocking call.
    fn overlap_round(
        dfs: &Dfs,
        base: &str,
        name: &str,
        size: usize,
        blockers: usize,
        probe: Option<&Probe>,
    ) -> (EqStats, &'static str) {
        // `n` submits: at least 256 whatever the size, at most 512 for the
        // large sizes. The writes are bounded by the 32 MiB a round may
        // write, one per region; the reads go over the written regions again
        // and again, which stores and writes nothing more.
        let n = if size <= 64 << 10 {
            ops().max(256)
        } else {
            ops().clamp(256, 512)
        };
        let writes = (n / 2).min(32 * M / size);
        let reads = n - writes;
        let threads = 8;
        let (q, ctx) = queue(
            name,
            &EqOptions::new().poll_slice(Duration::from_millis(200)),
        );
        let path = format!("{base}/{name}");
        let file = Arc::new(dfs.create(&path).unwrap());
        let side_path = format!("{base}/{name}-side");
        let side = if blockers > 0 {
            dfs.write(&side_path, &pat(0, M, 4)).unwrap();
            Some(Arc::new(dfs.open(&side_path).unwrap()))
        } else {
            None
        };
        let stop = Arc::new(AtomicBool::new(false));
        if let Some(p) = probe {
            (p.window)(1);
        }
        // The reads each blocking reader has finished so far.
        let counts: Vec<Arc<AtomicU64>> = (0..blockers).map(|_| Arc::default()).collect();
        let bs: Vec<_> = counts
            .iter()
            .map(|count| {
                let (side, stop, count) = (side.clone().unwrap(), stop.clone(), count.clone());
                thread::spawn(move || {
                    let mut b = vec![0u8; 64 << 10];
                    while !stop.load(Ordering::SeqCst) {
                        assert_eq!(side.read_at(&mut b, 0).unwrap(), b.len());
                        assert!(b == pat(0, b.len(), 4));
                        count.fetch_add(1, Ordering::SeqCst);
                    }
                    count.load(Ordering::SeqCst)
                })
            })
            .collect();
        // The operations not completed yet, and the reads of each blocking
        // reader when the last of them completed.
        let left = Arc::new(AtomicUsize::new(n));
        let at_last: Arc<std::sync::Mutex<Option<Vec<u64>>>> = Arc::default();
        let hs: Vec<_> = (0..threads)
            .map(|t| {
                let (q, file) = (q.clone(), file.clone());
                let (left, at_last, counts) = (left.clone(), at_last.clone(), counts.clone());
                thread::spawn(move || {
                    let completed = || {
                        if left.fetch_sub(1, Ordering::SeqCst) == 1 {
                            let c = counts.iter().map(|c| c.load(Ordering::SeqCst)).collect();
                            *at_last.lock().unwrap() = Some(c);
                        }
                    };
                    let mine: Vec<usize> = (t..writes).step_by(threads).collect();
                    let mut ring = VecDeque::new();
                    for &i in &mine {
                        let off = (i * size) as u64;
                        ring.push_back(q.write_at(&file, pat(off, size, 5), off).unwrap());
                        if ring.len() >= 16 {
                            done(ring.pop_front().unwrap().wait(T)).0.unwrap();
                            completed();
                        }
                    }
                    for op in ring.drain(..) {
                        done(op.wait(T)).0.unwrap();
                        completed();
                    }
                    let mut ring = VecDeque::new();
                    let check = |off: u64, op: daos::eq::Op<usize, Vec<u8>>| {
                        let (n, b) = done(op.wait(T));
                        completed();
                        assert_eq!(n.unwrap(), size);
                        assert!(b == pat(off, size, 5), "read at {off}");
                    };
                    // This thread's share of the reads, over its own regions
                    // in order.
                    let share = (t..reads).step_by(threads).count();
                    for k in 0..share {
                        let off = (mine[k % mine.len()] * size) as u64;
                        ring.push_back((off, q.read_at(&file, vec![0u8; size], off).unwrap()));
                        if ring.len() >= 16 {
                            let (off, op) = ring.pop_front().unwrap();
                            check(off, op);
                        }
                    }
                    for (off, op) in ring.drain(..) {
                        check(off, op);
                    }
                })
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
        // Each blocking reader must have read before the last operation of
        // the queue completed.
        let during = at_last
            .lock()
            .unwrap()
            .take()
            .expect("the reads when the last operation completed");
        if let Some(p) = probe {
            (p.window)(0);
        }
        stop.store(true, Ordering::SeqCst);
        for (b, d) in bs.into_iter().zip(during) {
            let n = b.join().unwrap();
            println!("{name}: blocking reads beside the queue: {d} (all: {n})");
            assert!(
                d > 0,
                "{name}: a blocking reader did not read beside the queue"
            );
        }
        // The data again, with blocking reads, after the window.
        let mut back = vec![0u8; writes * size];
        file.read_exact_at(&mut back, 0).unwrap();
        assert!(back == pat(0, writes * size, 5));
        let s = end_queue(name, &q, n as u64);
        assert_eq!(s.completed, n as u64, "{name}: completed");
        drop(file);
        drop(side);
        dfs.remove_file(&path).unwrap();
        if blockers > 0 {
            dfs.remove_file(&side_path).unwrap();
        }
        (s, ctx)
    }

    /// The process with the probe in `LD_PRELOAD`: binds it before any
    /// DAOS call, then up to three rounds until one gives the observation.
    pub(super) fn helper_overlap_measured() {
        std::env::remove_var("LD_PRELOAD");
        let Some(p) = Probe::find() else {
            println!("overlap: undetermined (the probe is not loaded)");
            std::process::exit(SKIP);
        };
        daos::library_info().expect("library_info");
        if (p.bind)() != 0 {
            println!(
                "overlap: undetermined (the probe is not bound: {})",
                p.text()
            );
            std::process::exit(SKIP);
        }
        println!("probe: {}", p.text());
        let (_e, dfs, base, st) = start();
        let global = (p.global_context)();
        let mut reasons = Vec::new();
        let mut answered = None;
        for size in [64 << 10, M, 4 * M] {
            let name = format!("measured-{size}");
            let (s, _) = overlap_round(&dfs, &base, &name, size, 0, Some(&p));
            let (m, calls, cb, k) = ((p.met)(), (p.calls)(), (p.callbacks)(), (p.contexts)());
            let pc = (p.poll_context)();
            let qctx = if pc.is_null() || global.is_null() {
                "unknown"
            } else if pc != global {
                "own"
            } else {
                "shared"
            };
            println!(
                "overlap: native {m}, spans {} of {}, callbacks {cb}, contexts {k}, queue context {qctx}",
                s.tests_beside_poll, s.submitted
            );
            println!("probe: calls {calls}, poll context {pc:?}, global context {global:?}");
            let mut why = Vec::new();
            if calls == 0 {
                why.push("no call was seen by the probe".to_string());
            }
            if m < 10 {
                why.push(format!("native {m} is below 10"));
            }
            if s.tests_beside_poll < 100 {
                why.push(format!("spans {} are below 100", s.tests_beside_poll));
            }
            if cb != 2 {
                why.push(format!("{cb} callbacks on the context of the poll"));
            }
            if qctx != "own" {
                why.push(format!("the queue context is {qctx}"));
            }
            if why.is_empty() {
                answered = Some(size);
                break;
            }
            reasons.push(format!("{size} bytes: {}", why.join(", ")));
        }
        end(&st);
        finish(dfs, &base);
        match answered {
            Some(size) => println!("measured: answered with operations of {size} bytes"),
            None => println!("measured: undetermined ({})", reasons.join("; ")),
        }
    }

    /// The process without the probe: the same input, then the same load
    /// beside blocking reads.
    pub(super) fn helper_overlap_plain() {
        assert!(std::env::var_os("LD_PRELOAD").is_none());
        let size: usize = std::env::var("RUST_DAOS_EQ_OVERLAP_SIZE")
            .expect("RUST_DAOS_EQ_OVERLAP_SIZE")
            .parse()
            .unwrap();
        let (_e, dfs, base, st) = start();
        for (name, blockers) in [("plain", 0), ("plain-beside-blocking-reads", 2)] {
            let (s, _) =
                overlap_round(&dfs, &base, &format!("{name}-{size}"), size, blockers, None);
            println!("plain: spans {} of {}", s.tests_beside_poll, s.submitted);
        }
        end(&st);
        finish(dfs, &base);
    }

    /// Runs the measured process (with the probe) and then the plain one.
    pub(super) fn eq_submit_beside_a_blocking_poll() {
        let _ = env();
        let exe = std::env::current_exe().unwrap();
        let run = |case: &str, set: &[(&str, String)]| -> (Option<i32>, String) {
            let mut c = Command::new(&exe);
            c.env("RUST_DAOS_CASE", case)
                .env_remove("LD_PRELOAD")
                .stdin(Stdio::null());
            for (k, v) in set {
                c.env(k, v);
            }
            let out = c.output().expect("start a helper process");
            let text = format!(
                "{}{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            for l in text.lines() {
                println!("{case}: {l}");
            }
            (out.status.code(), text)
        };
        let mut reasons = Vec::new();
        let mut failed = Vec::new();
        let mut answered = None;
        match std::env::var("RUST_DAOS_PROBE") {
            Err(_) => reasons.push("the probe library was not built".to_string()),
            Ok(lib) => {
                let (code, text) = run("helper_overlap_measured", &[("LD_PRELOAD", lib)]);
                match code {
                    Some(0) => {
                        for l in text.lines() {
                            if let Some(v) =
                                l.strip_prefix("measured: answered with operations of ")
                            {
                                answered = v.trim_end_matches(" bytes").parse::<usize>().ok();
                            } else if let Some(v) = l.strip_prefix("measured: undetermined ") {
                                reasons.push(v.to_string());
                            }
                        }
                    }
                    Some(SKIP) => reasons.extend(
                        text.lines()
                            .filter_map(|l| l.strip_prefix("overlap: undetermined "))
                            .map(String::from),
                    ),
                    other => failed.push(format!("the measured process failed ({other:?})")),
                }
            }
        }
        let size = answered.unwrap_or(64 << 10);
        let (code, _) = run(
            "helper_overlap_plain",
            &[("RUST_DAOS_EQ_OVERLAP_SIZE", size.to_string())],
        );
        if code != Some(0) {
            failed.push(format!("the plain process failed ({code:?})"));
        }
        assert!(failed.is_empty(), "{}", failed.join("; "));
        if answered.is_none() {
            let why = format!("overlap: undetermined ({})", reasons.join("; "));
            println!("{why}");
            if std::env::var("RUST_DAOS_REQUIRE_OVERLAP").as_deref() == Ok("1") {
                panic!("{why}");
            }
            skip(&why);
        }
        println!("overlap: answered with operations of {size} bytes");
    }

    pub(super) fn cases() -> Vec<Case> {
        vec![
            case("eq_file_io", eq_file_io),
            case("eq_file_refusals", eq_file_refusals),
            case(
                "eq_submit_beside_a_blocking_poll",
                eq_submit_beside_a_blocking_poll,
            ),
            case("eq_caller_mode_progress", eq_caller_mode_progress),
            case("eq_many_queues", eq_many_queues),
            case("eq_abandon", eq_abandon),
            case("eq_close_while_busy", eq_close_while_busy),
            Case {
                name: "eq_mr_stress_launcher_disabled",
                run: eq_mr_stress,
                env: &[("CRT_MRC_ENABLE", Some("0"))],
            },
            Case {
                name: "eq_mr_stress_default_env",
                run: eq_mr_stress,
                env: &[("CRT_MRC_ENABLE", None)],
            },
            case("eq_shutdown_with_a_queue", eq_shutdown_with_a_queue),
            case("eq_fork_child_is_refused", eq_fork_child_is_refused),
            case("helper_overlap_measured", helper_overlap_measured),
            case("helper_overlap_plain", helper_overlap_plain),
        ]
    }

    /// Build the probe library and give its path to the cases.
    pub(super) fn prepare() -> Vec<(String, String)> {
        match build_probe() {
            Some(p) => vec![("RUST_DAOS_PROBE".to_string(), p.display().to_string())],
            None => Vec::new(),
        }
    }
}

fn main() {
    #[allow(unused_mut)]
    let mut cases = vec![
        case("capabilities", capabilities),
        case("write_read_sizes_and_sparse", write_read_sizes_and_sparse),
        case("errors_and_directories", errors_and_directories),
        case("read_dir_3000", read_dir_3000),
        case("path_limits", path_limits),
        case("read_only_mount", read_only_mount),
        case(
            "unknown_pool_and_system_conflict",
            unknown_pool_and_system_conflict,
        ),
        case(
            "threads_one_file_and_own_files",
            threads_one_file_and_own_files,
        ),
        Case {
            name: "mr_stress_launcher_disabled",
            run: mr_stress,
            env: &[("CRT_MRC_ENABLE", Some("0"))],
        },
        Case {
            name: "mr_stress_default_env",
            run: mr_stress,
            env: &[("CRT_MRC_ENABLE", None)],
        },
        Case {
            name: "init_state_and_mr_cache",
            run: init_state_and_mr_cache,
            env: &[
                ("CRT_MRC_ENABLE", Some("0")),
                ("FI_MR_CACHE_MAX_COUNT", None),
                ("UCX_RCACHE_ENABLE", None),
            ],
        },
        Case {
            name: "init_state_and_mr_cache_ucx_set_at_launch",
            run: init_state_and_mr_cache,
            env: &[
                ("CRT_MRC_ENABLE", Some("0")),
                ("FI_MR_CACHE_MAX_COUNT", None),
                ("UCX_RCACHE_ENABLE", Some("y")),
            ],
        },
        case("fork_child_refused", fork_child_refused),
        case("connect_close_connect", connect_close_connect),
        case("last_close_no_reinit", last_close_no_reinit),
        case(
            "two_mounts_external_remove_recreate",
            two_mounts_external_remove_recreate,
        ),
        Case {
            name: "bench_dir_cache_default",
            run: bench_dir_cache,
            env: &[("RUST_DAOS_BENCH_DIR_CACHE", Some("1024"))],
        },
        Case {
            name: "bench_dir_cache_off",
            run: bench_dir_cache,
            env: &[("RUST_DAOS_BENCH_DIR_CACHE", Some("0"))],
        },
        case(
            "generations_and_probe_on_live_handles",
            generations_and_probe_on_live_handles,
        ),
        case("close_all_then_reconnect", close_all_then_reconnect),
        case("exit_while_threads_read", exit_while_threads_read),
        case(
            "shutdown_is_terminal_on_real_daos",
            shutdown_is_terminal_on_real_daos,
        ),
        case("manual_evicted_pool_handles", manual_evicted_pool_handles),
        Case {
            name: "mount_consistency_on_a_relaxed_container",
            run: mount_consistency_on_a_relaxed_container,
            env: &[("DFS_USE_DTX", None)],
        },
        case("layout_and_write_with", layout_and_write_with),
        case(
            "links_to_the_parent_are_followed",
            links_to_the_parent_are_followed,
        ),
        case("file_resize_and_punch", file_resize_and_punch),
        case(
            "directory_defaults_on_a_warm_directory",
            directory_defaults_on_a_warm_directory,
        ),
        case(
            "read_dir_plus_matches_metadata",
            read_dir_plus_matches_metadata,
        ),
        Case {
            name: "rename_files_and_directories",
            run: rename_files_and_directories,
            env: &[("DFS_USE_DTX", None)],
        },
        Case {
            name: "clients_that_share_a_name",
            run: clients_that_share_a_name,
            env: &[("DFS_USE_DTX", None)],
        },
        Case {
            name: "remove_dir_all_empties_every_file",
            run: remove_dir_all_empties_every_file,
            env: &[("DFS_USE_DTX", None)],
        },
        Case {
            name: "links_types_and_layout",
            run: links_types_and_layout,
            env: &[("DFS_USE_DTX", None)],
        },
        Case {
            name: "a_replaced_link_leads_to_the_new_directory",
            run: a_replaced_link_leads_to_the_new_directory,
            env: &[("DFS_USE_DTX", None)],
        },
        Case {
            name: "links_that_lead_up_twice",
            run: links_that_lead_up_twice,
            env: &[("DFS_USE_DTX", None)],
        },
        Case {
            name: "a_link_to_a_file_is_no_directory",
            run: a_link_to_a_file_is_no_directory,
            env: &[("DFS_USE_DTX", None)],
        },
        Case {
            name: "a_moved_directory_is_left_alone",
            run: a_moved_directory_is_left_alone,
            env: &[("DFS_USE_DTX", None)],
        },
        case("helper_mount_mode", helper_mount_mode),
        case("helper_remove_recreate", helper_remove_recreate),
        case("helper_remove_and_create", helper_remove_and_create),
        case("helper_exists", helper_exists),
        case("helper_move_dir", helper_move_dir),
        case("helper_create", helper_create),
        case("helper_exit_while_reading", helper_exit_while_reading),
        case("eq_cases_are_built", eq_cases_are_built),
        case("cleanup_root", cleanup_root),
    ];
    #[cfg(feature = "eq")]
    {
        // Before the last case, which removes the directory of the suite.
        let last = cases.pop().unwrap();
        cases.extend(queues::cases());
        cases.push(last);
    }
    #[cfg(feature = "eq")]
    run_main(&cases, queues::prepare);
    #[cfg(not(feature = "eq"))]
    run_main(&cases, Vec::new);
}
