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
//! Every case runs in its own subprocess and works below
//! `/daos-crate-test/<case>-<pid>-<nanos>`, removed at the end; the last case
//! removes `/daos-crate-test` itself.

mod common;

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
    dfs.create_dir_all(&base).unwrap();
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
    // RUST_DAOS_EXPECT_DAOS to check the second one too.
    assert!(
        r.library.has_reinit,
        "DAOS 2.6.4 and later have daos_reinit"
    );
    match expected_daos() {
        Some((2, 6, _)) => assert!(!r.library.has_connect_snap, "2.6 has no dfs_connect_snap"),
        Some((2, 8, _)) => assert!(r.library.has_connect_snap, "2.8 has dfs_connect_snap"),
        _ => println!("has_connect_snap = {}", r.library.has_connect_snap),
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
    for sym in ["daos_init", "daos_fini", "daos_reinit"] {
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
    // A file to a fresh name in another directory, without a transaction.
    plain.rename(&at("a/one"), &at("b/uno")).unwrap();
    assert_eq!(plain.read(&at("b/uno")).unwrap(), data);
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

    // What a mount without a transaction can do with an entry that a
    // replace left: DAOS 2.8.1 answers ENOENT to its removal, because the
    // name was removed and entered again in one transaction. The mount
    // with the transaction removes it.
    for (path, is_dir) in [(at("b/other"), false), (at("empty"), true)] {
        let through_plain = if is_dir {
            plain.remove_dir_all(&path)
        } else {
            plain.remove_file(&path)
        };
        println!("removal of a replaced entry without a transaction: {through_plain:?}");
        match through_plain {
            Ok(()) => assert!(!dtx.exists(&path).unwrap()),
            Err(err) => {
                assert_eq!(err.raw_os_error(), Some(libc::ENOENT), "{err}");
                assert!(dtx.exists(&path).unwrap(), "the entry is still there");
                if is_dir {
                    dtx.remove_dir_all(&path).unwrap();
                } else {
                    dtx.remove_file(&path).unwrap();
                }
            }
        }
        assert!(!plain.exists(&path).unwrap());
    }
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
    // A class the pool cannot place fails the call and leaves the file.
    let mut unplaceable = CreateLayout::default();
    unplaceable.object_class = Some(ObjectClass::EC_16P2G1);
    match dfs.write_with(&made, b"lost", &unplaceable) {
        Err(err) => {
            println!("overwrite with a class the pool cannot place: {err}");
            assert_eq!(dfs.read(&made).unwrap(), second);
            assert_eq!(dfs.layout(&made).unwrap(), layout);
            let fresh = format!("{base}/made/never");
            assert!(dfs.write_with(&fresh, b"x", &unplaceable).is_err());
            assert!(!dfs.exists(&fresh).unwrap());
        }
        Ok(()) => println!("this pool places EC 16+2: the refusal was not seen"),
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
    let unsupported = |r: Result<(), Error>| matches!(r, Err(Error::Unsupported { .. }));
    assert!(unsupported(
        dfs.create_dir_with(&at("ec"), ObjectClass::EC_2P1G1)
    ));
    assert!(!dfs.exists(&at("ec")).unwrap());
    // DAOS 2.6 would hand an erasure-code default on to sub-directories.
    if !daos::library_info().unwrap().has_connect_snap {
        let mut ec = DirDefaults::default();
        ec.object_class = Some(ObjectClass::EC_2P1G1);
        assert!(unsupported(dfs.set_dir_defaults(&dir, &ec)));
        assert_eq!(dfs.layout(&dir).unwrap(), back);
    }
    // The defaults of the root stay those of the container.
    let root = dfs.layout("/").unwrap();
    let mut chunk = DirDefaults::default();
    chunk.chunk_size = Some(64 << 10);
    assert!(unsupported(dfs.set_dir_defaults("/", &chunk)));
    assert!(unsupported(dfs.set_dir_defaults("/", &wanted)));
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
    let unsupported = |r: Result<(), Error>| matches!(r, Err(Error::Unsupported { .. }));
    assert!(unsupported(abc.set_len(1)));
    assert!(unsupported(abc.punch(1, 2)));
    assert!(unsupported(abc.set_len(chunk + 1)));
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

/// A link to the directory above. The native lookup cannot end on it; the
/// calls that resolve their path in the crate follow it, and the container
/// closes afterwards.
fn links_to_the_parent_leave_no_handle_open() {
    use std::os::unix::fs::symlink;
    let (e, dfs, base) = setup();
    let local = std::env::temp_dir().join(format!("rust-daos-up-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&local);
    std::fs::create_dir_all(local.join("up/a/b")).unwrap();
    std::fs::write(local.join("up/a/one"), b"1").unwrap();
    symlink("..", local.join("up/a/b/up")).unwrap();
    let src = local.join("up").display().to_string();
    let dst = format!("daos://{}/{}{base}/up", e.pool, e.cont);
    let out = daos_tool(&["filesystem", "copy", "--src", &src, "--dst", &dst]);
    let _ = std::fs::remove_dir_all(&local);
    assert!(
        out.status.success(),
        "daos filesystem copy: {:?}\n{}{}",
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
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
    dfs.set_dir_defaults(&link, &defaults).unwrap();
    let a = dfs.layout(&format!("{base}/up/a")).unwrap();
    assert_eq!(a.chunk_size, 256 << 10);
    assert_eq!(dfs.layout(&link).unwrap(), a);
    let native = dfs.read_dir(&link).map(|_| ()).unwrap_err();
    println!("the native lookup on the same path: {native}");
    assert_eq!(native.raw_os_error(), Some(libc::ENOTSUP));
    // Everything is released: the mount goes, and then the container
    // handle.
    let container = dfs.container_handle().unwrap();
    dfs.remove_all(&base).unwrap();
    dfs.close(T).unwrap();
    container.close(T).unwrap();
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
    let local = std::env::temp_dir().join(format!("rust-daos-links-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&local);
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
    let src = tree.display().to_string();
    let dst = format!("daos://{}/{}{copy}", e.pool, e.cont);
    let mut args = vec!["filesystem", "copy", "--src", &src, "--dst", &dst];
    if let Some(sys) = &e.sys {
        args.extend(["--sys-name", sys]);
    }
    let out = daos_tool(&args);
    let _ = std::fs::remove_dir_all(&local);
    assert!(
        out.status.success(),
        "daos filesystem copy: {:?}\n{}{}",
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    copy
}

/// Entry types of a tree with symbolic links, by path and from a listing.
fn links_types_and_layout() {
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
    // The native lookup follows a relative link in a subdirectory and
    // refuses an absolute one there.
    assert_eq!(dfs.read(&at("sub/reldir/f")).unwrap(), b"payload");
    let through_abs = dfs.metadata(&at("sub/absdir/f")).unwrap_err();
    println!("metadata below an absolute link in a subdirectory: {through_abs}");
    assert_eq!(through_abs.raw_os_error(), Some(libc::EINVAL));
    let listing = dfs.read_dir(&at("sub/absdir")).map(|_| ()).unwrap_err();
    println!("listing of an absolute link in a subdirectory: {listing}");
    assert_eq!(listing.raw_os_error(), Some(libc::EINVAL));
    assert_eq!(sorted_names(&dfs, &at("sub/reldir")), ["f"]);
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

fn helper_remove_recreate() {
    let e = env();
    unsafe { daos::init(&InitOptions::default()) }.unwrap();
    let dfs = connect(&e, false);
    let p = std::env::var("RUST_DAOS_HELPER_PATH").unwrap();
    dfs.remove_all(&p).unwrap();
    dfs.create_dir(&p).unwrap();
    dfs.close(T).unwrap();
}

fn helper_create() {
    let e = env();
    unsafe { daos::init(&InitOptions::default()) }.unwrap();
    let dfs = connect(&e, false);
    let p = std::env::var("RUST_DAOS_HELPER_PATH").unwrap();
    dfs.write(&p, b"new").unwrap();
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

fn main() {
    let cases = [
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
            "links_to_the_parent_leave_no_handle_open",
            links_to_the_parent_leave_no_handle_open,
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
            name: "links_types_and_layout",
            run: links_types_and_layout,
            env: &[("DFS_USE_DTX", None)],
        },
        case("helper_mount_mode", helper_mount_mode),
        case("helper_remove_recreate", helper_remove_recreate),
        case("helper_exists", helper_exists),
        case("helper_create", helper_create),
        case("cleanup_root", cleanup_root),
    ];
    run_main(&cases, Vec::new);
}
