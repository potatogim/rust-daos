// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! The dlopen path against the C mock pair (libdfs_mock.so linked to
//! libdaos_mock.so.2): symbol lookup through a dependency, absent library and
//! missing symbol errors, init order (no fini ever), the connect and close
//! sequence on crate-owned pool and container handles, errno and DER
//! injection, error classes and scopes, the registry rules, fork refusal, the
//! init state, the thread sequence of the "runtime outlives mounts" rule, and
//! event queues through the loaded library (feature `eq`).
//! Each case runs in its own subprocess.

mod common;

use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use common::*;
use daos::{
    ConnectOptions, Consistency, Dfs, EffectiveConsistency, Error, InitOptions, OpenOptions,
};

const T: Duration = Duration::from_secs(10);

#[global_allocator]
static ALLOCATOR: CountingAlloc = CountingAlloc;

fn absent_library() {
    let missing = "/nonexistent/dir/libdfs.so";
    std::env::set_var(daos::LIBDFS_ENV, missing);
    assert!(!daos::is_available());
    match daos::library_info() {
        Err(Error::LibraryNotFound { tried, reason, .. }) => {
            assert_eq!(tried, vec![missing.to_string()]);
            assert!(reason.contains("No such file"), "{reason}");
        }
        other => panic!("{other:?}"),
    }
    // SAFETY: single-threaded subprocess.
    let e = unsafe { daos::init(&InitOptions::new().library_path(missing)) }.unwrap_err();
    let text = e.to_string();
    assert!(
        text.starts_with("DAOS client library not found: tried \"/nonexistent/dir/libdfs.so\" (")
    );
    assert!(text
        .ends_with("Install the daos-client package or set RUST_DAOS_LIBDFS / LD_LIBRARY_PATH."));
    assert_eq!(e.kind(), std::io::ErrorKind::Unsupported);
    assert!(matches!(Dfs::connect("p", "c"), Err(Error::NotInitialized)));
}

fn missing_symbol() {
    let e =
        unsafe { daos::init(&InitOptions::new().library_path(mock_lib(MockVariant::NoDfsStat))) }
            .unwrap_err();
    match e {
        Error::MissingSymbol { name, library, .. } => {
            assert_eq!(name, "dfs_stat");
            assert!(library.ends_with("libdfs_mock.so"));
        }
        other => panic!("{other:?}"),
    }
}

/// A library with the name of a mercury network plugin stays loaded when the
/// one who opened it closes it, as libna does when a process exits. Another
/// library goes.
#[cfg(target_os = "linux")]
fn network_plugins_stay_loaded() {
    use libloading::os::unix::{Library, RTLD_LAZY};
    let full = mock_lib(MockVariant::Full);
    let path = |name: &str| full.with_file_name(name);
    // SAFETY: RTLD_NOLOAD loads nothing, and the library has no constructor.
    let loaded = |name: &str| unsafe {
        Library::open(Some(path(name)), RTLD_LAZY | libc::RTLD_NOLOAD).is_ok()
    };
    // SAFETY: a library without constructors.
    let open = |name: &str| unsafe { Library::new(path(name)) }.unwrap();
    let plugin = open("libna_plugin_mock.so");
    let other = open("libother_mock.so");
    // SAFETY: the prototype of plugin_mock.c.
    let answer = unsafe {
        *plugin
            .get::<unsafe extern "C" fn() -> i32>(b"plugin_answer")
            .unwrap()
    };
    std::env::set_var(daos::LIBDFS_ENV, &full);
    daos::library_info().unwrap();
    plugin.close().unwrap();
    other.close().unwrap();
    assert!(!loaded("libother_mock.so"));
    assert!(loaded("libna_plugin_mock.so"));
    // SAFETY: the code is still there.
    assert_eq!(unsafe { answer() }, 42);
}

fn library_info_through_dependency() {
    std::env::set_var(daos::LIBDFS_ENV, mock_lib(MockVariant::Full));
    let info = daos::library_info().unwrap();
    assert!(info.path.ends_with("full/libdfs_mock.so"));
    assert!(
        info.has_reinit,
        "daos_reinit found in libdaos_mock through the libdfs handle"
    );
    assert!(!info.has_connect_snap);
    assert!(daos::is_available());
    // Loading never initialises.
    let ctl = MockCtl::open(MockVariant::Full);
    assert_eq!(ctl.calls("daos_init"), 0);
    assert!(daos::init_report().is_none());
}

fn no_reinit_variant() {
    let r = init_mock(MockVariant::NoReinit);
    assert!(!r.library.has_reinit);
    let ctl = MockCtl::open(MockVariant::NoReinit);
    assert_eq!(ctl.calls("daos_reinit"), 0);
}

fn init_order_idempotence_and_report() {
    assert!(matches!(Dfs::connect("p", "c"), Err(Error::NotInitialized)));
    let r1 = init_mock(MockVariant::Full);
    let r2 = init_mock(MockVariant::Full);
    assert!(std::ptr::eq(r1, r2), "later calls return the first report");
    assert!(std::ptr::eq(daos::init_report().unwrap(), r1));
    let ctl = MockCtl::open(MockVariant::Full);
    assert_eq!(ctl.trace(), "daos_init\ndfs_init\n");
    // Different library path: AlreadyInitialized.
    let e =
        unsafe { daos::init(&InitOptions::new().library_path("/other/libdfs.so")) }.unwrap_err();
    assert!(matches!(e, Error::AlreadyInitialized));
    let e = unsafe { daos::init(&InitOptions::default()) }.unwrap_err();
    assert!(matches!(e, Error::AlreadyInitialized));
    // Launched without CRT_MRC_ENABLE (see the case table): one warning.
    assert_eq!(r1.crt_mrc_enable_before, None);
    assert_eq!(r1.warnings.len(), 1, "{:?}", r1.warnings);
    assert!(r1.warnings[0].contains("set CRT_MRC_ENABLE=0 in the launcher"));
    assert_eq!(daos::library_info().unwrap(), r1.library);
}

fn init_report_quiet_when_launcher_disables_mr_cache() {
    let r = init_mock(MockVariant::Full);
    assert_eq!(r.crt_mrc_enable_before.as_deref(), Some("0"));
    assert_eq!(r.crt_mrc_enable_after.as_deref(), Some("0"));
    assert_eq!(r.fi_mr_cache_max_count_after.as_deref(), Some("0"));
    assert!(r.warnings.is_empty(), "{:?}", r.warnings);
}

fn init_report_warns_for_nonzero_value() {
    let r = init_mock(MockVariant::Full);
    assert_eq!(r.crt_mrc_enable_before.as_deref(), Some("1"));
    assert_eq!(r.warnings.len(), 1);
    assert!(r.warnings[0].starts_with("CRT_MRC_ENABLE=\"1\" was set before daos::init"));
}

// -- MR cache request and the strict option ------------------------------------

/// Launched with `CRT_MRC_ENABLE=0` and both provider variables removed: the
/// mock's `daos_init` sets them, so the report read them afterwards.
fn mr_cache_state_requested_disabled() {
    let r = init_mock(MockVariant::Full);
    assert_eq!(r.mr_cache, daos::MrCacheState::RequestedDisabled);
    assert_eq!(r.fi_mr_cache_max_count_after.as_deref(), Some("0"));
    assert_eq!(r.ucx_rcache_enable_after.as_deref(), Some("n"));
    assert!(r.warnings.is_empty(), "{:?}", r.warnings);
}

/// Launched with a non-zero request (`1`, or `-1`, which libdaos accepts and
/// wraps) and both provider variables removed.
fn mr_cache_state_requested_enabled() {
    let r = init_mock(MockVariant::Full);
    assert_eq!(r.mr_cache, daos::MrCacheState::RequestedEnabled);
    assert_eq!(r.warnings.len(), 1, "{:?}", r.warnings);
    assert_eq!(r.fi_mr_cache_max_count_after, None);
    assert_eq!(r.ucx_rcache_enable_after, None);
}

/// Launched without `CRT_MRC_ENABLE`, or with a value libdaos rejects (`0x0`,
/// `-0`), and both provider variables removed.
fn mr_cache_state_unknown() {
    let r = init_mock(MockVariant::Full);
    assert_eq!(r.mr_cache, daos::MrCacheState::Unknown);
    assert_eq!(r.warnings.len(), 1, "{:?}", r.warnings);
    match r.crt_mrc_enable_before.as_deref() {
        None => assert!(r.warnings[0].starts_with(
            "CRT_MRC_ENABLE was not set before daos::init and FI_MR_CACHE_MAX_COUNT is unset: "
        )),
        Some(v) => {
            assert!(r.warnings[0]
                .starts_with(&format!("CRT_MRC_ENABLE={v:?} was set before daos::init: ")))
        }
    }
    assert!(r.warnings[0].ends_with("set CRT_MRC_ENABLE=0 in the launcher"));
    // The mock rejects "-0" like libdaos: nothing was turned off.
    assert_eq!(r.fi_mr_cache_max_count_after, None);
    assert_eq!(r.ucx_rcache_enable_after, None);
}

/// A second file name for the full mock library (a symbolic link beside it).
fn second_name_of_the_mock() -> std::path::PathBuf {
    let a = mock_lib(MockVariant::Full);
    let b = a.with_file_name(format!("libdfs_mock_alias_{}.so", std::process::id()));
    let _ = std::fs::remove_file(&b);
    std::os::unix::fs::symlink(&a, &b).unwrap();
    b
}

fn is_strict_refusal(e: &Error) -> bool {
    matches!(e, Error::InvalidArgument(m) if m.starts_with("require_mr_cache_disabled:"))
}

/// A refused strict init loads nothing: a later init may name another file.
fn strict_refusal_loads_no_library() {
    let a = mock_lib(MockVariant::Full);
    let b = second_name_of_the_mock();
    let ctl = MockCtl::open(MockVariant::Full);
    let strict = |p: &std::path::Path| {
        InitOptions::new()
            .library_path(p)
            .require_mr_cache_disabled(true)
    };
    // SAFETY: the case process runs no other thread, so nothing else
    // reads or writes the environment while init runs.
    let e = unsafe { daos::init(&strict(&a)) }.unwrap_err();
    assert!(is_strict_refusal(&e), "{e}");
    assert_eq!(ctl.calls("daos_init"), 0);
    assert!(matches!(
        daos::init_state(),
        daos::InitState::NotInitialized
    ));
    // The refused call loaded nothing: another path is accepted now.
    // SAFETY: the case process runs no other thread, so nothing else
    // reads or writes the environment while init runs.
    let r = unsafe { daos::init(&InitOptions::new().library_path(&b)) }.unwrap();
    assert_eq!(r.library.path, b.to_string_lossy());
    assert_eq!(r.mr_cache, daos::MrCacheState::Unknown);
    // SAFETY: the case process runs no other thread, so nothing else
    // reads or writes the environment while init runs.
    let e = unsafe { daos::init(&strict(&b)) }.unwrap_err();
    assert!(is_strict_refusal(&e), "{e}");
    assert!(matches!(daos::init_state(), daos::InitState::Ready(_)));
    let _ = std::fs::remove_file(&b);
}

/// Launched with `CRT_MRC_ENABLE=0`: a strict init succeeds; the option is
/// not part of what makes two calls the same; the path is compared first.
fn strict_mr_cache_accepts_a_disabled_request() {
    let path = mock_lib(MockVariant::Full);
    let strict = InitOptions::new()
        .library_path(&path)
        .require_mr_cache_disabled(true);
    // SAFETY: the case process runs no other thread, so nothing else
    // reads or writes the environment while init runs.
    let r1 = unsafe { daos::init(&strict) }.unwrap();
    assert_eq!(r1.mr_cache, daos::MrCacheState::RequestedDisabled);
    // SAFETY: the case process runs no other thread, so nothing else
    // reads or writes the environment while init runs.
    let r2 = unsafe { daos::init(&InitOptions::new().library_path(&path)) }.unwrap();
    assert!(std::ptr::eq(r1, r2));
    let other = InitOptions::new()
        .library_path("/other/libdfs.so")
        .require_mr_cache_disabled(true);
    // SAFETY: the case process runs no other thread, so nothing else
    // reads or writes the environment while init runs.
    let e = unsafe { daos::init(&other) }.unwrap_err();
    assert!(matches!(e, Error::AlreadyInitialized), "{e}");
}

/// Launched with `CRT_MRC_ENABLE=0`: a strict call after a plain one returns
/// the saved report.
fn plain_then_strict_with_a_qualifying_report() {
    let r1 = init_mock(MockVariant::Full);
    let strict = InitOptions::new()
        .library_path(mock_lib(MockVariant::Full))
        .require_mr_cache_disabled(true);
    // SAFETY: the case process runs no other thread, so nothing else
    // reads or writes the environment while init runs.
    let r2 = unsafe { daos::init(&strict) }.unwrap();
    assert!(std::ptr::eq(r1, r2));
}

/// Launched without `CRT_MRC_ENABLE`; the servers supply `0`. The strict
/// check refuses, although the cache ends up off once `daos_init` applies
/// the server value.
fn strict_refuses_a_server_supplied_zero() {
    let ctl = MockCtl::open(MockVariant::Full);
    ctl.set_client_env("CRT_MRC_ENABLE", "0");
    let path = mock_lib(MockVariant::Full);
    let strict = InitOptions::new()
        .library_path(&path)
        .require_mr_cache_disabled(true);
    // SAFETY: the case process runs no other thread, so nothing else
    // reads or writes the environment while init runs.
    let e = unsafe { daos::init(&strict) }.unwrap_err();
    assert!(is_strict_refusal(&e), "{e}");
    assert_eq!(ctl.calls("daos_init"), 0);
    // SAFETY: the case process runs no other thread, so nothing else
    // reads or writes the environment while init runs.
    let r = unsafe { daos::init(&InitOptions::new().library_path(&path)) }.unwrap();
    assert_eq!(r.mr_cache, daos::MrCacheState::Unknown);
    assert_eq!(r.crt_mrc_enable_before, None);
    assert_eq!(r.crt_mrc_enable_after.as_deref(), Some("0"));
    assert_eq!(r.fi_mr_cache_max_count_after.as_deref(), Some("0"));
    assert_eq!(r.ucx_rcache_enable_after.as_deref(), Some("n"));
}

/// Launched without `CRT_MRC_ENABLE`; the servers supply 63 zeros and a 1,
/// which libdaos reads as 1. The value is applied whole: the cache stays on.
fn server_supplied_value_with_leading_zeros() {
    let ctl = MockCtl::open(MockVariant::Full);
    let value = format!("{}1", "0".repeat(63));
    ctl.set_client_env("CRT_MRC_ENABLE", &value);
    let r = init_mock(MockVariant::Full);
    assert_eq!(r.mr_cache, daos::MrCacheState::Unknown);
    assert_eq!(r.crt_mrc_enable_before, None);
    assert_eq!(r.crt_mrc_enable_after.as_deref(), Some(value.as_str()));
    assert_eq!(r.fi_mr_cache_max_count_after, None);
    assert_eq!(r.ucx_rcache_enable_after, None);
}

/// Launched with `CRT_MRC_ENABLE=1`; a server value does not replace it.
fn server_value_does_not_replace_a_launcher_value() {
    let ctl = MockCtl::open(MockVariant::Full);
    ctl.set_client_env("CRT_MRC_ENABLE", "0");
    let r = init_mock(MockVariant::Full);
    assert_eq!(r.mr_cache, daos::MrCacheState::RequestedEnabled);
    assert_eq!(r.crt_mrc_enable_after.as_deref(), Some("1"));
    assert_eq!(r.fi_mr_cache_max_count_after, None);
    assert_eq!(r.ucx_rcache_enable_after, None);
}

/// Another component initialised libdaos first, without `CRT_MRC_ENABLE`;
/// the variable is set afterwards. The strict check accepts the observed
/// request although the library was initialised with the cache on.
fn strict_accepts_after_an_earlier_foreign_init() {
    let ctl = MockCtl::open(MockVariant::Full);
    assert_eq!(ctl.raw_daos("daos_init"), 0);
    // Single-threaded case process.
    std::env::set_var("CRT_MRC_ENABLE", "0");
    let strict = InitOptions::new()
        .library_path(mock_lib(MockVariant::Full))
        .require_mr_cache_disabled(true);
    // SAFETY: the case process runs no other thread, so nothing else
    // reads or writes the environment while init runs.
    let r = unsafe { daos::init(&strict) }.unwrap();
    assert_eq!(r.mr_cache, daos::MrCacheState::RequestedDisabled);
    assert_eq!(r.fi_mr_cache_max_count_after, None);
    assert_eq!(r.ucx_rcache_enable_after, None);
}

fn daos_init_failure_is_retryable() {
    std::env::set_var(daos::LIBDFS_ENV, mock_lib(MockVariant::Full));
    daos::library_info().unwrap(); // load only
    let ctl = MockCtl::open(MockVariant::Full);
    ctl.set_fail("daos_init", -2034, 0, 1);
    let e = unsafe { daos::init(&InitOptions::default()) }.unwrap_err();
    assert_eq!(e.der(), Some(daos::DerCode::AGENT_COMM));
    assert_eq!(
        e.to_string(),
        "daos_init failed: DER_AGENT_COMM(-2034): Agent communication error"
    );
    assert_eq!(ctl.calls("dfs_init"), 0);
    unsafe { daos::init(&InitOptions::default()) }.unwrap();
    assert_eq!(ctl.trace(), "daos_init\ndaos_init\ndfs_init\n");
}

fn dfs_init_failure_is_fatal() {
    std::env::set_var(daos::LIBDFS_ENV, mock_lib(MockVariant::Full));
    daos::library_info().unwrap();
    let ctl = MockCtl::open(MockVariant::Full);
    ctl.set_fail("dfs_init", libc::EIO, 0, 1);
    let e1 = unsafe { daos::init(&InitOptions::default()) }.unwrap_err();
    assert!(matches!(
        e1,
        Error::Dfs {
            op: "dfs_init",
            errno: libc::EIO,
            ..
        }
    ));
    let e2 = unsafe { daos::init(&InitOptions::default()) }.unwrap_err();
    assert_eq!(e2.to_string(), e1.to_string());
    assert_eq!(ctl.calls("daos_init"), 1);
    assert_eq!(ctl.calls("dfs_init"), 1);
    assert_eq!(ctl.calls("daos_fini"), 0, "never finalised");
    assert!(matches!(Dfs::connect("p", "c"), Err(Error::NotInitialized)));
}

fn io_close_reconnect_never_finalises() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    dfs.write("/a/b/file", b"payload").unwrap();
    assert_eq!(dfs.read("/a/b/file").unwrap(), b"payload");
    let mut buf = [0u8; 3];
    assert_eq!(dfs.read_range_into("/a/b/file", 4, &mut buf).unwrap(), 3);
    assert_eq!(&buf, b"oad");
    assert!(dfs.metadata("/a/b").unwrap().is_dir());
    assert_eq!(dfs.metadata("/a/b/file").unwrap().len(), 7);
    let names: Vec<_> = dfs
        .read_dir("/a/b")
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert_eq!(names, vec!["/a/b/file"]);
    assert_eq!(
        dfs.remove_dir("/a").unwrap_err().raw_os_error(),
        Some(libc::ENOTEMPTY)
    );
    dfs.close(T).unwrap();
    assert!(matches!(dfs.read("/a/b/file"), Err(Error::Closed)));
    let again = Dfs::connect("pool", "cont").unwrap();
    assert_eq!(again.read("/a/b/file").unwrap(), b"payload");
    // O_TRUNC overwrite with shorter content.
    again.write("/a/b/file", b"pay").unwrap();
    assert_eq!(again.read("/a/b/file").unwrap(), b"pay");
    again.write("/a/b/file", b"payload").unwrap();
    again.remove_all("/a").unwrap();
    drop(again);
    drop(dfs);
    let trace = ctl.trace();
    assert!(!trace.contains("fini"), "{trace}");
    assert_eq!(ctl.calls("daos_init"), 1);
    for op in [
        "daos_pool_connect",
        "daos_cont_open",
        "dfs_mount",
        "dfs_umount",
        "daos_cont_close",
        "daos_pool_disconnect",
    ] {
        assert_eq!(ctl.calls(op), 2, "{op}");
    }
    assert!(
        trace.contains("daos_pool_connect\ndaos_cont_open\ndfs_mount\n"),
        "{trace}"
    );
    assert!(
        trace.contains("dfs_umount\ndaos_cont_close\ndaos_pool_disconnect\n"),
        "{trace}"
    );
    // Every object from dfs_lookup/dfs_open was released, every handle closed.
    assert_eq!(ctl.live_objects(), 0);
    assert_eq!(ctl.live_conts(), 0);
    assert_eq!(ctl.live_pools(), 0);
}

fn errno_injection() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    dfs.write("/f", b"x").unwrap();
    ctl.set_fail("dfs_read", libc::EIO, 0, 1);
    let e = dfs.read("/f").unwrap_err();
    assert_eq!(
        e.to_string(),
        "dfs_read(\"/f\") failed: EIO (5): Input/output error"
    );
    ctl.set_fail("dfs_write", libc::ENOSPC, 0, 1);
    assert_eq!(
        dfs.write("/g", b"x").unwrap_err().raw_os_error(),
        Some(libc::ENOSPC)
    );
    ctl.set_fail("dfs_open", libc::EPERM, 0, 1);
    assert!(dfs.open("/f").unwrap_err().is_permission_denied());
    ctl.set_fail("dfs_get_size", libc::ETIMEDOUT, 0, 1);
    assert_eq!(
        dfs.read("/f").unwrap_err().kind(),
        std::io::ErrorKind::TimedOut
    );
    // dfs_release failure is reported once by File::close.
    let f = dfs.open("/f").unwrap();
    ctl.set_fail("dfs_release", libc::EIO, 0, 1);
    assert_eq!(f.close().unwrap_err().raw_os_error(), Some(libc::EIO));
    // Connect errors: pool, container, mount. Whatever was opened for the
    // failed connect is closed again.
    let e = Dfs::connect("missing", "c").unwrap_err();
    assert!(
        matches!(
            e,
            Error::Daos {
                op: "daos_pool_connect",
                ..
            }
        ),
        "{e}"
    );
    assert!(e.is_not_found());
    assert_eq!(e.raw_os_error(), Some(libc::ENOENT));
    assert_eq!(
        e.to_string(),
        "daos_pool_connect(\"missing\") failed: DER_NONEXIST(-1005): The specified entity does not exist"
    );
    let e = Dfs::connect("pool2", "missing-cont").unwrap_err();
    assert!(
        matches!(
            e,
            Error::Daos {
                op: "daos_cont_open",
                ..
            }
        ),
        "{e}"
    );
    assert!(e.is_not_found());
    let e = Dfs::connect("pool2", "plain-cont").unwrap_err();
    assert!(
        matches!(
            e,
            Error::Dfs {
                op: "dfs_mount",
                errno: libc::EINVAL,
                ..
            }
        ),
        "{e}"
    );
    ctl.set_fail("daos_cont_open", -1012, 0, 1);
    let e = Dfs::connect("pool2", "c").unwrap_err();
    assert_eq!(e.der(), Some(daos::DerCode::BUSY));
    // Only the mount of "pool"/"cont" holds handles.
    assert_eq!(ctl.live_conts(), 1);
    assert_eq!(ctl.live_pools(), 1);
    assert_eq!(ctl.calls("dfs_cont_create"), 0, "open existing only");
    dfs.close(T).unwrap();
    assert_eq!(ctl.live_conts(), 0);
    assert_eq!(ctl.live_pools(), 0);
}

/// Error classes through the dlopen path: DFS errnos and DER codes injected
/// in the C mock, and the connect errors of `errno_injection`.
fn error_classes_through_the_c_mock() {
    use daos::{ErrorClass, ErrorScope};
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    dfs.write("/f", b"payload").unwrap();
    dfs.write("/gone", b"").unwrap();
    let file = dfs.open("/f").unwrap();
    let dfs_injected = |e: &Error, op: &str, errno: i32| {
        assert!(matches!(e, Error::Dfs { op: got, .. } if *got == op), "{e}");
        assert_eq!(e.raw_os_error(), Some(errno), "{e}");
    };
    type Action<'a> = Box<dyn Fn() -> daos::Result<()> + 'a>;
    let dfs_actions: Vec<(&str, Action)> = vec![
        ("dfs_open", Box::new(|| dfs.open("/f").map(drop))),
        (
            "dfs_read",
            Box::new(|| file.read_at(&mut [0u8; 4], 0).map(drop)),
        ),
        ("dfs_write", Box::new(|| dfs.write("/w", b"data"))),
        ("dfs_mkdir", Box::new(|| dfs.create_dir("/d"))),
        ("dfs_remove", Box::new(|| dfs.remove_file("/gone"))),
    ];
    let errnos = [
        (libc::ENOENT, ErrorClass::NotFound),
        (libc::ENOSPC, ErrorClass::NoSpace),
        (libc::ETIMEDOUT, ErrorClass::TimedOut),
        (libc::EINVAL, ErrorClass::InvalidInput),
        (libc::EIO, ErrorClass::Other),
        (libc::EAGAIN, ErrorClass::TryAgain),
        (libc::EINPROGRESS, ErrorClass::TryAgain),
        (libc::EBUSY, ErrorClass::Busy),
    ];
    for (op, act) in &dfs_actions {
        for (errno, class) in errnos {
            if (*op, errno) == ("dfs_remove", libc::ENOENT) {
                continue; // the entry is still there: Error::Unsupported
            }
            ctl.set_fail(op, errno, 0, 1);
            let e = act().unwrap_err();
            dfs_injected(&e, op, errno);
            assert_eq!(e.class(), class, "{e}");
            assert_eq!(e.scope(), ErrorScope::Entry, "{e}");
            assert_eq!(e.may_be_stale_handle(), errno == libc::EINVAL, "{e}");
        }
    }
    let c = Container::open("pool", "objs").unwrap();
    let new_oid = |t| {
        c.oid_allocator()
            .next(t, ObjectClass::UNKNOWN, ClassHints::default())
            .unwrap()
    };
    let o = c
        .object(new_oid(ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    o.put_single(None, b"d", b"a", b"v").unwrap();
    let kv = c
        .kv(new_oid(ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    kv.put(None, "k", b"v").unwrap();
    let a = c.array_create(new_oid(ObjectType::Array), 1, 64).unwrap();
    a.write_at(None, 0, b"array").unwrap();
    let daos_actions: Vec<(&str, Action)> = vec![
        (
            "daos_obj_fetch",
            Box::new(|| o.get_single_vec(None, b"d", b"a").map(drop)),
        ),
        ("daos_kv_get", Box::new(|| kv.get(None, "k").map(drop))),
        (
            "daos_array_read",
            Box::new(|| a.read_at(None, 0, &mut [0u8; 5]).map(drop)),
        ),
    ];
    let ders = [
        (-1002, ErrorClass::StaleHandle),
        (-1011, ErrorClass::TimedOut),
        (-1006, ErrorClass::Unreachable),
        (-1013, ErrorClass::TryAgain),
        (-2018, ErrorClass::TryAgain),
        (-1012, ErrorClass::Busy),
        (-2021, ErrorClass::DataIntegrity),
        (-2026, ErrorClass::DataIntegrity),
        (-1010, ErrorClass::Unsupported),
    ];
    for (op, act) in &daos_actions {
        for (rc, class) in ders {
            ctl.set_fail(op, rc, 0, 1);
            let e = act().unwrap_err();
            assert!(
                matches!(e, Error::Daos { op: got, .. } if got == *op),
                "{e}"
            );
            assert_eq!(e.der(), Some(daos::DerCode::from_rc(rc)), "{e}");
            assert_eq!(e.class(), class, "{e}");
            assert_eq!(e.scope(), ErrorScope::Object, "{e}");
        }
    }
    // The connect errors of errno_injection.
    let e = Dfs::connect("missing", "c").unwrap_err();
    assert!(
        matches!(
            e,
            Error::Daos {
                op: "daos_pool_connect",
                ..
            }
        ),
        "{e}"
    );
    assert_eq!(e.der(), Some(daos::DerCode::NONEXIST));
    assert_eq!(e.class(), ErrorClass::NotFound);
    assert_eq!(e.scope(), ErrorScope::Pool);
    let e = Dfs::connect("pool2", "missing-cont").unwrap_err();
    assert!(
        matches!(
            e,
            Error::Daos {
                op: "daos_cont_open",
                ..
            }
        ),
        "{e}"
    );
    assert_eq!(e.der(), Some(daos::DerCode::NONEXIST));
    assert_eq!(e.class(), ErrorClass::NotFound);
    assert_eq!(e.scope(), ErrorScope::Container);
    let e = Dfs::connect("pool2", "plain-cont").unwrap_err();
    assert!(
        matches!(
            e,
            Error::Dfs {
                op: "dfs_mount",
                errno: libc::EINVAL,
                ..
            }
        ),
        "{e}"
    );
    assert_eq!(e.class(), ErrorClass::InvalidInput);
    assert_eq!(e.scope(), ErrorScope::Mount);
    // EINVAL from DFS may be a stale handle.
    assert!(e.may_be_stale_handle());
}

/// dfs_mount reports ENOENT while a new container has no superblock yet; the
/// crate retries like dfs_connect (7 attempts).
fn mount_enoent_retry() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    ctl.set_fail("dfs_mount", libc::ENOENT, 0, 3);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    assert_eq!(ctl.calls("dfs_mount"), 4);
    dfs.close(T).unwrap();
    ctl.set_fail("dfs_mount", libc::ENOENT, 0, 100);
    let e = Dfs::connect("pool", "cont").unwrap_err();
    assert!(
        matches!(
            e,
            Error::Dfs {
                op: "dfs_mount",
                errno: libc::ENOENT,
                ..
            }
        ),
        "{e}"
    );
    assert_eq!(ctl.calls("dfs_mount"), 4 + 7);
    assert_eq!(ctl.live_conts(), 0);
    assert_eq!(ctl.live_pools(), 0);
    ctl.set_fail("dfs_mount", 0, 0, 0);
}

/// A library that exports only the plain names (`daos_pool_connect`,
/// `daos_cont_open`, no `*2`) works the same.
fn plain_names_variant() {
    init_mock(MockVariant::PlainNames);
    let ctl = MockCtl::open(MockVariant::PlainNames);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    dfs.write("/p", b"plain").unwrap();
    assert_eq!(dfs.read("/p").unwrap(), b"plain");
    let c = dfs.container_handle().unwrap();
    let o = c
        .object(new_oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    o.put_single(None, b"d", b"a", b"v").unwrap();
    drop((o, c));
    dfs.close(T).unwrap();
    assert_eq!(ctl.calls("daos_pool_connect"), 1);
    assert_eq!(ctl.calls("daos_obj_generate_oid"), 1);
    assert_eq!(ctl.live_pools(), 0);
    let info = daos::library_info().unwrap();
    assert!(info.plain_names.contains(&"daos_pool_connect"), "{info:?}");
}

/// The event queue functions are resolved at first use: a library without
/// them loads and serves DFS calls, and a queue reports the first missing
/// function with the library the loader found `daos_init` through.
#[cfg(feature = "eq")]
fn queue_functions_are_optional_at_load() {
    init_mock(MockVariant::NoEq);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    dfs.write("/q", b"bytes").unwrap();
    assert_eq!(dfs.read("/q").unwrap(), b"bytes");
    match daos::eq::Eq::new(&daos::eq::EqOptions::new()) {
        Err(Error::MissingSymbol { name, library, .. }) => {
            assert_eq!(name, "daos_eq_create");
            assert_eq!(
                std::path::Path::new(&library),
                mock_lib(MockVariant::NoEq).as_path()
            );
        }
        other => panic!("{other:?}"),
    }
    dfs.write("/q", b"again").unwrap();
}

/// A library without some of the functions that are resolved one by one
/// loads and serves every call that does not need them.
fn optional_functions_are_resolved_one_by_one() {
    let r = init_mock(MockVariant::FewerOptional);
    assert!(r.library.missing_symbols.is_empty(), "{:?}", r.library);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    dfs.write("/d/f", b"bytes").unwrap();
    assert_eq!(dfs.read("/d/f").unwrap(), b"bytes");
    let names: Vec<String> = dfs
        .read_dir("/d")
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert_eq!(names, ["/d/f"]);
    // The mode of this mount is known without dfs_query, which is absent.
    assert_eq!(dfs.requested_consistency(), Consistency::Auto);
    assert_eq!(dfs.effective_consistency(), EffectiveConsistency::NoDtx);
    // A function that is present works next to the absent ones.
    assert_eq!(dfs.file_type("/d/f").unwrap(), daos::FileType::File);
    assert_eq!(dfs.file_type("/d").unwrap(), daos::FileType::Dir);
    assert_eq!(dfs.try_file_type("/d/none").unwrap(), None);
    // An absent one is named, with the library it was looked for in.
    match dfs.read_dir_plus("/d") {
        Err(Error::MissingSymbol { name, library, .. }) => {
            assert_eq!(name, "dfs_readdirplus");
            assert!(library.ends_with("feweropt/libdfs_mock.so"), "{library}");
        }
        other => panic!("{other:?}"),
    }
    match dfs.attributes() {
        Err(Error::MissingSymbol { name, library, .. }) => {
            assert_eq!(name, "dfs_query");
            assert!(library.ends_with("feweropt/libdfs_mock.so"), "{library}");
        }
        other => panic!("{other:?}"),
    }
    // The layout calls need neither of the two.
    assert_eq!(dfs.layout("/d/f").unwrap().chunk_size, 1 << 20);
    // A move to a new name reaches the lookup of dfs_move, which is absent;
    // nothing moves, and the check before a move, a write, is not made. (A
    // replace ends earlier: this mount runs without DTX.)
    match dfs.rename("/d/f", "/d/g") {
        Err(Error::MissingSymbol { name, library, .. }) => {
            assert_eq!(name, "dfs_move");
            assert!(library.ends_with("feweropt/libdfs_mock.so"), "{library}");
        }
        other => panic!("{other:?}"),
    }
    let ctl = MockCtl::open(MockVariant::FewerOptional);
    assert_eq!(ctl.calls("dfs_osetattr"), 0);
    assert_eq!(dfs.read("/d/f").unwrap(), b"bytes");
    assert!(!dfs.exists("/d/g").unwrap());
    dfs.close(T).unwrap();
}

/// libdfs reports a failure inside a batch after it moved its position past
/// the batch and without writing the count: the batch is dropped, the error
/// is returned once and the listing ends.
fn read_dir_plus_ends_after_a_failed_batch() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    for i in 0..5 {
        dfs.write(&format!("/dir/f{i}"), &vec![b'x'; i]).unwrap();
    }
    dfs.create_dir("/dir/sub").unwrap();
    // A whole listing first: names and metadata side by side.
    let mut all: Vec<(String, u64, bool)> = dfs
        .read_dir_plus("/dir")
        .unwrap()
        .map(|e| {
            let (entry, md) = e.unwrap();
            (entry.path(), md.len(), md.is_dir())
        })
        .collect();
    all.sort();
    assert_eq!(all.len(), 6);
    for (i, (path, len, is_dir)) in all.iter().take(5).enumerate() {
        assert_eq!(
            (path.as_str(), *len, *is_dir),
            (&*format!("/dir/f{i}"), i as u64, false)
        );
    }
    assert_eq!(all[5], ("/dir/sub".to_string(), 0, true));
    assert_eq!(ctl.calls("dfs_readdirplus"), 1);

    ctl.readdirplus_fail_in_batch();
    let mut listing = dfs.read_dir_plus("/dir").unwrap();
    match listing.next() {
        Some(Err(Error::Dfs {
            op: "dfs_readdirplus",
            errno: libc::EIO,
            ..
        })) => {}
        other => panic!("{other:?}"),
    }
    assert!(listing.next().is_none());
    assert!(listing.next().is_none());
    assert_eq!(ctl.calls("dfs_readdirplus"), 2);
    // A new listing starts from the beginning.
    assert_eq!(dfs.read_dir_plus("/dir").unwrap().count(), 6);
    drop(listing);
    dfs.close(T).unwrap();
    assert_eq!(ctl.live_objects(), 0);
}

/// The mount reports the mode it runs in, and calls `dfs_query` only when
/// the mode depends on how the container was created.
fn mount_modes_through_the_library() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let auto = Dfs::connect("pool", "cont").unwrap();
    assert_eq!(auto.effective_consistency(), EffectiveConsistency::NoDtx);
    let options = ConnectOptions::new("pool", "cont").consistency(Consistency::Balanced);
    let balanced = Dfs::connect_with(&options).unwrap();
    assert_eq!(balanced.effective_consistency(), EffectiveConsistency::Dtx);
    assert_eq!(ctl.calls("dfs_mount"), 2);
    assert_eq!(ctl.calls("dfs_query"), 0);
    assert_eq!(ctl.calls("daos_cont_open"), 1);
    balanced.close(T).unwrap();
    // With the variable at 0 the container has to be asked.
    std::env::set_var("DFS_USE_DTX", "0");
    let balanced = Dfs::connect_with(&options).unwrap();
    assert_eq!(ctl.calls("dfs_query"), 1);
    assert_eq!(
        balanced.effective_consistency(),
        EffectiveConsistency::NoDtx
    );
    balanced.close(T).unwrap();
    // A failing query leaves the mount usable.
    ctl.set_fail("dfs_query", libc::EIO, 0, 1);
    let unknown = Dfs::connect_with(&options).unwrap();
    assert_eq!(
        unknown.effective_consistency(),
        EffectiveConsistency::Unknown
    );
    unknown.write("/q", b"1").unwrap();
    for d in [auto, unknown] {
        d.close(T).unwrap();
    }
    assert_eq!(ctl.calls("dfs_umount"), 4);
    assert_eq!(ctl.live_conts(), 0);
}

/// The flags that reach `dfs_mount` across the library for each request.
fn mount_flags_reach_libdfs() {
    // Written out here, not taken from the crate, so that the value checked
    // is the one the library receives.
    const DFS_BALANCED: libc::c_int = 1 << 2;
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let auto = Dfs::connect("pool", "cont").unwrap();
    assert_eq!(ctl.last_mount_flags(), libc::O_RDWR);
    let options = ConnectOptions::new("pool", "cont").consistency(Consistency::Balanced);
    let balanced = Dfs::connect_with(&options).unwrap();
    assert_eq!(ctl.last_mount_flags(), libc::O_RDWR | DFS_BALANCED);
    let options = ConnectOptions::new("pool", "cont")
        .read_only(true)
        .consistency(Consistency::Balanced);
    let read_only = Dfs::connect_with(&options).unwrap();
    assert_eq!(ctl.last_mount_flags(), libc::O_RDONLY | DFS_BALANCED);
    // A container created balanced refuses the first mount of the default
    // request; the second one carries the flag.
    ctl.set_next_create_mode(DFS_BALANCED as u32);
    let pool = Pool::connect("pool").unwrap();
    pool.create_container(&ContainerCreate::new().label("bal").layout(Layout::Posix))
        .unwrap();
    let mounts = ctl.calls("dfs_mount");
    let on_balanced = Dfs::connect("pool", "bal").unwrap();
    assert_eq!(ctl.calls("dfs_mount"), mounts + 2);
    assert_eq!(ctl.last_mount_flags(), libc::O_RDWR | DFS_BALANCED);
    for d in [auto, balanced, read_only, on_balanced] {
        d.close(T).unwrap();
    }
    pool.close(T).unwrap();
}

/// A directory with more entries than one list call gives, emptied while it
/// is listed: no entry is passed over, so it is listed once.
fn a_long_directory_is_removed_in_one_pass() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    assert_eq!(dfs.effective_consistency(), EffectiveConsistency::NoDtx);
    dfs.create_dir("/long").unwrap();
    for i in 0..1100 {
        dfs.create(&format!("/long/{i}")).unwrap();
    }
    let removals = ctl.calls("dfs_remove");
    dfs.remove_dir_all("/long").unwrap();
    assert_eq!(ctl.calls("dfs_remove") - removals, 1101);
    assert!(!dfs.exists("/long").unwrap());
    dfs.close(T).unwrap();
}

/// Structures and argument lists as the C side lays them out: the object
/// information of a file and of a directory, the entries and stat buffers
/// of one listing batch, and the arguments of a move.
fn structures_cross_the_library_as_c_lays_them_out() {
    use daos::ObjectId;
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let options = ConnectOptions::new("pool", "cont").consistency(Consistency::Balanced);
    let dfs = Dfs::connect_with(&options).unwrap();

    // dfs_obj_info_t: class, chunk size and both halves of the object id.
    let class = ObjectClass::RP_3G1;
    let file = dfs
        .open_with(
            "/lay/f",
            OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .create_parents(true)
                .object_class(class.id())
                .chunk_size(4096),
        )
        .unwrap();
    let l = file.layout().unwrap();
    assert_eq!(l.object_class, class);
    assert_eq!(l.chunk_size, 4096);
    // The mock writes type, redundancy and groups into the upper half, a
    // constant into its low bits, and its own counter into the lower half.
    assert_eq!(l.object_id.hi, (13 << 56) | (9 << 48) | (1 << 32) | 0x5eed);
    assert!(l.object_id.lo > 1);
    assert_eq!(l.object_id.class(), class);
    assert_eq!(l.object_id.shards_per_group(), Some(3));
    // The mock leaves the default classes of a file unwritten.
    assert_eq!((l.dir_default_class, l.file_default_class), (None, None));
    assert_eq!(dfs.layout("/lay/f").unwrap(), l);
    let d = dfs.layout("/lay").unwrap();
    assert_eq!(d.object_class, ObjectClass::S1);
    assert_eq!(d.dir_default_class, Some(ObjectClass::S1));
    assert_eq!(
        d.file_default_class,
        Some(ObjectClass::from_id((1 << 24) | 16))
    );
    assert_eq!(d.chunk_size, 1 << 20);
    assert_eq!(d.object_id.hi, (1 << 48) | (1 << 32) | 0x5eed);
    assert_ne!(d.object_id.lo, l.object_id.lo);
    // A library that does not write the id: it is read with dfs_obj2id.
    ctl.obj_info_without_id(true);
    let ids = ctl.calls("dfs_obj2id");
    assert_eq!(file.layout().unwrap(), l);
    assert_eq!(ctl.calls("dfs_obj2id"), ids + 1);
    ctl.obj_info_without_id(false);
    let _: ObjectId = l.object_id;
    file.write_all_at(&[7u8; 1234], 0).unwrap();
    file.close().unwrap();

    // dirent and stat pairs of one batch.
    dfs.write("/lay/second", &[1u8; 99]).unwrap();
    dfs.create_dir("/lay/third").unwrap();
    let mut batch: Vec<(String, u64, bool)> = dfs
        .read_dir_plus("/lay")
        .unwrap()
        .map(|e| {
            let (entry, md) = e.unwrap();
            (
                String::from_utf8(entry.name_bytes().to_vec()).unwrap(),
                md.len(),
                md.is_dir(),
            )
        })
        .collect();
    batch.sort();
    assert_eq!(
        batch,
        [
            ("f".to_string(), 1234, false),
            ("second".to_string(), 99, false),
            ("third".to_string(), 0, true),
        ]
    );

    // The arguments of dfs_move, in the order of the prototype.
    dfs.rename("/lay/second", "/lay/third/renamed").unwrap();
    assert_eq!(ctl.last_move(), "/lay|second|/lay/third|renamed|1");

    // The arguments of dfs_osetattr, called before a move and a removal on a
    // mount without DTX: the group that dfs_ostat gave, here another one than
    // that of the process, and no other flag than DFS_SET_ATTR_GID.
    assert_eq!(ctl.calls("dfs_osetattr"), 0);
    let plain = Dfs::connect("pool", "cont").unwrap();
    plain.write("/lay/odd", b"odd").unwrap();
    let group = plain.metadata("/lay/odd").unwrap().gid() + 4242;
    ctl.set_group(group);
    plain.rename("/lay/odd", "/lay/even").unwrap();
    assert_eq!(ctl.last_setattr(), format!("/lay/odd|32|{group}"));
    assert_eq!(plain.metadata("/lay/even").unwrap().gid(), group);
    plain.remove_file("/lay/even").unwrap();
    assert_eq!(ctl.last_setattr(), format!("/lay/even|32|{group}"));
    assert_eq!(ctl.calls("dfs_osetattr"), 2);
    plain.close(T).unwrap();

    // The arguments of dfs_punch: offset before length, and the length
    // that stands for "to the end".
    let ranged = dfs
        .open_with("/lay/f", OpenOptions::new().read(true).write(true))
        .unwrap();
    ranged.punch(100, 28).unwrap();
    assert_eq!(ctl.last_punch(), "/lay/f|100|28");
    let mut buf = [1u8; 200];
    ranged.read_exact_at(&mut buf, 0).unwrap();
    assert!(buf[..100].iter().chain(&buf[128..]).all(|b| *b == 7));
    assert!(buf[100..128].iter().all(|b| *b == 0));
    ranged.set_len(600).unwrap();
    assert_eq!(ctl.last_punch(), "/lay/f|600|18446744073709551615");
    assert_eq!(ranged.size().unwrap(), 600);
    // One byte past the start of a chunk (4096 here) is refused before
    // the call.
    assert!(matches!(
        ranged.set_len(4097),
        Err(Error::Unsupported { .. })
    ));
    assert_eq!(ctl.last_punch(), "/lay/f|600|18446744073709551615");
    ranged.close().unwrap();

    // The two setters of a directory, and what dfs_obj_get_info then says.
    let mut defaults = daos::DirDefaults::default();
    defaults.object_class = Some(ObjectClass::RP_2G1);
    defaults.chunk_size = Some(1 << 16);
    dfs.set_dir_defaults("/lay/third", &defaults).unwrap();
    let third = dfs.layout("/lay/third").unwrap();
    assert_eq!(third.file_default_class, Some(ObjectClass::RP_2G1));
    assert_eq!(third.dir_default_class, Some(ObjectClass::RP_2G1));
    assert_eq!(third.chunk_size, 1 << 16);
    dfs.create_dir_with("/lay/classed", ObjectClass::RP_3G1)
        .unwrap();
    assert_eq!(
        dfs.layout("/lay/classed").unwrap().object_class,
        ObjectClass::RP_3G1
    );
    dfs.close(T).unwrap();
    assert_eq!(ctl.live_objects(), 0);

    // dfs_attr_t: hints written at dfs_cont_create_with_label, with their
    // terminator, and read back through dfs_query.
    let pool = Pool::connect("pool").unwrap();
    let hints = "file:single,dir:max";
    let spec = daos::cont::ContainerCreate::new()
        .label("hinted")
        .layout(daos::cont::Layout::Posix)
        .chunk_size(1 << 14)
        .object_class(ObjectClass::RP_2G1)
        .hints(hints);
    pool.create_container(&spec).unwrap();
    let hinted = Dfs::connect("pool", "hinted").unwrap();
    let attributes = hinted.attributes().unwrap();
    assert_eq!(attributes.hints, hints);
    assert_eq!(attributes.chunk_size, 1 << 14);
    assert_eq!(attributes.object_class, ObjectClass::RP_2G1);
    assert_eq!(attributes.consistency, Consistency::Relaxed);
    hinted.close(T).unwrap();
    // daos_range_t: a list of three ranges that the library reads in place.
    pool.create_container(&daos::cont::ContainerCreate::new().label("ranges"))
        .unwrap();
    let c = pool.open_container("ranges").unwrap();
    let oid = c
        .oid_allocator()
        .next(
            daos::obj::ObjectType::ArrayByte,
            ObjectClass::S1,
            daos::obj::ClassHints::default(),
        )
        .unwrap();
    let a = c
        .array_open_with_attr(oid, daos::obj::OpenMode::ReadWrite, 1, 64)
        .unwrap();
    let list = [
        daos::array::ArrayRange::new(0, 2),
        daos::array::ArrayRange::new(10, 3),
        daos::array::ArrayRange::new(20, 1),
    ];
    a.write_ranges(None, &list, b"abcdef").unwrap();
    let mut back = [0u8; 6];
    a.read_ranges(None, &list, &mut back).unwrap();
    assert_eq!(&back, b"abcdef");
    let mut one = [0u8; 3];
    a.read_at(None, 10, &mut one).unwrap();
    assert_eq!(&one, b"cde");
}

/// The crate tells the library line from two functions and applies its
/// rules per line. Each line is one library, so one process each.
fn line_follows_the_library_markers() {
    for (variant, line) in [("full", "v26"), ("snap", "v28"), ("noreinit", "other")] {
        assert!(
            run_helper(
                "line_marker",
                &[
                    ("RUST_DAOS_HELPER_VARIANT", variant),
                    ("RUST_DAOS_HELPER_LINE", line),
                ],
            ),
            "{variant}"
        );
    }
}

fn helper_line_marker() {
    use daos::DirDefaults;
    let variant = match std::env::var("RUST_DAOS_HELPER_VARIANT").unwrap().as_str() {
        "full" => MockVariant::Full,
        "snap" => MockVariant::ConnectSnap,
        "noreinit" => MockVariant::NoReinit,
        other => panic!("{other}"),
    };
    let line = std::env::var("RUST_DAOS_HELPER_LINE").unwrap();
    let report = init_mock(variant);
    assert_eq!(report.library.has_connect_snap, line == "v28");
    assert_eq!(report.library.has_reinit, line != "other");
    let ctl = MockCtl::open(variant);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    dfs.create_dir("/d").unwrap();
    let mut ec = DirDefaults::default();
    ec.object_class = Some(ObjectClass::EC_2P1G1);
    let mut plain = DirDefaults::default();
    plain.chunk_size = Some(4096);
    let unsupported = |r: Result<(), Error>| matches!(r, Err(Error::Unsupported { .. }));
    dfs.write("/resized", b"ABCDEFGH").unwrap();
    let resized = dfs
        .open_with("/resized", OpenOptions::new().read(true).write(true))
        .unwrap();
    match line.as_str() {
        // DAOS 2.6.4 would pass an erasure-code default on to
        // sub-directories.
        "v26" => {
            assert!(unsupported(dfs.set_dir_defaults("/d", &ec)));
            assert_eq!(ctl.calls("dfs_obj_set_oclass"), 0);
            dfs.set_dir_defaults("/d", &plain).unwrap();
            dfs.create_dir_with("/c", ObjectClass::RP_2G1).unwrap();
            resized.set_len(2).unwrap();
            resized.punch(0, 1).unwrap();
            assert_eq!(ctl.calls("dfs_punch"), 2);
        }
        "v28" => {
            dfs.set_dir_defaults("/d", &ec).unwrap();
            assert_eq!(ctl.calls("dfs_obj_set_oclass"), 1);
            dfs.set_dir_defaults("/d", &plain).unwrap();
            dfs.create_dir_with("/c", ObjectClass::RP_2G1).unwrap();
            resized.set_len(2).unwrap();
            resized.punch(0, 1).unwrap();
            assert_eq!(ctl.calls("dfs_punch"), 2);
        }
        // An older library: none of these is offered.
        _ => {
            assert!(unsupported(dfs.set_dir_defaults("/d", &ec)));
            assert!(unsupported(dfs.set_dir_defaults("/d", &plain)));
            assert!(unsupported(dfs.create_dir_with("/c", ObjectClass::RP_2G1)));
            assert!(unsupported(resized.set_len(2)));
            assert!(unsupported(resized.punch(0, 1)));
            assert_eq!(ctl.calls("dfs_punch"), 0);
            assert_eq!(ctl.calls("dfs_obj_set_oclass"), 0);
            assert_eq!(ctl.calls("dfs_obj_set_chunk_size"), 0);
            assert_eq!(ctl.calls("dfs_mkdir"), 1);
            // What is not tied to a line works.
            dfs.write("/d/f", b"x").unwrap();
            dfs.rename("/d/f", "/d/g").unwrap();
            dfs.layout("/d/g").unwrap();
        }
    }
    // An erasure-code class for a directory object is refused everywhere.
    assert!(unsupported(
        dfs.create_dir_with("/e", ObjectClass::EC_2P1G1)
    ));
    resized.close().unwrap();
    dfs.close(T).unwrap();
}

/// Moves reach `dfs_move` once, with the handles and names of the two
/// parents in the order of the C prototype.
fn moves_through_the_library() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let plain = Dfs::connect("pool", "cont").unwrap();
    let options = ConnectOptions::new("pool", "cont").consistency(Consistency::Balanced);
    let dtx = Dfs::connect_with(&options).unwrap();
    plain.write("/from/dir/a", b"moved").unwrap();
    plain.create_dir("/to").unwrap();
    plain.rename("/from/dir/a", "/to/b").unwrap();
    assert_eq!(ctl.last_move(), "/from/dir|a|/to|b|1");
    assert_eq!(plain.read("/to/b").unwrap(), b"moved");
    assert!(!plain.exists("/from/dir/a").unwrap());
    assert_eq!(ctl.calls("dfs_move"), 1);
    // The same entry and a refused replace make no call.
    plain.rename("/to/b", "/to/b").unwrap();
    plain.write("/to/c", b"kept").unwrap();
    assert!(matches!(
        plain.rename("/to/b", "/to/c"),
        Err(Error::Unsupported { .. })
    ));
    assert!(matches!(
        plain.rename_dir("/from", "/gone"),
        Err(Error::Unsupported { .. })
    ));
    assert_eq!(ctl.calls("dfs_move"), 1);
    // With a transaction: a replace and a directory move.
    dtx.rename("/to/b", "/to/c").unwrap();
    assert_eq!(ctl.last_move(), "/to|b|/to|c|1");
    assert_eq!(dtx.read("/to/c").unwrap(), b"moved");
    // The servers take the replaced name for absent in the request that the
    // checks make: neither a move nor a removal without a transaction begins.
    let changes = || (ctl.calls("dfs_move"), ctl.calls("dfs_remove"));
    let before = changes();
    ctl.set_fail("dfs_osetattr", libc::ENOENT, 0, 4);
    for refused in [
        plain.rename("/to/c", "/to/e"),
        plain.remove_file("/to/c"),
        plain.remove_all("/to/c"),
        plain.remove_dir_all("/to"),
    ] {
        assert!(matches!(refused, Err(Error::Unsupported { .. })));
    }
    assert_eq!(changes(), before);
    assert!(!plain.exists("/to/e").unwrap());
    assert_eq!(plain.read("/to/c").unwrap(), b"moved");
    dtx.write("/from/dir/deep", b"below").unwrap();
    dtx.rename_dir("/from", "/to/sub").unwrap();
    assert_eq!(ctl.last_move(), "/|from|/to|sub|1");
    assert_eq!(dtx.read("/to/sub/dir/deep").unwrap(), b"below");
    assert_eq!(ctl.calls("dfs_move"), 3);
    // Every handle of the walks was released: only cached directories of
    // the two mounts remain, and they go with the mounts.
    plain.close(T).unwrap();
    dtx.close(T).unwrap();
    assert_eq!(ctl.live_objects(), 0);
}

fn registry_rules() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let a = Dfs::connect("pool", "c1").unwrap();
    let b = Dfs::connect_with(&ConnectOptions::new("pool", "c1")).unwrap();
    assert_eq!(ctl.calls("dfs_mount"), 1, "same key shares the mount");
    assert_eq!(ctl.calls("daos_pool_connect"), 1);
    assert_eq!(ctl.live_objects(), 0);
    a.write("/x", b"1").unwrap();
    assert_eq!(b.read("/x").unwrap(), b"1");
    // Another container of the same pool shares the pool handle.
    let c2 = Dfs::connect("pool", "c2").unwrap();
    assert_eq!(ctl.calls("daos_pool_connect"), 1);
    assert_eq!(ctl.live_conts(), 2);
    let e = Dfs::connect_with(&ConnectOptions::new("pool", "c3").sys_name("other")).unwrap_err();
    assert!(matches!(e, Error::Conflict { what: "system", .. }), "{e}");
    // The other access mode is a separate pool and container handle.
    let ro = Dfs::connect_with(&ConnectOptions::new("pool", "c1").read_only(true)).unwrap();
    assert!(ro.is_read_only());
    assert_eq!(ctl.calls("daos_pool_connect"), 2);
    assert_eq!(ctl.live_pools(), 2);
    assert_eq!(ctl.live_conts(), 3);
    assert_eq!(ro.read("/x").unwrap(), b"1");
    assert!(ro.write("/y", b"1").unwrap_err().is_permission_denied());
    let e = ro
        .open_with("/x", daos::OpenOptions::new().write(true).truncate(true))
        .unwrap_err();
    assert!(
        matches!(&e, Error::Dfs { op: "dfs_open", errno, .. } if *errno == libc::EPERM),
        "{e}"
    );
    assert_eq!(a.read("/x").unwrap(), b"1");
    a.close(T).unwrap();
    drop((a, b, c2, ro));
    assert_eq!(ctl.live_conts(), 0);
    assert_eq!(ctl.live_pools(), 0);
    // The system rule persists after close.
    let e = Dfs::connect_with(&ConnectOptions::new("pool", "c1").sys_name("x")).unwrap_err();
    assert!(matches!(e, Error::Conflict { what: "system", .. }));
}

/// A last close must not re-initialise the library: thread A does I/O and stays alive; thread B closes the
/// last mount and connects again; A then does I/O on a file of the new mount.
/// The mock fails A with EIO if libdaos was finalised and re-initialised.
fn last_close_no_reinit() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    last_close_sequence(|| {});
    assert!(!ctl.trace().contains("fini"));
    assert_eq!(ctl.calls("daos_init"), 1);
}

/// Control for the case above: the same sequence with a daos_fini/daos_init
/// pair (re-initialising the library on last close) makes A fail.
fn mock_detects_fini_then_reinit() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        last_close_sequence(|| {
            assert_eq!(ctl.raw_daos("daos_fini"), 0);
            assert_eq!(ctl.raw_daos("daos_init"), 0);
        })
    }));
    assert!(r.is_err(), "thread A must fail with a stale event");
}

fn last_close_sequence(between: impl FnOnce()) {
    let dfs = Dfs::connect("pool", "cont").unwrap();
    dfs.write("/lastclose/a", b"first").unwrap();
    let (to_a, a_rx) = mpsc::channel::<daos::File>();
    let (to_b, b_rx) = mpsc::channel::<Result<Vec<u8>, String>>();
    let a_dfs = dfs.clone();
    let a = thread::spawn(move || {
        // A: I/O on the first mount, then park.
        let first = a_dfs.read("/lastclose/a").map_err(|e| e.to_string());
        drop(a_dfs);
        to_b.send(first).unwrap();
        let file = a_rx.recv().unwrap();
        let mut buf = vec![0u8; 6];
        let r = file
            .read_exact_at(&mut buf, 0)
            .map(|_| buf)
            .map_err(|e| e.to_string());
        to_b.send(r).unwrap();
    });
    assert_eq!(b_rx.recv().unwrap().unwrap(), b"first");
    // B: close the last mount, then connect again.
    dfs.close(T).unwrap();
    drop(dfs);
    between();
    let dfs2 = Dfs::connect("pool", "cont").unwrap();
    dfs2.write("/lastclose/b", b"second").unwrap();
    to_a.send(dfs2.open("/lastclose/b").unwrap()).unwrap();
    let r = b_rx.recv().unwrap();
    a.join().unwrap();
    assert_eq!(r.expect("thread A I/O after reconnect"), b"second");
    dfs2.remove_all("/lastclose").unwrap();
}

fn fork_child_is_refused_and_drop_is_silent() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    dfs.write("/fk/f", b"data").unwrap();
    let file = dfs.open("/fk/f").unwrap();
    let mut rd = dfs.read_dir("/fk").unwrap();
    let mut w = dfs.writer("/fk/w").unwrap();
    let parent_pid = std::process::id();
    let lib_path = daos::library_info().unwrap().path;
    let code = fork_and_wait(move || {
        let forked = |r: Result<(), Error>| match r {
            Err(Error::Forked {
                created_pid,
                current_pid,
                ..
            }) => created_pid == parent_pid && current_pid != parent_pid,
            _ => false,
        };
        let before: Vec<u64> = [
            "dfs_release",
            "dfs_umount",
            "dfs_lookup",
            "dfs_read",
            "daos_cont_close",
        ]
        .iter()
        .map(|o| ctl.calls(o))
        .collect();
        let mut ok = true;
        ok &= matches!(daos::init_state(), daos::InitState::Forked);
        ok &= forked(Dfs::connect("pool", "cont").map(|_| ()));
        ok &= forked(Dfs::connect("pool", "other").map(|_| ()));
        ok &= forked(dfs.metadata("/fk/f").map(|_| ()));
        ok &= forked(dfs.read("/fk/f").map(|_| ()));
        ok &= forked(file.read_at(&mut [0u8; 4], 0).map(|_| ()));
        ok &= forked(w.write_all(b"x"));
        ok &= forked(rd.next().unwrap().map(|_| ()));
        ok &= forked(dfs.close(T));
        ok &= forked(
            unsafe { daos::init(&InitOptions::new().library_path(mock_lib(MockVariant::Full))) }
                .map(|_| ()),
        );
        // The observers answer from the parent's stored report.
        ok &= daos::library_info().is_ok_and(|i| i.path == lib_path);
        ok &= daos::is_available();
        ok &= daos::init_report().is_some();
        drop(rd);
        drop(w);
        drop(file);
        drop(dfs);
        let after: Vec<u64> = [
            "dfs_release",
            "dfs_umount",
            "dfs_lookup",
            "dfs_read",
            "daos_cont_close",
        ]
        .iter()
        .map(|o| ctl.calls(o))
        .collect();
        ok &= before == after;
        if ok {
            0
        } else {
            1
        }
    });
    assert_eq!(code, 0, "child checks failed");
}

/// A raw clone child (no atfork handler runs) of an initialised process is
/// refused on every call.
#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn raw_clone_child_is_refused_after_init() {
    init_mock(MockVariant::Full);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    dfs.write("/rc/f", b"data").unwrap();
    let file = dfs.open("/rc/f").unwrap();
    let path = mock_lib(MockVariant::Full);
    let lib_path = daos::library_info().unwrap().path;
    let code = raw_clone_and_wait(|| {
        let forked = |r: Result<(), Error>| matches!(r, Err(Error::Forked { .. }));
        let mut ok = true;
        ok &= matches!(daos::init_state(), daos::InitState::Forked);
        // SAFETY: the child is single-threaded; nothing else reads or writes
        // the environment while init runs.
        ok &= forked(unsafe { daos::init(&InitOptions::new().library_path(&path)) }.map(|_| ()));
        // A lock of the allocator may be held for ever here: a refusal must
        // neither allocate nor free.
        let before = CountingAlloc::calls();
        ok &= forked(Dfs::connect("pool", "cont").map(|_| ()));
        ok &= forked(daos::Pool::connect("pool").map(|_| ()));
        ok &= forked(daos::Container::open("pool", "cont").map(|_| ()));
        ok &= CountingAlloc::calls() == before;
        ok &= forked(file.size().map(|_| ()));
        ok &= daos::library_info().is_ok_and(|i| i.path == lib_path);
        ok &= daos::is_available();
        ok &= daos::init_report().is_some();
        i32::from(!ok)
    });
    assert_eq!(code, 0, "child checks failed");
    assert_eq!(file.size().unwrap(), 4);
}

/// A process that is PID 1 of its namespace has a child that is PID 1 of a
/// new nested namespace: equal pids, and the child is still refused.
#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn fork_child_with_equal_pid_is_refused() {
    if !require_wipe() {
        skip("the kernel does not clear the page in children");
    }
    // Skips here, before any fork, when the C mock is not built.
    let _ = mock_lib(MockVariant::Full);
    let (read_fd, write_fd) = ns_pipe();
    // A: before any crate use.
    let code = fork_and_wait(move || {
        // SAFETY: unshare in a single-threaded child.
        if unsafe { libc::unshare(libc::CLONE_NEWUSER | libc::CLONE_NEWPID) } != 0 {
            ns_fail(write_fd, NS_UNSHARE_FAILED);
        }
        // SAFETY: the single-threaded A forks B, PID 1 of the new namespace.
        let b = unsafe { libc::fork() };
        if b < 0 {
            // Not a namespace limit: a failure of the case.
            return 20;
        }
        if b == 0 {
            // SAFETY: alarm has no preconditions.
            unsafe { libc::alarm(20) };
            let code = std::panic::catch_unwind(|| equal_pid_parent(write_fd)).unwrap_or(99);
            // SAFETY: leave without running anything inherited.
            unsafe { libc::_exit(code) };
        }
        wait_bounded(b, Duration::from_secs(15))
    });
    // Every other writer has exited: a read sees the record or end of file.
    // SAFETY: our own descriptor, closed once.
    unsafe { libc::close(write_fd) };
    ns_skip_on_failure(code, read_fd);
    assert_eq!(code, 0, "child checks failed");
}

/// B: PID 1 of its namespace. Initialises, then makes C, PID 1 of a nested
/// namespace, with a raw clone.
#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn equal_pid_parent(write_fd: libc::c_int) -> i32 {
    if std::process::id() != 1 {
        return 10;
    }
    init_mock(MockVariant::Full);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    dfs.write("/ns/f", b"data").unwrap();
    let file = dfs.open("/ns/f").unwrap();
    let path = mock_lib(MockVariant::Full);
    // SAFETY: a clone into a new PID namespace with only SIGCHLD otherwise:
    // a copy of the address space; B has no other thread.
    let c = unsafe {
        libc::syscall(
            libc::SYS_clone,
            (libc::CLONE_NEWPID | libc::SIGCHLD) as libc::c_long,
            0 as libc::c_long,
            0 as libc::c_long,
            0 as libc::c_long,
            0 as libc::c_long,
        )
    };
    if c < 0 {
        ns_fail(write_fd, NS_CLONE_FAILED);
    }
    if c == 0 {
        // C: PID 1 again.
        let both_one = |r: Result<(), Error>| {
            matches!(
                r,
                Err(Error::Forked {
                    created_pid: 1,
                    current_pid: 1,
                    ..
                })
            )
        };
        let mut code = 0;
        // SAFETY: getpid has no preconditions.
        if unsafe { libc::syscall(libc::SYS_getpid) } != 1 {
            code = 11;
        } else if !matches!(daos::init_state(), daos::InitState::Forked) {
            code = 16;
        } else if !both_one(
            // SAFETY: C is single-threaded; nothing else reads or writes the
            // environment while init runs.
            unsafe { daos::init(&InitOptions::new().library_path(&path)) }.map(|_| ()),
        ) {
            code = 12;
        } else if !both_one(Dfs::connect("pool", "cont").map(|_| ())) {
            code = 13;
        } else if !both_one(file.size().map(|_| ())) {
            code = 14;
        }
        // SAFETY: leave without running anything inherited.
        unsafe { libc::_exit(code) };
    }
    let code = wait_bounded(c as libc::pid_t, Duration::from_secs(10));
    if code == 0 && file.size().unwrap() != 4 {
        return 15;
    }
    code
}

fn fork_child_does_not_hang_on_parent_locks() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    dfs.write("/h/f", b"data").unwrap();
    // A parent thread sits inside daos_cont_open (its key reserved in the
    // registry), and another inside dfs_read, holding the mount gate.
    ctl.set_delay("daos_cont_open", 1500);
    ctl.set_delay("dfs_read", 1500);
    let t1 = thread::spawn(|| Dfs::connect("pool", "other").map(|_| ()));
    let d2 = dfs.clone();
    let t2 = thread::spawn(move || d2.read("/h/f").map(|_| ()));
    thread::sleep(Duration::from_millis(300));
    let code = fork_and_wait(move || {
        let start = Instant::now();
        let a = matches!(Dfs::connect("pool", "cont"), Err(Error::Forked { .. }));
        let b = matches!(dfs.metadata("/h/f"), Err(Error::Forked { .. }));
        let c = matches!(dfs.close(T), Err(Error::Forked { .. }));
        drop(dfs);
        let quick = start.elapsed() < Duration::from_millis(500);
        if a && b && c && quick {
            0
        } else {
            1
        }
    });
    assert_eq!(code, 0);
    t1.join().unwrap().unwrap();
    t2.join().unwrap().unwrap();
}

fn fork_before_init_is_fine() {
    let path = mock_lib(MockVariant::Full);
    let code = fork_and_wait(move || {
        let r = unsafe { daos::init(&InitOptions::new().library_path(&path)) };
        if r.is_err() {
            return 2;
        }
        let dfs = Dfs::connect("pool", "cont").unwrap();
        dfs.write("/child", b"1").unwrap();
        if dfs.read("/child").unwrap() == b"1" {
            0
        } else {
            3
        }
    });
    assert_eq!(code, 0);
    init_mock(MockVariant::Full);
    Dfs::connect("pool", "cont")
        .unwrap()
        .write("/parent", b"1")
        .unwrap();
}

/// Wait until `cond` holds; false after 10 s.
fn wait_for(cond: impl Fn() -> bool) -> bool {
    let deadline = Instant::now() + T;
    while !cond() {
        if Instant::now() >= deadline {
            return false;
        }
        thread::sleep(Duration::from_millis(2));
    }
    true
}

/// In a fork child: `init`, `library_info`, `is_available` and a connect all
/// refuse with `Forked` naming `owner`, without waiting.
fn child_refuses_process_state(owner: u32) -> i32 {
    let start = Instant::now();
    let forked = |r: Result<(), Error>| {
        matches!(r, Err(Error::Forked { created_pid, current_pid, .. })
            if created_pid == owner && current_pid != owner)
    };
    let mut ok = true;
    ok &= matches!(daos::init_state(), daos::InitState::Forked);
    ok &= forked(unsafe { daos::init(&InitOptions::default()) }.map(|_| ()));
    ok &= forked(daos::library_info().map(|_| ()));
    ok &= !daos::is_available();
    ok &= forked(Dfs::connect("pool", "cont").map(|_| ()));
    ok &= daos::init_report().is_none();
    let quick = start.elapsed() < Duration::from_secs(2);
    if !ok {
        1
    } else if !quick {
        2
    } else {
        0
    }
}

/// A child forked while a parent thread is inside `daos_init` (holding the
/// init lock) gets `Forked` at once instead of waiting for that lock.
fn fork_during_daos_init() {
    std::env::set_var(daos::LIBDFS_ENV, mock_lib(MockVariant::Full));
    daos::library_info().unwrap();
    let ctl = MockCtl::open(MockVariant::Full);
    ctl.set_delay("daos_init", 2000);
    let t = thread::spawn(|| unsafe { daos::init(&InitOptions::default()) }.map(|_| ()));
    assert!(wait_for(|| ctl.calls("daos_init") == 1));
    let parent = std::process::id();
    let code = fork_and_wait(move || child_refuses_process_state(parent));
    t.join().unwrap().unwrap();
    assert_eq!(code, 0, "child checks failed");
    ctl.set_delay("daos_init", 0);
    assert_eq!(ctl.trace(), "daos_init\ndfs_init\n");
    Dfs::connect("pool", "cont")
        .unwrap()
        .write("/after", b"1")
        .unwrap();
}

/// A child forked while a parent thread is inside the library load of a
/// pre-init `library_info` (holding the loader lock, inside dlopen) gets
/// `Forked` at once and never reaches the loader.
fn fork_during_library_load() {
    let path = mock_lib(MockVariant::Full);
    let dir = std::env::temp_dir().join(format!("rust-daos-load-pause-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::env::set_var("RUST_DAOS_MOCK_LOAD_PAUSE", &dir);
    std::env::set_var(daos::LIBDFS_ENV, &path);
    let t = thread::spawn(daos::library_info);
    let entered = dir.join("entered");
    assert!(
        wait_for(|| entered.exists()),
        "dlopen never reached the pause"
    );
    let parent = std::process::id();
    let code = fork_and_wait(move || child_refuses_process_state(parent));
    std::fs::write(dir.join("release"), b"").unwrap();
    let info = t.join().unwrap().unwrap();
    std::env::remove_var("RUST_DAOS_MOCK_LOAD_PAUSE");
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(code, 0, "child checks failed");
    assert!(info.path.ends_with("full/libdfs_mock.so"));
    init_mock(MockVariant::Full);
}

/// A child of a parent that only probed the library (no init, no thread
/// inside the loader) takes the process state over and initialises.
fn fork_after_probe_child_initialises() {
    std::env::set_var(daos::LIBDFS_ENV, mock_lib(MockVariant::Full));
    assert!(daos::is_available());
    let code = fork_and_wait(|| {
        if !matches!(daos::init_state(), daos::InitState::NotInitialized) {
            return 4;
        }
        if daos::library_info().is_err() {
            return 2;
        }
        if unsafe { daos::init(&InitOptions::default()) }.is_err() {
            return 3;
        }
        if !matches!(daos::init_state(), daos::InitState::Ready(_)) {
            return 5;
        }
        let dfs = Dfs::connect("pool", "cont").unwrap();
        dfs.write("/probe-child", b"1").unwrap();
        i32::from(dfs.read("/probe-child").unwrap() != b"1")
    });
    assert_eq!(code, 0);
    unsafe { daos::init(&InitOptions::default()) }.unwrap();
}

/// A retryable `daos_init` failure leaves nothing behind: a child forked
/// afterwards may initialise.
fn fork_after_retryable_init_failure_child_initialises() {
    std::env::set_var(daos::LIBDFS_ENV, mock_lib(MockVariant::Full));
    daos::library_info().unwrap();
    let ctl = MockCtl::open(MockVariant::Full);
    ctl.set_fail("daos_init", -2034, 0, 1);
    unsafe { daos::init(&InitOptions::default()) }.unwrap_err();
    let code = fork_and_wait(|| match unsafe { daos::init(&InitOptions::default()) } {
        Ok(_) => i32::from(Dfs::connect("pool", "cont").is_err()),
        Err(_) => 2,
    });
    assert_eq!(code, 0);
}

/// The state as seen from the main thread while another thread is inside
/// `init`, before and after.
fn init_state_walks_through_init() {
    use daos::InitState;
    assert!(matches!(daos::init_state(), InitState::NotInitialized));
    std::env::set_var(daos::LIBDFS_ENV, mock_lib(MockVariant::Full));
    daos::library_info().unwrap();
    assert!(
        matches!(daos::init_state(), InitState::NotInitialized),
        "loading is not initialising"
    );
    let ctl = MockCtl::open(MockVariant::Full);
    ctl.set_hold("daos_init", true);
    // SAFETY: while this thread runs init, the case thread and the query
    // thread below only read the mock's state and call init_state(), which
    // touch no environment variable; no other thread exists.
    let t = thread::spawn(|| unsafe { daos::init(&InitOptions::default()) }.map(|_| ()));
    // The other thread is inside daos_init and holds the init lock until
    // the hold is lifted.
    assert!(
        wait_for(|| ctl.held("daos_init")),
        "daos_init never entered"
    );
    // The query does not wait for that lock; the time limit only detects a
    // query that blocks.
    let (tx, rx) = std::sync::mpsc::channel();
    let q = thread::spawn(move || tx.send(daos::init_state()).unwrap());
    let state = rx.recv_timeout(T);
    ctl.set_hold("daos_init", false);
    q.join().unwrap();
    let state = state.expect("init_state waited for the init lock");
    assert!(matches!(state, InitState::Initializing), "{state:?}");
    t.join().unwrap().unwrap();
    match daos::init_state() {
        InitState::Ready(r) => assert!(std::ptr::eq(r, daos::init_report().unwrap())),
        other => panic!("{other:?}"),
    }
}

/// A retryable `daos_init` failure leaves the state at `NotInitialized`.
fn init_state_after_retryable_failure() {
    use daos::InitState;
    std::env::set_var(daos::LIBDFS_ENV, mock_lib(MockVariant::Full));
    daos::library_info().unwrap();
    let ctl = MockCtl::open(MockVariant::Full);
    ctl.set_fail("daos_init", -2034, 0, 1);
    // SAFETY: the case process runs no other thread, so nothing else
    // reads or writes the environment while init runs.
    unsafe { daos::init(&InitOptions::default()) }.unwrap_err();
    assert!(matches!(daos::init_state(), InitState::NotInitialized));
    // SAFETY: the case process runs no other thread, so nothing else
    // reads or writes the environment while init runs.
    unsafe { daos::init(&InitOptions::default()) }.unwrap();
    assert!(matches!(daos::init_state(), InitState::Ready(_)));
}

/// A failed `dfs_init` is `Failed` with the error `init` returned; a fork
/// child of that process is `Forked` and gets no library information.
fn init_state_after_fatal_failure() {
    use daos::InitState;
    std::env::set_var(daos::LIBDFS_ENV, mock_lib(MockVariant::Full));
    daos::library_info().unwrap();
    let ctl = MockCtl::open(MockVariant::Full);
    ctl.set_fail("dfs_init", libc::EIO, 0, 1);
    // SAFETY: the case process runs no other thread, so nothing else
    // reads or writes the environment while init runs.
    let e = unsafe { daos::init(&InitOptions::default()) }.unwrap_err();
    for _ in 0..2 {
        match daos::init_state() {
            InitState::Failed(f) => assert_eq!(f.to_string(), e.to_string()),
            other => panic!("{other:?}"),
        }
    }
    let code = fork_and_wait(|| {
        let start = Instant::now();
        let mut ok = matches!(daos::init_state(), InitState::Forked);
        ok &= daos::init_report().is_none();
        ok &= matches!(daos::library_info(), Err(Error::Forked { .. }));
        ok &= matches!(
            // SAFETY: a fork child has one thread; nothing else touches the
            // environment.
            unsafe { daos::init(&InitOptions::default()) },
            Err(Error::Forked { .. })
        );
        ok &= start.elapsed() < Duration::from_secs(2);
        i32::from(!ok)
    });
    assert_eq!(code, 0, "child checks failed");
}

/// In a fork child of an initialised process, the state is `Forked` while
/// `init_report` and `library_info` keep what the parent had stored.
fn fork_child_of_a_ready_parent_keeps_observers() {
    let r = init_mock(MockVariant::Full);
    let path = r.library.path.clone();
    let code = fork_and_wait(move || {
        let start = Instant::now();
        let mut ok = matches!(daos::init_state(), daos::InitState::Forked);
        ok &= daos::init_report().is_some_and(|r| r.library.path == path);
        ok &= daos::library_info().is_ok_and(|i| i.path == path);
        ok &= matches!(
            // SAFETY: a fork child has one thread; nothing else touches the
            // environment.
            unsafe { daos::init(&InitOptions::new().library_path(mock_lib(MockVariant::Full))) },
            Err(Error::Forked { .. })
        );
        ok &= start.elapsed() < Duration::from_secs(2);
        i32::from(!ok)
    });
    assert_eq!(code, 0, "child checks failed");
}

fn threads_on_one_file() {
    init_mock(MockVariant::Full);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    let data: Vec<u8> = (0..1u32 << 20).map(|i| (i % 253) as u8).collect();
    dfs.write("/mt/f", &data).unwrap();
    let file = std::sync::Arc::new(dfs.open("/mt/f").unwrap());
    let hs: Vec<_> = (0..16usize)
        .map(|t| {
            let file = file.clone();
            let data = data.clone();
            let dfs = dfs.clone();
            thread::spawn(move || {
                let mut buf = vec![0u8; 65536];
                for k in 0..16usize {
                    let off = ((t + k) % 16) * 65536;
                    file.read_exact_at(&mut buf, off as u64).unwrap();
                    assert_eq!(&buf[..], &data[off..off + 65536]);
                }
                dfs.write(&format!("/mt/own{t}"), &buf).unwrap();
            })
        })
        .collect();
    for h in hs {
        h.join().unwrap();
    }
    assert_eq!(dfs.read_dir("/mt").unwrap().count(), 17);
}

// ---------------------------------------------------------------------------
// libdaos layer

use daos::cont::{ContainerCreate, ContainerOptions, Layout};
use daos::obj::{u64_key, ClassHints, ObjectClass, ObjectType, OpenMode};
use daos::tx::{TxMode, TxOptions};
use daos::{Access, Container, Pool};

fn new_oid(c: &Container, t: ObjectType) -> daos::ObjectId {
    c.oid_allocator()
        .next(t, ObjectClass::UNKNOWN, ClassHints::default())
        .unwrap()
}

/// A key with a value of the other kind, as the servers treat it.
fn the_other_kind_of_value_through_the_library() {
    init_mock(MockVariant::Full);
    let c = Container::open("pool", "objs").unwrap();
    for ty in [
        ObjectType::MultiHashed,
        ObjectType::KvHashed,
        ObjectType::ArrayByte,
    ] {
        check_other_kind(&c, ty, new_oid(&c, ty));
        check_reads_of_the_other_kind(&c, ty, new_oid(&c, ty));
        let o = c.object(new_oid(&c, ty), OpenMode::ReadWrite).unwrap();
        check_akey_listing_in_a_transaction(&c, &o, ty != ObjectType::MultiHashed);
    }
    let id = new_oid(&c, ObjectType::MultiHashed);
    let o = c.object(id, OpenMode::ReadWrite).unwrap();
    check_refused_updates(&c, &o);
    check_a_punch_of_cells(&c, new_oid(&c, ObjectType::Array));
    check_another_cell_size(&c, new_oid(&c, ObjectType::Array));
    check_the_last_cells(&c, || new_oid(&c, ObjectType::Array));
    // A transaction that writes the same keys very often.
    let names: Vec<[u8; 1]> = (0..64).map(|a| [a]).collect();
    c.transaction(TxMode::ReadWrite, |tx| {
        for n in 0..300u32 {
            let v = n.to_le_bytes();
            let u = names.iter().fold(o.update(b"d"), |u, a| u.single(a, &v));
            u.tx(tx).execute()?;
        }
        o.put_single(Some(tx), b"d", b"one more", b"v")
    })
    .unwrap();
    let v = o.get_single_vec(None, b"d", &names[63]).unwrap().unwrap();
    assert_eq!(v, 299u32.to_le_bytes());
    let v = o.get_single_vec(None, b"d", b"one more").unwrap().unwrap();
    assert_eq!(v, b"v");
    let e = o.write_records(None, b"d", b"one more", 1, 0, b"r");
    assert_eq!(e.unwrap_err().der(), Some(daos::DerCode::NO_PERM));
}

/// A new container has nothing of one that was destroyed, under the same object id.
fn a_new_container_has_no_old_keys() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let pool = Pool::connect("pool").unwrap();
    let mut id = None;
    for label in ["old", "new"] {
        pool.create_container(&ContainerCreate::new().label(label))
            .unwrap();
        let c = pool.open_container(label).unwrap();
        let id = *id.get_or_insert_with(|| new_oid(&c, ObjectType::MultiHashed));
        let o = c.object(id, OpenMode::ReadWrite).unwrap();
        assert_eq!(o.dkeys().unwrap().count(), 0, "{label}");
        if label == "old" {
            o.put_single(None, b"d", b"a", b"v").unwrap();
            o.put_single(None, b"e", b"a", b"v").unwrap();
            o.punch_dkeys(None, &[b"d"]).unwrap();
        } else {
            // The kind of the old value does not count.
            o.write_records(None, b"d", b"a", 1, 0, b"new").unwrap();
        }
        c.close(T).unwrap();
        pool.destroy_container(label, false).unwrap();
    }

    // Nor does it get anything through the handles of one that was destroyed with force.
    let id = id.unwrap();
    let open = |label| {
        let posix = ContainerCreate::new().layout(daos::cont::Layout::Posix);
        pool.create_container(&posix.chunk_size(4 << 20).label(label))
            .unwrap();
        pool.open_container(label).unwrap()
    };
    let old = open("forced");
    let uuid = old.uuid().to_string();
    let (coh, array) = (old.as_raw(), new_oid(&old, ObjectType::Array));
    let mut new = None;
    check_after_a_forced_destroy(old, id, || {
        pool.destroy_container(&uuid, true).unwrap();
        new = Some(open("next"));
        // The crate looks for the sizes of an array first, so it does not come this far.
        let open = ctl.live_objs();
        assert_eq!(ctl.raw_array_create(coh, array), -1002);
        assert_eq!(ctl.live_objs(), open);
    });
    let new = new.unwrap();
    let n = new.object(id, OpenMode::ReadWrite).unwrap();
    assert_eq!(n.dkeys().unwrap().count(), 0);
    assert_eq!(new.list_snapshots().unwrap().len(), 0);
    drop(n);
    new.close(T).unwrap();
    pool.destroy_container("next", false).unwrap();

    // A destroyed container stays away, whatever the number of labels and destroys.
    let again = |i| format!("gone-{}", i % 300);
    for i in 0..600 {
        pool.create_container(&ContainerCreate::new().label(again(i)))
            .unwrap();
        pool.destroy_container(&again(i), false).unwrap();
    }
    for i in 0..300 {
        assert!(pool.open_container(&again(i)).unwrap_err().is_not_found());
    }
    // This is a label, because `g` is no digit of a UUID.
    let label = "0000000g-0000-0000-0000-000000000000";
    pool.create_container(&ContainerCreate::new().label(label))
        .unwrap();
}

/// A container is destroyed with force while the C stand-in mounts and unmounts it again and
/// again. Each mount is done, or it does not find the container.
fn a_mount_during_a_forced_destroy() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let pool = Pool::connect("pool").unwrap();
    for _ in 0..500 {
        let posix = ContainerCreate::new().layout(Layout::Posix);
        pool.create_container(&posix.label("short")).unwrap();
        let c = pool.open_container("short").unwrap();
        // The first mount of the crate starts libdfs.
        drop(c.mount_dfs().unwrap());
        let uuid = c.uuid().to_string();
        let (poh, coh) = (pool.as_raw(), c.as_raw());
        let mounted = std::sync::Barrier::new(2);
        let rc = thread::scope(|s| {
            let mounts = s.spawn(|| {
                let mut rc = ctl.raw_mount(poh, coh);
                mounted.wait();
                assert_eq!(rc, 0);
                while rc == 0 {
                    rc = ctl.raw_mount(poh, coh);
                }
                rc
            });
            mounted.wait();
            pool.destroy_container(&uuid, true).unwrap();
            mounts.join().unwrap()
        });
        assert_eq!(rc, libc::ENOENT);
        c.close(T).unwrap();
    }
}

/// A full walk: pool, the four creation routes, object, KV, array and a
/// transaction; then close. Checks the order of the close calls, that every
/// handle and property list was released, and that no commit came from a
/// foreign thread.
fn libdaos_walk_and_close_order() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let pool = Pool::connect("pool").unwrap();
    pool.create_container(&ContainerCreate::new().label("px").layout(Layout::Posix))
        .unwrap();
    pool.create_container(&ContainerCreate::new().layout(Layout::Posix))
        .unwrap();
    pool.create_container(&ContainerCreate::new().label("ob"))
        .unwrap();
    let anon = pool.create_container(&ContainerCreate::new()).unwrap();
    for op in [
        "dfs_cont_create_with_label",
        "dfs_cont_create",
        "daos_cont_create_with_label",
        "daos_cont_create",
    ] {
        assert_eq!(ctl.calls(op), 1, "{op}");
    }
    assert_eq!(ctl.containers(), 4);
    let px = pool.open_container("px").unwrap();
    let dfs = px.mount_dfs().unwrap();
    dfs.write("/f", b"posix").unwrap();
    assert_eq!(px.properties().unwrap().layout, Some(Layout::Posix));
    assert_eq!(ctl.live_props(), 0);
    let c = pool.open_container("ob").unwrap();
    assert!(pool.open_container(&anon.to_string()).is_ok());
    let o = c
        .object(new_oid(&c, ObjectType::DkeyUint64), OpenMode::ReadWrite)
        .unwrap();
    for k in 0..20u64 {
        o.put_single(None, &u64_key(k), b"a", &k.to_le_bytes())
            .unwrap();
    }
    assert_eq!(o.max_dkey_u64(None).unwrap(), Some(19));
    assert_eq!(o.dkeys().unwrap().batch_size(3, 64).count(), 20);
    let kv = c
        .kv(new_oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    kv.put(None, "k", b"v").unwrap();
    let a = c
        .array_create(new_oid(&c, ObjectType::Array), 1, 128)
        .unwrap();
    a.write_at(None, 0, b"array").unwrap();
    let mut buf = [0u8; 5];
    assert_eq!(a.read_at(None, 0, &mut buf).unwrap().counts(), None);
    assert_eq!(&buf, b"array");
    c.transaction(TxMode::ReadWrite, |tx| kv.put(Some(tx), "t", b"1"))
        .unwrap();
    assert_eq!(kv.get(None, "t").unwrap().as_deref(), Some(&b"1"[..]));
    assert_eq!(ctl.live_txs(), 0);
    assert_eq!(ctl.tx_cross_thread(), 0);
    assert_eq!(ctl.live_objs(), 3);
    c.close(T).unwrap();
    assert_eq!(ctl.live_objs(), 0);
    let trace = ctl.trace();
    let close = trace.rfind("daos_cont_close").unwrap();
    for op in ["daos_array_close", "daos_kv_close", "daos_obj_close"] {
        assert!(
            trace.rfind(op).unwrap() < close,
            "{op} before daos_cont_close"
        );
    }
    px.close(T).unwrap();
    assert!(dfs.is_closed());
    drop((o, kv, a, dfs, px, c));
    pool.destroy_container("ob", false).unwrap();
    pool.close(T).unwrap();
    assert_eq!(ctl.live_conts(), 0);
    assert_eq!(ctl.live_pools(), 0);
    assert_eq!(ctl.live_props(), 0);
    assert!(!trace.contains("fini"));
}

/// A library without the KV group: DFS and objects work, KV reports the
/// missing symbol at first use.
/// What the library reports when a key query finds nothing, and what the
/// crate makes of it; which queries reach the library inside a transaction.
fn nothing_found_through_the_library() {
    use daos::obj::{Extreme, KeyLevel, KeyQuery, Recx};
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let pool = Pool::connect("pool").unwrap();
    pool.create_container(&ContainerCreate::new().label("q"))
        .unwrap();
    let c = pool.open_container("q").unwrap();
    let object = |ty: ObjectType, class: ObjectClass| {
        let oid = c
            .oid_allocator()
            .next(ty, class, ClassHints::default())
            .unwrap();
        c.object(oid, OpenMode::ReadWrite).unwrap()
    };
    let raw = |o: &daos::obj::Object, flags: u64, dkey: RawKey<'_>, akey: RawKey<'_>| {
        raw_query(ctl.query_fn(), o.as_raw(), flags, dkey, akey)
    };
    let max = RAW_GET_MAX;

    // An object without dkeys.
    let empty = object(ObjectType::MultiUint64, ObjectClass::S1);
    assert_eq!(empty.max_dkey_u64(None).unwrap(), None);
    let out = raw(&empty, max | RAW_GET_DKEY, RawKey::Find, RawKey::Int(3));
    assert_eq!((out.rc, out.dkey), (0, (0, RAW_MARK)));

    // The key 0 is a key.
    let zero = object(ObjectType::MultiUint64, ObjectClass::S1);
    zero.write_records(None, &u64_key(0), &u64_key(3), 1, 4, b"ab")
        .unwrap();
    assert_eq!(zero.max_dkey_u64(None).unwrap(), Some(0));
    let out = raw(&zero, max | RAW_GET_DKEY, RawKey::Find, RawKey::Int(3));
    assert_eq!((out.rc, out.dkey), (0, (8, 0)));

    // A given akey that is not there; a given akey without the extent.
    let m = object(ObjectType::MultiUint64, ObjectClass::S1);
    for d in [5u64, 9] {
        m.put_single(None, &u64_key(d), &u64_key(3), b"v").unwrap();
    }
    m.write_records(None, &u64_key(7), &u64_key(4), 1, 2, b"ab")
        .unwrap();
    assert_eq!(m.max_recx(None, 7, 77).unwrap(), None);
    assert_eq!(m.max_recx(None, 7, 4).unwrap(), Some(Recx::new(2, 2)));
    let q = KeyQuery::dkey(Extreme::Max).akey(KeyLevel::Given(4));
    assert_eq!(m.query_key(None, q).unwrap().unwrap().dkey, 9);
    assert_eq!(m.query_key(None, q.recx(true)).unwrap().unwrap().dkey, 7);
    let out = raw(&m, max | RAW_GET_RECX, RawKey::Int(7), RawKey::Int(77));
    assert_eq!((out.rc, out.dkey, out.recx), (0, (8, 7), (0, 0)));
    // Dkeys exist and none holds the akey that is asked for.
    let out = raw(
        &m,
        max | RAW_GET_DKEY | RAW_GET_RECX,
        RawKey::Find,
        RawKey::Int(77),
    );
    assert_eq!((out.rc, out.dkey, out.recx), (0, (0, RAW_MARK), (0, 0)));
    let q = KeyQuery::dkey(Extreme::Max)
        .akey(KeyLevel::Given(77))
        .recx(true);
    assert_eq!(m.query_key(None, q).unwrap(), None);
    // An akey that is looked for under a given dkey is not written back.
    let out = raw(&m, max | RAW_GET_AKEY, RawKey::Int(7), RawKey::Find);
    assert_eq!((out.rc, out.akey), (0, RAW_MARK));

    // Both keys and the extent are looked for: a dkey whose largest akey
    // holds a single value is passed over.
    let both = object(ObjectType::MultiUint64, ObjectClass::S1);
    for k in [1u64, 3, 5, 9] {
        both.put_single(None, &u64_key(k), &u64_key(k + 100), b"v")
            .unwrap();
        both.write_records(None, &u64_key(k), &u64_key(7), 1, k * 10, b"r")
            .unwrap();
    }
    let all = max | RAW_GET_DKEY | RAW_GET_AKEY | RAW_GET_RECX;
    let out = raw(&both, all, RawKey::Find, RawKey::Find);
    assert_eq!(
        (out.rc, out.dkey, out.akey, out.recx),
        (0, (0, RAW_MARK), RAW_MARK, (0, 0))
    );
    both.write_records(None, &u64_key(8), &u64_key(7), 1, 80, b"r")
        .unwrap();
    let out = raw(&both, all, RawKey::Find, RawKey::Find);
    assert_eq!(
        (out.rc, out.dkey, out.akey, out.recx),
        (0, (8, 8), 7, (80, 1))
    );

    // Transactions. An object of one group with more than two shards, or
    // with a number its id does not show, is asked for its dkey without a
    // transaction or in a snapshot transaction only; a refusal makes no
    // call of the library at all.
    let snapshot = c.create_snapshot().unwrap();
    for class in [ObjectClass::RP_3G1, ObjectClass::from_id(80)] {
        let o = object(ObjectType::MultiUint64, class);
        o.write_records(None, &u64_key(5), &u64_key(3), 1, 4, b"ab")
            .unwrap();
        let tx = c.tx(TxMode::ReadOnly).unwrap();
        let before = ctl.trace();
        let r = o.max_dkey_u64(Some(&tx));
        assert!(matches!(r, Err(Error::Unsupported { .. })), "{r:?}");
        assert_eq!(ctl.trace(), before, "{class:?}");
        tx.close().unwrap();
        let tx = c.snapshot_tx(snapshot.epoch).unwrap();
        let before = ctl.trace();
        o.max_dkey_u64(Some(&tx)).unwrap();
        let after = ctl.trace();
        assert_eq!(&after[before.len()..], "daos_obj_query_key\n", "{class:?}");
        tx.close().unwrap();
    }
    let o = object(ObjectType::MultiUint64, ObjectClass::S1);
    o.write_records(None, &u64_key(5), &u64_key(3), 1, 4, b"ab")
        .unwrap();
    let tx = c.tx(TxMode::ReadOnly).unwrap();
    assert_eq!(o.max_dkey_u64(Some(&tx)).unwrap(), Some(5));
    tx.close().unwrap();
}

/// The record extent of a byte akey: what reaches the library.
fn record_extent_of_a_byte_akey_through_the_library() {
    use daos::obj::{Extreme, KeyLevel, Recx};
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let pool = Pool::connect("pool").unwrap();
    pool.create_container(&ContainerCreate::new().label("x"))
        .unwrap();
    let c = pool.open_container("x").unwrap();
    // The akey at an odd offset of a larger buffer.
    let storage = [0xEEu8, 0x00, 0x01, b'a', 0xEE];
    let akey = &storage[1..4];
    let o = c
        .object(new_oid(&c, ObjectType::DkeyUint64), OpenMode::ReadWrite)
        .unwrap();
    o.write_records(None, &u64_key(5), akey, 1, 10, b"abcd")
        .unwrap();
    o.write_records(None, &u64_key(7), akey, 1, 3, b"ab")
        .unwrap();
    o.write_records(None, &u64_key(7), akey, 1, 40, b"abcdef")
        .unwrap();
    o.put_single(None, &u64_key(9), b"other", b"v").unwrap();
    let find = KeyLevel::Find;
    for (which, dkey, want) in [
        (Extreme::Max, find, (7, Recx::new(40, 6))),
        (Extreme::Min, find, (5, Recx::new(10, 4))),
        (Extreme::Max, KeyLevel::Given(7), (7, Recx::new(40, 6))),
        (Extreme::Min, KeyLevel::Given(7), (7, Recx::new(3, 2))),
    ] {
        let before = ctl.trace();
        assert_eq!(o.query_recx(None, which, dkey, akey).unwrap(), Some(want));
        assert_eq!(&ctl.trace()[before.len()..], "daos_obj_query_key\n");
        let [flags, dkey_at, dkey_len, dkey_room, akey_at, akey_len, akey_room] = ctl.last_query();
        let extreme = match which {
            Extreme::Max => RAW_GET_MAX,
            _ => RAW_GET_MIN,
        };
        let looked_for = match dkey {
            KeyLevel::Find => RAW_GET_DKEY,
            _ => 0,
        };
        // The akey is given, never looked for; it is the caller's slice.
        assert_eq!(flags, extreme | looked_for | RAW_GET_RECX);
        assert_eq!(akey_at, akey.as_ptr() as u64);
        assert_eq!((akey_len, akey_room), (3, 3));
        assert_eq!(dkey_at % 8, 0);
        assert_eq!((dkey_len, dkey_room), (8, 8));
    }
    let empty = c
        .object(new_oid(&c, ObjectType::DkeyUint64), OpenMode::ReadWrite)
        .unwrap();
    assert_eq!(
        empty.query_recx(None, Extreme::Max, find, akey).unwrap(),
        None
    );
    let zero = c
        .object(new_oid(&c, ObjectType::DkeyUint64), OpenMode::ReadWrite)
        .unwrap();
    zero.write_records(None, &u64_key(0), akey, 1, 4, b"ab")
        .unwrap();
    assert_eq!(
        zero.query_recx(None, Extreme::Max, find, akey).unwrap(),
        Some((0, Recx::new(4, 2)))
    );
    assert_eq!(
        o.query_recx(None, Extreme::Max, KeyLevel::Given(9), akey)
            .unwrap(),
        None
    );
}

/// Conditional punch and the punch of several dkeys through the library.
fn conditional_punch_through_the_library() {
    use daos::obj::Cond;
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let pool = Pool::connect("pool").unwrap();
    pool.create_container(&ContainerCreate::new().label("p"))
        .unwrap();
    let c = pool.open_container("p").unwrap();
    let object = || {
        c.object(new_oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
            .unwrap()
    };
    let has =
        |o: &daos::obj::Object, d: &[u8], a: &[u8]| o.get_single_vec(None, d, a).unwrap().is_some();
    let not_found = |r: &Result<(), Error>| matches!(r, Err(e) if e.is_not_found());
    let o = object();
    for a in [&b"a"[..], b"b", b"c", b"present"] {
        o.put_single(None, b"d", a, b"v").unwrap();
    }
    let r = o.punch_akeys_with(None, Cond::PUNCH, b"d", &[b"present", b"missing"]);
    assert!(not_found(&r), "{r:?}");
    assert!(has(&o, b"d", b"present"));
    o.punch_akeys_with(None, Cond::PUNCH, b"d", &[b"a", b"b"])
        .unwrap();
    assert!(!has(&o, b"d", b"a") && !has(&o, b"d", b"b") && has(&o, b"d", b"c"));
    let n = ctl.calls("daos_obj_punch_akeys");
    o.punch_akeys_with(None, Cond::PUNCH, b"d", &[]).unwrap();
    assert_eq!(ctl.calls("daos_obj_punch_akeys"), n);
    let r = o.punch_dkey_with(None, Cond::PUNCH, b"never");
    assert!(not_found(&r), "{r:?}");
    o.punch_dkey_with(None, Cond::PUNCH, b"d").unwrap();
    assert!(!has(&o, b"d", b"c"));
    // Three dkeys: one call of the library for each.
    let keys: [&[u8]; 3] = [b"k1", b"k2", b"k3"];
    for k in keys {
        o.put_single(None, k, b"a", b"v").unwrap();
    }
    let before = ctl.trace();
    o.punch_dkeys(None, &keys).unwrap();
    assert_eq!(
        &ctl.trace()[before.len()..],
        "daos_obj_punch_dkeys\n".repeat(3)
    );
    assert!(keys.iter().all(|k| !has(&o, k, b"a")));

    // In a transaction, for a dkey and for an akey that were committed
    // before, with a neighbour that must stay. The key is the only record
    // of its object, or it has records written before and after it.
    for crowd in [false, true] {
        for commit in [true, false] {
            for akey_level in [false, true] {
                let o = object();
                if crowd {
                    for i in 0..8u8 {
                        o.put_single(None, &[b'x', i], b"a", b"v").unwrap();
                    }
                }
                o.put_single(None, b"key", b"a", b"v").unwrap();
                o.put_single(None, b"key", b"keep", b"v").unwrap();
                o.put_single(None, b"other", b"a", b"v").unwrap();
                if crowd {
                    for i in 0..8u8 {
                        o.put_single(None, &[b'y', i], b"a", b"v").unwrap();
                    }
                }
                let mut tx = c.tx(TxMode::ReadWrite).unwrap();
                if akey_level {
                    o.punch_akeys_with(Some(&tx), Cond::PUNCH, b"key", &[b"a"])
                        .unwrap();
                } else {
                    o.punch_dkey_with(Some(&tx), Cond::PUNCH, b"key").unwrap();
                }
                // Nothing is seen outside before the transaction ends,
                // nor read back inside it.
                assert!(has(&o, b"key", b"a"));
                let inside = o.get_single_vec(Some(&tx), b"key", b"a").unwrap();
                assert_eq!(inside.as_deref(), Some(&b"v"[..]));
                if commit {
                    tx.commit().unwrap();
                } else {
                    tx.abort().unwrap();
                }
                tx.close().unwrap();
                let what = format!("crowd {crowd} commit {commit} akey {akey_level}");
                assert_eq!(has(&o, b"key", b"a"), !commit, "{what}");
                assert_eq!(has(&o, b"key", b"keep"), !commit || akey_level, "{what}");
                assert!(has(&o, b"other", b"a"), "{what}");
                if crowd {
                    assert!(
                        has(&o, &[b'x', 3], b"a") && has(&o, &[b'y', 3], b"a"),
                        "{what}"
                    );
                }
            }
        }
    }
    // A key first written in the same transaction is not found.
    let o = object();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    o.put_single(Some(&tx), b"new", b"a", b"v").unwrap();
    let r = o.punch_dkey_with(Some(&tx), Cond::PUNCH, b"new");
    assert!(not_found(&r), "{r:?}");
    tx.commit().unwrap();
    tx.close().unwrap();
    assert!(has(&o, b"new", b"a"));
}

/// Reads in a transaction see committed data, and the size of an array
/// changes at the commit, through the library.
fn committed_reads_through_the_library() {
    init_mock(MockVariant::Full);
    let pool = Pool::connect("pool").unwrap();
    pool.create_container(&ContainerCreate::new().label("t"))
        .unwrap();
    let c = pool.open_container("t").unwrap();
    let o = c
        .object(new_oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    let kv = c
        .kv(new_oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    let a = c
        .array_open_with_attr(
            new_oid(&c, ObjectType::ArrayByte),
            OpenMode::ReadWrite,
            1,
            64,
        )
        .unwrap();
    o.put_single(None, b"d", b"a", b"old").unwrap();
    kv.put(None, "k", b"old").unwrap();
    for commit in [false, true] {
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        o.put_single(Some(&tx), b"d", b"a", b"new").unwrap();
        o.put_single(Some(&tx), b"e", b"a", b"new").unwrap();
        kv.put(Some(&tx), "k", b"new").unwrap();
        a.write_at(Some(&tx), 7, b"x").unwrap();
        let get = |d: &[u8]| o.get_single_vec(Some(&tx), d, b"a").unwrap();
        assert_eq!(get(b"d").as_deref(), Some(&b"old"[..]));
        assert_eq!(get(b"e"), None);
        let dkeys: Vec<Vec<u8>> = o
            .dkeys_in(&tx)
            .unwrap()
            .collect::<daos::Result<_>>()
            .unwrap();
        assert_eq!(dkeys, [b"d".to_vec()]);
        assert_eq!(
            kv.get(Some(&tx), "k").unwrap().as_deref(),
            Some(&b"old"[..])
        );
        assert_eq!(a.size(Some(&tx)).unwrap(), 0);
        assert_eq!(a.size(None).unwrap(), 0);
        let mut buf = [0xEEu8; 8];
        assert_eq!(a.read_at_to_end(Some(&tx), 0, &mut buf).unwrap(), 0);
        assert_eq!(buf, [0xEE; 8], "nothing below the old end");
        if commit {
            tx.commit().unwrap();
        } else {
            tx.abort().unwrap();
        }
        tx.close().unwrap();
        let want = if commit { 8 } else { 0 };
        assert_eq!(a.size(None).unwrap(), want, "commit {commit}");
    }
    assert_eq!(
        o.get_single_vec(None, b"e", b"a").unwrap().as_deref(),
        Some(&b"new"[..])
    );
    let mut buf = [0xEEu8; 8];
    assert_eq!(a.read_at_to_end(None, 0, &mut buf).unwrap(), 8);
    assert_eq!(&buf, b"\0\0\0\0\0\0\0x");
    array_sizes_in_transactions(&c, &a);
    transactions_of_destroy_and_record_akeys(&c);
    an_array_created_by_two_threads(&c);
    an_array_in_a_container_open_for_reading(&c);
    records_under_a_key(&c);
    the_conditions_of_an_insert(&c);
    drop((o, kv, a));
    c.close(T).unwrap();
}

/// A key-value object has one value for a key. Records there, under any akey, are
/// not replaced, and an insert that loses against another one stores nothing.
fn records_under_a_key(c: &Container) {
    let id = new_oid(c, ObjectType::KvHashed);
    let o = c.object(id, OpenMode::ReadWrite).unwrap();
    let kv = c.kv(id, OpenMode::ReadWrite).unwrap();
    o.write_records(None, b"k", b"other", 1, 0, b"old").unwrap();
    let e = kv.put_if_absent(None, "k", b"new").unwrap_err();
    assert_eq!(e.der().unwrap().name(), "DER_NO_PERM");
    // In a transaction the commit is refused, and stores nothing of it.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    kv.put(Some(&tx), "also", b"new").unwrap();
    assert!(kv.put_if_absent(Some(&tx), "k", b"new").unwrap());
    let e = tx.commit().unwrap_err();
    assert_eq!(e.der().unwrap().name(), "DER_NO_PERM");
    tx.close().unwrap();
    for key in ["k", "also"] {
        assert_eq!(kv.size(None, key).unwrap(), None, "{key}");
    }
    let mut b = *b"---";
    o.read_records(None, b"k", b"other", 1, 0, &mut b).unwrap();
    assert_eq!(&b, b"old");
    assert!(kv.put_if_absent(None, "free", b"first").unwrap());
    assert!(!kv.put_if_absent(None, "free", b"again").unwrap());
    assert_eq!(kv.get(None, "free").unwrap().unwrap(), b"first");

    // The servers take the changes of a transaction in their order, and a key that was
    // removed still takes the kind it had, until they clean up some time later.
    type Steps<'a> = &'a dyn Fn(&daos::Tx<'_>) -> daos::Result<()>;
    let records = |tx: Option<&daos::Tx<'_>>, key: &str| {
        o.write_records(tx, key.as_bytes(), b"other", 1, 0, b"new")
    };
    let refused: [(&str, Steps<'_>); 3] = [
        ("free-2", &|tx| {
            records(Some(tx), "free-2")?;
            assert!(kv.put_if_absent(Some(tx), "free-2", b"new")?);
            Ok(())
        }),
        ("k", &|tx| {
            kv.put(Some(tx), "k", b"new")?;
            kv.remove(Some(tx), "k")
        }),
        ("k", &|tx| {
            kv.remove(Some(tx), "k")?;
            kv.put(Some(tx), "k", b"new")
        }),
    ];
    for (key, steps) in refused {
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        kv.put(Some(&tx), "also", b"new").unwrap();
        steps(&tx).unwrap();
        let e = tx.commit().unwrap_err();
        assert_eq!(e.der().unwrap().name(), "DER_NO_PERM", "{key}");
        tx.close().unwrap();
        // Nor is there a value of the other kind.
        let left = o.dkeys().unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(left, [b"free", &b"k"[..]], "{key}");
        assert_eq!(kv.size(None, "k").unwrap(), None, "{key}");
    }
    let mut b = *b"---";
    o.read_records(None, b"k", b"other", 1, 0, &mut b).unwrap();
    assert_eq!(&b, b"old");

    // There is no akey to punch, and no other value under another name.
    let e = o.punch_akeys(None, b"k", &[b"other"]).unwrap_err();
    assert_eq!(e.der().unwrap().name(), "DER_INVAL");
    let mut b = *b"---";
    o.read_records(None, b"k", b"any", 1, 0, &mut b).unwrap();
    assert_eq!(&b, b"old");
    o.put_single(None, b"free", b"any", b"second").unwrap();
    assert_eq!(kv.get(None, "free").unwrap().unwrap(), b"second");

    // A removal takes records that came later too. Only records come back.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    kv.remove(Some(&tx), "k").unwrap();
    // The stand-in has room for keys of 256 bytes.
    for len in [256, 257] {
        let r = kv.remove(Some(&tx), &"k".repeat(len));
        assert_eq!(r.is_ok(), len == 256, "{r:?}");
    }
    o.write_records(None, b"k", b"other", 1, 5, b"later")
        .unwrap();
    tx.commit().unwrap();
    tx.close().unwrap();
    let mut b = [b'-'; 10];
    o.read_records(None, b"k", b"other", 1, 0, &mut b).unwrap();
    assert_eq!(b, [b'-'; 10]);
    let e = kv.put(None, "k", b"new").unwrap_err();
    assert_eq!(e.der().unwrap().name(), "DER_NO_PERM");
    records(None, "k").unwrap();

    // An object of the last type of DAOS, where each akey has a value of its own.
    let id = new_oid(c, ObjectType::MultiHashed);
    let id = daos::ObjectId::new(id.lo, (id.hi & (u64::MAX >> 8)) | (14 << 56));
    assert_eq!(id.object_type(), None);
    let o = c.object(id, OpenMode::ReadWrite).unwrap();
    o.put_single(None, b"d", b"a", b"v").unwrap();
    for (akey, stored) in [(b"b", true), (b"a", false)] {
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        o.write_records(Some(&tx), b"d", akey, 1, 0, b"new")
            .unwrap();
        let refused = tx.commit().err().map(|e| e.der().unwrap());
        assert_eq!(refused, (!stored).then_some(daos::DerCode::NO_PERM));
        tx.close().unwrap();
        let mut b = *b"---";
        o.read_records(None, b"d", akey, 1, 0, &mut b).unwrap();
        assert_eq!(&b, if stored { b"new" } else { b"---" });
    }
    let v = o.get_single_vec(None, b"d", b"a").unwrap();
    assert_eq!(v.as_deref(), Some(&b"v"[..]));
}

/// Without a transaction libdaos gets both conditions, for the dkey and for its
/// value, and with one none.
fn the_conditions_of_an_insert(c: &Container) {
    use daos::obj::Cond;
    let ctl = MockCtl::open(MockVariant::Full);
    let kv = c
        .kv(new_oid(c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    let both = (Cond::DKEY_INSERT | Cond::AKEY_INSERT).bits();
    assert!(kv.put_if_absent(None, "k", b"v").unwrap());
    assert_eq!(ctl.last_put_flags(), both);
    kv.put(None, "k", b"v").unwrap();
    assert_eq!(ctl.last_put_flags(), 0);
    assert!(kv.put_if_absent(None, "k2", b"v").unwrap());
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    assert!(kv.put_if_absent(Some(&tx), "k3", b"v").unwrap());
    assert_eq!(ctl.last_put_flags(), 0);
    tx.commit().unwrap();
    tx.close().unwrap();
    let ids = c.oid_allocator();
    let (ty, class) = (ObjectType::KvHashed, ObjectClass::EC_2P1G1);
    let id = ids.next(ty, class, ClassHints::default()).unwrap();
    let ec = c.kv(id, OpenMode::ReadWrite).unwrap();
    assert!(kv.put_if_absent(None, "k4", b"v").unwrap());
    assert!(ec.put_if_absent(None, "k", b"v").unwrap());
    assert_eq!(ctl.last_put_flags(), 0);
}

/// Refused, and no array is there afterwards.
fn an_array_in_a_container_open_for_reading(c: &Container) {
    let options = ContainerOptions::new("pool", "t").access(Access::ReadOnly);
    let reader = Container::open_with(&options).unwrap();
    let id = new_oid(c, ObjectType::Array);
    let e = reader.array_create(id, 1, 64).unwrap_err();
    assert_eq!(e.der().unwrap().name(), "DER_NO_PERM");
    for c in [&reader, c] {
        let r = c.array_open(id, OpenMode::ReadOnly).map(drop);
        assert!(matches!(&r, Err(e) if e.is_not_found()), "{r:?}");
    }
    c.array_create(id, 1, 64).unwrap();
    let e = reader.array_create(id, 1, 64).unwrap_err();
    assert!(e.is_already_exists(), "{e}");
}

/// Two threads that both looked and found no array create it: the library refuses
/// the second one. No transaction is made, and no object stays open.
fn an_array_created_by_two_threads(c: &Container) {
    let ctl = MockCtl::open(MockVariant::Full);
    let id = new_oid(c, ObjectType::Array);
    let open = ctl.live_objs();
    let looks = ctl.calls("daos_obj_fetch");
    let creates = ctl.calls("daos_array_create");
    let transactions = ctl.calls("daos_tx_open");
    ctl.set_hold("daos_array_create", true);
    let made = thread::scope(|s| {
        let create = |cell| s.spawn(move || c.array_create(id, cell, 64).map(|a| a.cell_size()));
        let threads = [create(1), create(8)];
        let both = wait_for(|| ctl.calls("daos_array_create") == creates + 2);
        let looked = ctl.calls("daos_obj_fetch") - looks;
        ctl.set_hold("daos_array_create", false);
        let made = threads.map(|t| t.join().unwrap());
        assert!(both, "the two calls did not meet in the library");
        assert_eq!(looked, 2);
        made
    });
    let cell = match &made {
        [Ok(cell), Err(e)] | [Err(e), Ok(cell)] if e.is_already_exists() => *cell,
        r => panic!("{r:?}"),
    };
    assert_eq!(ctl.calls("daos_tx_open"), transactions);
    assert_eq!(ctl.live_objs(), open);
    let a = c.array_open(id, OpenMode::ReadOnly).unwrap();
    assert_eq!(a.cell_size(), cell);
}

/// What libdaos does to the size of a byte array of chunks of 64 cells
/// that holds `\0\0\0\0\0\0\0x`, also inside transactions: the size ends
/// with the last cell that is left, `set_size` shrinks only the chunks a
/// read lists, and nothing changes before the commit or after an abort.
fn array_sizes_in_transactions(c: &Container, a: &daos::Array) {
    use daos::array::ArrayRange;
    a.write_at(None, 0, b"abcdefg").unwrap();
    // A smaller size and a punch of the last cell: nothing after an abort.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    a.set_size(Some(&tx), 3).unwrap();
    a.punch(Some(&tx), &[ArrayRange::new(7, 1)]).unwrap();
    assert_eq!(a.size(Some(&tx)).unwrap(), 8);
    tx.abort().unwrap();
    tx.close().unwrap();
    let mut buf = [0xEEu8; 8];
    assert_eq!(a.read_at_to_end(None, 0, &mut buf).unwrap(), 8);
    assert_eq!(&buf, b"abcdefgx");
    // The punch of the last cell, committed: the size ends before it.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    a.punch(Some(&tx), &[ArrayRange::new(7, 1)]).unwrap();
    assert_eq!(a.size(Some(&tx)).unwrap(), 8);
    tx.commit().unwrap();
    tx.close().unwrap();
    assert_eq!(a.size(None).unwrap(), 7);
    let mut buf = [0xEEu8; 8];
    assert_eq!(a.read_at_to_end(None, 0, &mut buf).unwrap(), 7);
    assert_eq!(&buf, b"abcdefg\xEE");
    // A punch inside the array keeps the size.
    a.punch(None, &[ArrayRange::new(2, 1)]).unwrap();
    assert_eq!(a.size(None).unwrap(), 7);
    // A smaller size and a write past it in the same transaction.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    a.set_size(Some(&tx), 3).unwrap();
    a.write_at(Some(&tx), 4, b"z").unwrap();
    tx.commit().unwrap();
    tx.close().unwrap();
    assert_eq!(a.size(None).unwrap(), 5);
    let mut buf = [0xEEu8; 8];
    assert_eq!(a.read_at_to_end(None, 0, &mut buf).unwrap(), 5);
    assert_eq!(&buf, b"ab\0\0z\xEE\xEE\xEE");
    // A larger size reads as zeros up to its end.
    a.set_size(None, 10).unwrap();
    assert_eq!(a.size(None).unwrap(), 10);
    // Chunks of 4 cells: size 0 in a transaction leaves a chunk that only
    // the transaction wrote, as libdaos lists the chunks a read sees.
    let b = c
        .array_open_with_attr(new_oid(c, ObjectType::ArrayByte), OpenMode::ReadWrite, 1, 4)
        .unwrap();
    b.write_at(None, 0, b"a").unwrap();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    b.write_at(Some(&tx), 7, b"x").unwrap();
    b.set_size(Some(&tx), 0).unwrap();
    tx.commit().unwrap();
    tx.close().unwrap();
    assert_eq!(b.size(None).unwrap(), 8);
    let mut buf = [0xEEu8; 8];
    assert_eq!(b.read_at_to_end(None, 0, &mut buf).unwrap(), 8);
    assert_eq!(&buf, b"\0\0\0\0\0\0\0x");
    chunks_listed_by_set_size(c);
}

/// `set_size` works on the chunks a listing shows, also a chunk whose
/// cells were all punched; the epoch follows every change.
fn chunks_listed_by_set_size(c: &Container) {
    use daos::array::ArrayRange;
    let byte_array = |chunk| {
        c.array_open_with_attr(
            new_oid(c, ObjectType::ArrayByte),
            OpenMode::ReadWrite,
            1,
            chunk,
        )
        .unwrap()
    };
    let in_tx = |f: &dyn Fn(&daos::tx::Tx<'_>)| {
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        f(&tx);
        tx.commit().unwrap();
        tx.close().unwrap();
    };
    // The end falls inside a listed chunk: the cells after it go, also
    // those the transaction wrote there.
    let a = byte_array(4);
    a.write_at(None, 0, b"ab").unwrap();
    in_tx(&|tx| {
        a.write_at(Some(tx), 3, b"x").unwrap();
        a.set_size(Some(tx), 2).unwrap();
    });
    assert_eq!(a.size(None).unwrap(), 2);
    // A first chunk emptied by size 0 stays listed and is emptied again.
    let b = byte_array(4);
    b.write_at(None, 0, b"ab").unwrap();
    b.set_size(None, 0).unwrap();
    in_tx(&|tx| {
        b.write_at(Some(tx), 3, b"x").unwrap();
        b.set_size(Some(tx), 0).unwrap();
    });
    assert_eq!(b.size(None).unwrap(), 0);
    // A chunk punched as a whole at a commit is no longer listed: a later
    // write there in a transaction stays.
    let p = byte_array(4);
    p.write_at(None, 0, b"abcdefgh").unwrap();
    in_tx(&|tx| p.set_size(Some(tx), 2).unwrap());
    in_tx(&|tx| {
        p.write_at(Some(tx), 5, b"y").unwrap();
        p.set_size(Some(tx), 2).unwrap();
    });
    assert_eq!(p.size(None).unwrap(), 6);
    // Many chunks.
    let many = byte_array(4);
    many.write_at(None, 0, &[7u8; 1028]).unwrap();
    many.set_size(None, 0).unwrap();
    assert_eq!(many.size(None).unwrap(), 0);
    // The epoch: a punch without a transaction, and a size that changes
    // no cell in a transaction.
    let e = byte_array(64);
    e.write_at(None, 0, b"abc").unwrap();
    let before = e.stat(None).unwrap();
    e.punch(None, &[ArrayRange::new(2, 1)]).unwrap();
    let after = e.stat(None).unwrap();
    assert_eq!(after.size, 2);
    assert!(after.max_epoch > before.max_epoch);
    in_tx(&|tx| e.set_size(Some(tx), 2).unwrap());
    assert!(e.stat(None).unwrap().max_epoch > after.max_epoch);
    // A zero cell that cannot be made: nothing changes.
    let huge = c
        .array_open_with_attr(
            new_oid(c, ObjectType::ArrayAttr),
            OpenMode::ReadWrite,
            1 << 60,
            64,
        )
        .unwrap();
    let epoch = huge.stat(None).unwrap().max_epoch;
    let r = huge.set_size(None, 5);
    assert!(
        matches!(&r, Err(Error::Daos { code, .. }) if code.value() == 1009),
        "{r:?}"
    );
    // For a transaction the cell is too large, which has no effect on it.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    let r = huge.set_size(Some(&tx), 5);
    assert!(matches!(&r, Err(Error::InvalidArgument(_))), "{r:?}");
    tx.commit().unwrap();
    tx.close().unwrap();
    let st = huge.stat(None).unwrap();
    assert_eq!((st.size, st.max_epoch), (0, epoch));
}

/// A byte array of cells of one byte and chunks of 64 takes 16 KiB in one
/// write through the library.
fn array_of_16_kib_through_the_library() {
    init_mock(MockVariant::Full);
    let pool = Pool::connect("pool").unwrap();
    pool.create_container(&ContainerCreate::new().label("big"))
        .unwrap();
    let c = pool.open_container("big").unwrap();
    let a = c
        .array_open_with_attr(
            new_oid(&c, ObjectType::ArrayByte),
            OpenMode::ReadWrite,
            1,
            64,
        )
        .unwrap();
    let data: Vec<u8> = (0..16384u32).map(|i| (i % 251) as u8).collect();
    a.write_at(None, 0, &data).unwrap();
    assert_eq!(a.size(None).unwrap(), 16384);
    let mut back = vec![0u8; data.len()];
    a.read_at(None, 0, &mut back).unwrap();
    assert!(back == data);
    a.set_size(None, 100).unwrap();
    assert_eq!(a.size(None).unwrap(), 100);
    a.set_size(None, 0).unwrap();
    // Chunks of one cell: the first chunk stays listed after size 0, and
    // 16 KiB more fit all the same.
    let b = c
        .array_open_with_attr(
            new_oid(&c, ObjectType::ArrayByte),
            OpenMode::ReadWrite,
            1,
            1,
        )
        .unwrap();
    b.write_at(None, 0, b"a").unwrap();
    b.set_size(None, 0).unwrap();
    b.write_at(None, 1, &data).unwrap();
    assert_eq!(b.size(None).unwrap(), 16385);
    let mut back = vec![0u8; data.len()];
    b.read_at(None, 1, &mut back).unwrap();
    assert!(back == data);
}

/// An array destroyed in a transaction is there until the commit; a
/// conditional fetch or update of an akey that holds records reads
/// committed data.
fn transactions_of_destroy_and_record_akeys(c: &Container) {
    use daos::obj::{Cond, Recx};
    let id = new_oid(c, ObjectType::Array);
    let a = c.array_create(id, 1, 64).unwrap();
    a.write_at(None, 0, b"kept").unwrap();
    for commit in [false, true] {
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        c.array_open(id, OpenMode::ReadWrite)
            .unwrap()
            .destroy(Some(&tx))
            .unwrap();
        // Not gone before the commit.
        let again = c.array_open(id, OpenMode::ReadWrite).unwrap();
        assert_eq!(again.size(None).unwrap(), 4);
        if commit {
            tx.commit().unwrap();
        } else {
            tx.abort().unwrap();
        }
        tx.close().unwrap();
        let r = c.array_open(id, OpenMode::ReadWrite);
        if commit {
            assert!(matches!(&r, Err(e) if e.is_not_found()), "{r:?}");
            // The data went too: an array made again under the id is empty.
            let again = c.array_create(id, 1, 64).unwrap();
            assert_eq!(again.size(None).unwrap(), 0);
            again.destroy(None).unwrap();
        } else {
            let mut buf = [0u8; 4];
            r.unwrap().read_at(None, 0, &mut buf).unwrap();
            assert_eq!(&buf, b"kept");
        }
    }
    // The destroy is kept for the object it names: an array made in the
    // place of another one destroyed meanwhile stays.
    let first = new_oid(c, ObjectType::Array);
    c.array_create(first, 1, 64).unwrap();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    c.array_open(first, OpenMode::ReadWrite)
        .unwrap()
        .destroy(Some(&tx))
        .unwrap();
    c.array_open(first, OpenMode::ReadWrite)
        .unwrap()
        .destroy(None)
        .unwrap();
    let second = new_oid(c, ObjectType::Array);
    c.array_create(second, 1, 64).unwrap();
    tx.commit().unwrap();
    tx.close().unwrap();
    assert!(c.array_open(second, OpenMode::ReadWrite).is_ok());
    // Many destroys in one transaction.
    let ids: Vec<_> = (0..300)
        .map(|_| {
            let id = new_oid(c, ObjectType::Array);
            c.array_create(id, 1, 64).unwrap();
            id
        })
        .collect();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    for id in &ids {
        c.array_open(*id, OpenMode::ReadWrite)
            .unwrap()
            .destroy(Some(&tx))
            .unwrap();
    }
    tx.commit().unwrap();
    tx.close().unwrap();
    assert!(ids
        .iter()
        .all(|id| c.array_open(*id, OpenMode::ReadWrite).is_err()));

    // Records under a new akey of a dkey that exists, written in the
    // transaction: a conditional fetch or update of that akey there does
    // not find it.
    let o = c
        .object(new_oid(c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    o.put_single(None, b"d", b"a", b"v").unwrap();
    let tx = c.tx(TxMode::ReadWrite).unwrap();
    let one = [Recx::new(0, 1)];
    o.update(b"d")
        .records(b"r", 1, &one, b"x")
        .tx(&tx)
        .execute()
        .unwrap();
    let mut buf = [0u8; 1];
    let r = o
        .fetch(b"d")
        .records(b"r", 1, &one, &mut buf)
        .cond(Cond::AKEY_FETCH)
        .tx(&tx)
        .execute();
    assert!(matches!(&r, Err(e) if e.is_not_found()), "{r:?}");
    let r = o
        .update(b"d")
        .records(b"r", 1, &one, b"y")
        .cond(Cond::AKEY_UPDATE)
        .tx(&tx)
        .execute();
    assert!(matches!(&r, Err(e) if e.is_not_found()), "{r:?}");
    drop(tx);
    // Committed records: found.
    o.write_records(None, b"d", b"r", 1, 0, b"x").unwrap();
    let r = o
        .fetch(b"d")
        .records(b"r", 1, &one, &mut buf)
        .cond(Cond::AKEY_FETCH)
        .execute();
    assert!(r.is_ok(), "{r:?}");
    o.update(b"d")
        .records(b"r", 1, &one, b"y")
        .cond(Cond::AKEY_UPDATE)
        .execute()
        .unwrap();
    // A conditional update of an akey that is there and one that is not
    // stores neither.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    let r = o
        .update(b"d")
        .records(b"r", 1, &one, b"z")
        .records(b"none", 1, &one, b"z")
        .cond(Cond::AKEY_UPDATE)
        .tx(&tx)
        .execute();
    assert!(matches!(&r, Err(e) if e.is_not_found()), "{r:?}");
    tx.commit().unwrap();
    tx.close().unwrap();
    o.read_records(None, b"d", b"r", 1, 0, &mut buf).unwrap();
    assert_eq!(&buf, b"y");
}

/// A read or a write that fails after part of the data, through the
/// library.
fn partial_transfer_through_the_library() {
    const DER_IO: i32 = -2001;
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    // File write: the leading bytes are stored.
    let f = dfs.create("/f").unwrap();
    f.write_all_at(b"AAAAAAAA", 0).unwrap();
    ctl.partial_next("dfs_write", 3, libc::EIO);
    let e = f.write_all_at(b"BBBBBB", 0).unwrap_err();
    assert_eq!(e.raw_os_error(), Some(libc::EIO), "{e}");
    assert_eq!(dfs.read("/f").unwrap(), b"BBBAAAAA");
    // File read: only what a read would have put into the leading part.
    let mut dst = [0xEEu8; 8];
    ctl.partial_next("dfs_read", 3, libc::EIO);
    let e = f.read_at(&mut dst, 0).unwrap_err();
    assert_eq!(e.raw_os_error(), Some(libc::EIO), "{e}");
    assert_eq!(&dst, b"BBB\xEE\xEE\xEE\xEE\xEE");
    // One byte is left behind the offset.
    let mut dst = [0xEEu8; 8];
    ctl.partial_next("dfs_read", 3, libc::EIO);
    assert!(f.read_at(&mut dst, 7).is_err());
    assert_eq!(&dst, b"A\xEE\xEE\xEE\xEE\xEE\xEE\xEE");
    // One shot.
    assert_eq!(f.read_at(&mut dst, 0).unwrap(), 8);
    assert_eq!(&dst, b"BBBAAAAA");

    let pool = Pool::connect("pool").unwrap();
    pool.create_container(&ContainerCreate::new().label("arr"))
        .unwrap();
    let c = pool.open_container("arr").unwrap();
    // Cells of four bytes: two cells asked for, three bytes arrive.
    let a = c
        .array_create(new_oid(&c, ObjectType::Array), 4, 64)
        .unwrap();
    ctl.partial_next("daos_array_write", 3, DER_IO);
    let e = a.write_at(None, 0, b"abcdefgh").unwrap_err();
    assert!(
        matches!(&e, Error::Daos { op: "daos_array_write", code, .. } if code.value() == -DER_IO),
        "{e}"
    );
    assert_eq!(a.size(None).unwrap(), 1);
    let mut cell = [0xEEu8; 4];
    a.read_at(None, 0, &mut cell).unwrap();
    assert_eq!(&cell, b"abc\0");
    // On a cell that exists the other bytes stay.
    a.write_at(None, 0, b"wxyz").unwrap();
    ctl.partial_next("daos_array_write", 3, DER_IO);
    assert!(a.write_at(None, 0, b"abcdefgh").is_err());
    assert_eq!(a.size(None).unwrap(), 1);
    a.read_at(None, 0, &mut cell).unwrap();
    assert_eq!(&cell, b"abcz");
    // Array read through the public call.
    let b = c
        .array_create(new_oid(&c, ObjectType::Array), 1, 64)
        .unwrap();
    b.write_at(None, 0, b"abcdefgh").unwrap();
    let mut dst = [0xEEu8; 8];
    ctl.partial_next("daos_array_read", 3, DER_IO);
    assert!(b.read_at(None, 0, &mut dst).is_err());
    assert_eq!(&dst, b"abc\xEE\xEE\xEE\xEE\xEE");
    // And directly: the counters of the request are not written.
    let mut dst = [0xEEu8; 8];
    ctl.partial_next("daos_array_read", 3, DER_IO);
    let (rc, read, short) = ctl.raw_array_read(b.as_raw(), 0, 8, &mut dst);
    assert_eq!((rc, read, short), (DER_IO, RAW_MARK, RAW_MARK));
    assert_eq!(&dst, b"abc\xEE\xEE\xEE\xEE\xEE");
    let (rc, read, short) = ctl.raw_array_read(b.as_raw(), 0, 8, &mut dst);
    assert_eq!(rc, 0);
    assert!(read != RAW_MARK && short != RAW_MARK);
    assert_eq!(&dst, b"abcdefgh");
    // One pending failure per function: a second one replaces the first,
    // also after another function's failure was taken.
    ctl.partial_next("daos_array_read", 1, DER_IO);
    ctl.partial_next("daos_array_write", 1, DER_IO);
    assert!(b.read_at(None, 0, &mut dst).is_err());
    ctl.partial_next("daos_array_write", 2, DER_IO);
    assert!(b.write_at(None, 0, b"ABCDEFGH").is_err());
    b.write_at(None, 0, b"ABCDEFGH").unwrap();
    b.read_at(None, 0, &mut dst).unwrap();
    assert_eq!(&dst, b"ABCDEFGH");
    // Nothing arrives: the file stays as it was.
    let g = dfs.create("/g").unwrap();
    ctl.partial_next("dfs_write", 0, libc::EIO);
    let e = g.write_all_at(b"BB", 8).unwrap_err();
    assert_eq!(e.raw_os_error(), Some(libc::EIO), "{e}");
    assert_eq!(g.size().unwrap(), 0);
    // An array opened again with another cell size: refused before a byte
    // is moved.
    let id = new_oid(&c, ObjectType::ArrayAttr);
    let n = c
        .array_open_with_attr(id, OpenMode::ReadWrite, 1, 64)
        .unwrap();
    n.write_at(None, 0, b"abcd").unwrap();
    let wide = c
        .array_open_with_attr(id, OpenMode::ReadWrite, 4, 64)
        .unwrap();
    let r = wide.write_at(None, 0, b"wxyz");
    assert!(
        matches!(
            &r,
            Err(Error::Daos {
                op: "daos_array_write",
                ..
            })
        ),
        "{r:?}"
    );
    let mut four = [0xEEu8; 4];
    let r = wide.read_at(None, 0, &mut four);
    assert!(
        matches!(
            &r,
            Err(Error::Daos {
                op: "daos_array_read",
                ..
            })
        ),
        "{r:?}"
    );
    assert_eq!(four, [0xEE; 4]);
    n.read_at(None, 0, &mut four).unwrap();
    assert_eq!(&four, b"abcd");
    // DER_TX_RESTART after part of the data: the transaction can be
    // restarted, and the restart drops what it wrote before.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    n.write_at(Some(&tx), 8, b"wxyz").unwrap();
    ctl.partial_next("daos_array_read", 0, -2025);
    let e = n.read_at(Some(&tx), 0, &mut four).unwrap_err();
    assert!(e.is_tx_restart(), "{e}");
    tx.restart().unwrap();
    ctl.partial_next("daos_array_write", 1, -2025);
    let e = n.write_at(Some(&tx), 4, b"efgh").unwrap_err();
    assert!(e.is_tx_restart(), "{e}");
    tx.restart().unwrap();
    tx.commit().unwrap();
    tx.close().unwrap();
    assert_eq!(n.size(None).unwrap(), 4);
}

fn libdaos_lazy_missing_group() {
    init_mock(MockVariant::NoKv);
    let c = Container::open("pool", "c").unwrap();
    let o = c
        .object(new_oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    o.put_single(None, b"d", b"a", b"v").unwrap();
    match c.kv(new_oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite) {
        Err(Error::MissingSymbol { name, .. }) => assert_eq!(name, "daos_kv_open"),
        other => panic!("{other:?}"),
    }
    let dfs = Dfs::connect("pool", "c").unwrap();
    dfs.write("/x", b"1").unwrap();
}

/// The KEY2BIG rules against the C mock: an exact fit grows the buffer and
/// finishes; a library that never makes progress stops after 9 calls.
fn libdaos_key2big_rules() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let c = Container::open("pool", "c").unwrap();
    let o = c
        .object(new_oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    o.put_single(None, b"one", b"a", b"v").unwrap();
    ctl.set_key2big(1, -1);
    assert_eq!(o.dkeys().unwrap().map(Result::unwrap).count(), 1);
    ctl.set_key2big(100, 1);
    let before = ctl.calls("daos_obj_list_dkey");
    let r: Vec<_> = o.dkeys().unwrap().collect();
    assert!(r.len() == 1 && r[0].is_err());
    assert_eq!(ctl.calls("daos_obj_list_dkey") - before, 9);
    ctl.set_key2big(0, 0);
}

/// What the C mock keeps for a listing, asked below the public API: the
/// position apart from the memory, memory for a dkey listing of an
/// erasure-code object only, freed at the end of the listing or of a group.
fn listing_memory_of_the_c_mock() {
    const KEY2BIG: i32 = -2012;
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let c = Container::open("pool", "c").unwrap();
    let object = |class: ObjectClass| {
        let oid = c
            .oid_allocator()
            .next(ObjectType::MultiHashed, class, ClassHints::default())
            .unwrap();
        let o = c.object(oid, OpenMode::ReadWrite).unwrap();
        for i in 0..10 {
            o.put_single(None, format!("key-{i}").as_bytes(), b"a", b"v")
                .unwrap();
            o.put_single(None, b"key-0", format!("a{i}").as_bytes(), b"v")
                .unwrap();
        }
        o
    };
    let (plain, ec) = (object(ObjectClass::S1), object(ObjectClass::EC_2P1G1));
    let (p, e) = (plain.as_raw(), ec.as_raw());

    // Pages of four keys: attached until the end on the erasure-code object.
    let mut a = RawAnchor::new();
    let mut b = RawAnchor::new();
    for (keys, attached) in [(4, 1), (4, 1), (2, 0)] {
        assert_eq!(ctl.raw_list(p, 0, None, &mut a, 4, 64), (0, keys));
        assert_eq!(a.sub_anchors, 0);
        assert_eq!(ctl.raw_list(e, 0, None, &mut b, 4, 64), (0, keys));
        assert_eq!(b.sub_anchors != 0, attached == 1);
        assert_eq!(ctl.attached_listings(), attached);
    }
    assert!(a.at_end() && b.at_end());

    // The five bytes of a key fill the buffer exactly: too small with
    // memory attached, and the memory stays.
    let mut a = RawAnchor::new();
    let mut b = RawAnchor::new();
    assert_eq!(ctl.raw_list(p, 0, None, &mut a, 4, 5), (0, 1));
    assert_eq!(ctl.raw_list(e, 0, None, &mut b, 4, 5), (KEY2BIG, 5));
    assert_eq!(ctl.attached_listings(), 1);
    assert_eq!(ctl.raw_list(e, 0, None, &mut b, 4, 10), (0, 1));
    ctl.set_fail("daos_obj_list_dkey", -1011, 0, 1);
    assert_eq!(ctl.raw_list(e, 0, None, &mut b, 4, 64).0, -1011);
    assert_eq!(ctl.attached_listings(), 1);
    // Groups of five keys: a page ends with its group, which frees the
    // memory, and the next page attaches again.
    ctl.set_ec_group_keys(5);
    assert_eq!(ctl.raw_list(e, 0, None, &mut b, 100, 640), (0, 4));
    assert_eq!((ctl.attached_listings(), b.at_end()), (0, false));
    assert_eq!(ctl.raw_list(e, 0, None, &mut b, 4, 64), (0, 4));
    assert_eq!(ctl.attached_listings(), 1);
    assert_eq!(ctl.raw_list(e, 0, None, &mut b, 4, 64), (0, 1));
    assert_eq!((ctl.attached_listings(), b.at_end()), (0, true));
    ctl.set_ec_group_keys(0);

    // The first call attaches and fails; the listing can go on.
    ctl.fail_first_list_attached(-1011);
    let mut b = RawAnchor::new();
    assert_eq!(ctl.raw_list(e, 0, None, &mut b, 100, 640).0, -1011);
    assert_eq!(ctl.attached_listings(), 1);
    assert_eq!(ctl.raw_list(e, 0, None, &mut b, 100, 640), (0, 10));
    assert_eq!(ctl.attached_listings(), 0);

    // Akeys attach only when asked to.
    let mut dkey = *b"key-0";
    for on in [false, true] {
        ctl.set_ec_akeys(on);
        let mut b = RawAnchor::new();
        assert_eq!(ctl.raw_list(e, 0, Some(&mut dkey), &mut b, 4, 64), (0, 4));
        assert_eq!(ctl.attached_listings(), i64::from(on));
        assert_eq!(
            ctl.raw_list(e, 0, Some(&mut dkey), &mut b, 100, 640),
            (0, 7)
        );
        assert_eq!(ctl.attached_listings(), 0);
    }
    // Calls with a transaction handle are counted.
    assert_eq!(ctl.list_calls_in_tx(), 0);
    let th = ctl.raw_tx_open(c.as_raw());
    let mut b = RawAnchor::new();
    assert_eq!(ctl.raw_list(e, th, None, &mut b, 100, 640), (0, 10));
    assert_eq!(ctl.list_calls_in_tx(), 1);
    assert_eq!(ctl.raw_tx("daos_tx_close", th), 0);

    // A directory of an erasure-code class, over two batches of a listing.
    let dfs = Dfs::connect("pool", "cont").unwrap();
    dfs.create_dir("/ec").unwrap();
    for i in 0..1030 {
        dfs.write(&format!("/ec/f{i:04}"), b"").unwrap();
    }
    for class in [ObjectClass::S1, ObjectClass::EC_2P1G1] {
        ctl.set_dir_class("/ec", class.id());
        let attached = i64::from(class == ObjectClass::EC_2P1G1);
        let mut names = dfs.read_dir("/ec").unwrap();
        assert!(names.next().unwrap().is_ok());
        assert_eq!(ctl.attached_dir_listings(), attached);
        assert_eq!(names.map(Result::unwrap).count(), 1029);
        assert_eq!(ctl.attached_dir_listings(), 0);
    }
    assert_eq!(ctl.attached_listings(), 0);
}

/// An erasure-code object with `n` dkeys, on the library of `init_mock`.
fn ec_object(c: &Container, n: usize) -> daos::Object {
    let oid = c
        .oid_allocator()
        .next(
            ObjectType::MultiHashed,
            ObjectClass::EC_2P1G1,
            ClassHints::default(),
        )
        .unwrap();
    let o = c.object(oid, OpenMode::ReadWrite).unwrap();
    for i in 0..n {
        o.put_single(None, format!("key-{i:05}").as_bytes(), b"a", b"v")
            .unwrap();
    }
    o
}

/// Keys that share more bytes than the anchor holds: when the last one that
/// the listing returned is removed and the one before it stays, neither comes
/// again and none is left out.
fn a_listing_goes_on_when_its_last_key_is_removed() {
    init_mock(MockVariant::Full);
    let c = Container::open("pool", "c").unwrap();
    for shared in [1, 100] {
        let o = c
            .object(new_oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
            .unwrap();
        let keys: Vec<Vec<u8>> = (0..7)
            .map(|i| [vec![b'k'; shared], vec![i]].concat())
            .collect();
        for k in &keys {
            o.put_single(None, k, b"a", b"v").unwrap();
        }
        let mut seen = Vec::new();
        let mut it = o.dkeys().unwrap().batch_size(2, 4096);
        while let Some(batch) = it.next_batch().unwrap() {
            seen.extend(batch.map(<[u8]>::to_vec));
            let last: &[u8] = seen.last().unwrap();
            o.punch_dkeys(None, &[last]).unwrap();
        }
        seen.sort();
        assert_eq!(seen, keys, "{shared} bytes shared");
        assert_eq!(o.dkeys().unwrap().count(), 3);
    }
}

/// A drop runs an unfinished listing out through the loaded library; what 64
/// calls do not reach the end of is counted, and `finish` has no limit.
fn ec_listing_drains_through_the_loaded_library() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let c = Container::open("pool", "c").unwrap();
    let o = ec_object(&c, 1000);
    let calls = || ctl.calls("daos_obj_list_dkey");
    let left = || (ctl.attached_listings(), daos::stats().enumerations_leaked);
    assert_eq!(o.dkeys().unwrap().map(Result::unwrap).count(), 1000);
    assert_eq!((calls(), left()), (8, (0, 0)));
    let started = |batch: u32| {
        let mut it = o.dkeys().unwrap().batch_size(batch, 64 << 10);
        let n = it.next_batch().unwrap().unwrap().count();
        assert_eq!(n, batch as usize);
        it
    };
    let it = started(128);
    assert_eq!((calls(), left()), (9, (1, 0)));
    drop(it);
    assert_eq!((calls(), left()), (16, (0, 0)));
    // Batches of ten: 100 calls in all.
    started(10).finish().unwrap();
    assert_eq!((calls(), left()), (116, (0, 0)));
    // The memory that the drop leaves is lost, so this is the last one.
    drop(started(10));
    assert_eq!((calls(), left()), (116 + 65, (1, 1)));
}

/// Both listings of an erasure-code directory, dropped after one batch and
/// run out by `finish`, through the loaded library.
fn ec_directory_listing_drains_through_the_loaded_library() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    dfs.create_dir("/ec").unwrap();
    for i in 0..1100 {
        dfs.write(&format!("/ec/f{i:04}"), b"").unwrap();
    }
    ctl.set_dir_class("/ec", ObjectClass::EC_2P1G1.id());
    let calls = || (ctl.calls("dfs_iterate"), ctl.calls("dfs_readdirplus"));
    let left = || {
        (
            ctl.attached_dir_listings(),
            daos::stats().enumerations_leaked,
        )
    };
    assert_eq!(
        dfs.read_dir("/ec").unwrap().map(Result::unwrap).count(),
        1100
    );
    let plus = dfs.read_dir_plus("/ec").unwrap();
    assert_eq!(plus.map(Result::unwrap).count(), 1100);
    assert_eq!((calls(), left()), ((2, 9), (0, 0)));
    for (n, finish) in [(0, false), (1, true)] {
        let mut names = dfs.read_dir("/ec").unwrap();
        names.next().unwrap().unwrap();
        let mut entries = dfs.read_dir_plus("/ec").unwrap();
        entries.next().unwrap().unwrap();
        assert_eq!((calls(), left()), ((3 + 10 * n, 10 + n), (2, 0)));
        if finish {
            names.finish().unwrap();
            entries.finish().unwrap();
        } else {
            drop(names);
            drop(entries);
        }
        // One call for the names, eight for the entries, without metadata.
        assert_eq!((calls(), left()), ((12 + 10 * n, 10 + n), (0, 0)));
    }
    dfs.close(T).unwrap();
}

/// Which library lines list the keys of erasure-code objects: each line is
/// one library, so one process each.
fn ec_listing_offered_by_line() {
    // Skips the case when there is no C mock.
    let _ = mock_lib(MockVariant::Full);
    for (variant, offered) in [("full", "1"), ("snap", "1"), ("noreinit", "0")] {
        assert!(
            run_helper(
                "ec_listing_line",
                &[
                    ("RUST_DAOS_HELPER_VARIANT", variant),
                    ("RUST_DAOS_HELPER_OFFERED", offered),
                ],
            ),
            "{variant}"
        );
    }
}

fn helper_ec_listing_line() {
    let variant = match std::env::var("RUST_DAOS_HELPER_VARIANT").unwrap().as_str() {
        "full" => MockVariant::Full,
        "snap" => MockVariant::ConnectSnap,
        "noreinit" => MockVariant::NoReinit,
        other => panic!("{other}"),
    };
    let offered = std::env::var("RUST_DAOS_HELPER_OFFERED").unwrap() == "1";
    init_mock(variant);
    let ctl = MockCtl::open(variant);
    let c = Container::open("pool", "c").unwrap();
    let o = ec_object(&c, 3);
    let oid = c
        .oid_allocator()
        .next(
            ObjectType::KvHashed,
            ObjectClass::EC_2P1G1,
            ClassHints::default(),
        )
        .unwrap();
    let kv = c.kv(oid, OpenMode::ReadWrite).unwrap();
    kv.put(None, "k", b"v").unwrap();
    let dfs = Dfs::connect("pool", "cont").unwrap();
    dfs.write("/ec/f", b"").unwrap();
    ctl.set_dir_class("/ec", ObjectClass::EC_2P1G1.id());
    /// The number of entries, or `None` for a refusal.
    fn count<T, I: Iterator<Item = Result<T, Error>>>(r: Result<I, Error>) -> Option<usize> {
        match r {
            Ok(it) => Some(it.map(|k| assert!(k.is_ok())).count()),
            Err(Error::Unsupported { .. }) => None,
            Err(e) => panic!("{e:?}"),
        }
    }
    let when = |n: usize| offered.then_some(n);
    assert_eq!(count(o.dkeys()), when(3));
    assert_eq!(count(o.akeys(b"key-00000")), when(1));
    assert_eq!(count(kv.keys()), when(1));
    assert_eq!(count(dfs.read_dir_plus("/ec")), when(1));
    // Names alone are listed on every line.
    assert_eq!(count(dfs.read_dir("/ec")), Some(1));
    dfs.close(T).unwrap();
}

/// Restart loop driven by DER_TX_RESTART from the mock's commit.
fn libdaos_tx_restart_loop() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let c = Container::open("pool", "c").unwrap();
    let kv = c
        .kv(new_oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    ctl.set_fail("daos_tx_commit", -2025, 0, 2);
    let mut runs = 0;
    c.transaction(TxMode::ReadWrite, |tx| {
        runs += 1;
        kv.put(Some(tx), "k", b"v")
    })
    .unwrap();
    assert_eq!(runs, 3);
    let count = || ["daos_tx_open", "daos_tx_restart", "daos_tx_close"].map(|op| ctl.calls(op));
    assert_eq!(count(), [1, 2, 1]);
    // Before a commit the next run has a transaction of its own.
    ctl.set_fail("daos_kv_put", -2025, 0, 2);
    c.transaction(TxMode::ReadWrite, |tx| kv.put(Some(tx), "k", b"w"))
        .unwrap();
    assert_eq!(count(), [4, 2, 4]);
    assert_eq!(kv.get(None, "k").unwrap().as_deref(), Some(&b"w"[..]));
    assert_eq!(ctl.live_txs(), 0);

    // After one it is the same transaction, whichever call asks for the restart.
    let mut runs = 0;
    c.transaction(TxMode::ReadWrite, |tx| {
        runs += 1;
        match runs {
            1 => ctl.set_fail("daos_tx_commit", -2025, 0, 1),
            2 => ctl.set_fail("daos_kv_put", -2025, 0, 1),
            3 => ctl.set_fail("daos_kv_get", -2025, 0, 1),
            _ => {}
        }
        kv.get(Some(tx), "k")?;
        kv.put(Some(tx), "k", b"x")
    })
    .unwrap();
    assert_eq!(runs, 4);
    assert_eq!(count(), [5, 5, 5]);
    assert_eq!(kv.get(None, "k").unwrap().as_deref(), Some(&b"x"[..]));

    // A large value again in each run: the transaction goes on as long as the pool map
    // stays the same. Otherwise it is not closed.
    let large = [7; 8192];
    for changes in [false, true] {
        let restarts = ctl.calls("daos_tx_restart");
        ctl.set_fail("daos_tx_commit", -2025, 0, 3);
        let mut runs = 0;
        let r = c.transaction(TxMode::ReadWrite, |tx| {
            runs += 1;
            if changes && runs == 3 {
                ctl.change_pool_map();
            }
            kv.put(Some(tx), "large", &large)
        });
        assert_eq!(r.is_ok(), !changes, "{r:?}");
        assert_eq!(runs, if changes { 3 } else { 4 });
        let restarts = ctl.calls("daos_tx_restart") - restarts;
        assert_eq!(restarts, if changes { 2 } else { 3 });
        assert_eq!(r.is_err_and(|e| e.is_unconfirmed()), changes);
        assert_eq!(ctl.live_txs(), i64::from(changes));
    }
}

/// Handles from before a change of the pool map read before they write in a transaction.
fn libdaos_writes_after_a_pool_map_change() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let c = Container::open("pool", "c").unwrap();
    let id = |ty| new_oid(&c, ty);
    let first = c.object(id(ObjectType::MultiHashed), OpenMode::ReadWrite);
    let first = first.unwrap();
    let keyed = c.object(id(ObjectType::MultiUint64), OpenMode::ReadWrite);
    let keyed = keyed.unwrap();
    let kv = c.kv(id(ObjectType::KvHashed), OpenMode::ReadWrite).unwrap();
    let array = c.array_create(id(ObjectType::Array), 1, 64).unwrap();
    let key = u64_key(1);
    type Write<'a> = &'a dyn Fn(&daos::Tx<'_>) -> daos::Result<()>;
    let writes: [(&str, &str, Write<'_>); 3] = [
        ("daos_obj_fetch", "daos_obj_update", &|tx| {
            keyed.put_single(Some(tx), &key, &key, b"v")
        }),
        ("daos_kv_get", "daos_kv_put", &|tx| {
            kv.put(Some(tx), "k", b"v")
        }),
        ("daos_array_get_size", "daos_array_write", &|tx| {
            array.write_at(Some(tx), 0, b"v")
        }),
    ];
    for (op, write_op, write) in writes {
        for (changes, runs) in [(true, 2), (false, 1)] {
            if changes {
                ctl.change_pool_map();
            }
            let mut n = 0;
            let options = TxOptions::new().max_restarts(5);
            c.transaction_with(TxMode::ReadWrite, &options, |tx| {
                n += 1;
                first.put_single(Some(tx), b"d", b"a", b"v")?;
                write(tx)
            })
            .unwrap();
            assert_eq!(n, runs, "{op}");
            // The calls of the last run: each handle reads before it writes.
            let trace = ctl.trace();
            let (start, calls) = match changes {
                true => (
                    "daos_tx_restart",
                    vec!["daos_obj_fetch", "daos_obj_update", op],
                ),
                false => ("daos_tx_open", vec!["daos_obj_update"]),
            };
            let last = trace.rsplit(start).next().unwrap();
            let want = [&calls[..], &[write_op, "daos_tx_commit", "daos_tx_close"]].concat();
            assert_eq!(last.split_whitespace().collect::<Vec<_>>(), want);
        }
    }
    assert_eq!(ctl.live_txs(), 0);
}

/// libdaos asks for a restart when the pool map changes within a run, and for handles from
/// before a change, however many there are and also when they were closed.
fn libdaos_looks_at_the_pool_map_in_a_commit() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let c = Container::open("pool", "c").unwrap();
    let open = || c.kv(new_oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite);
    let again = |r: daos::Result<()>| assert!(r.unwrap_err().is_tx_restart());
    let put = |kv: &daos::Kv, tx: &daos::Tx<'_>| kv.put(Some(tx), "k", b"v");

    // Between two calls of the run.
    for reads in [true, false] {
        let (a, b) = (open().unwrap(), open().unwrap());
        let tx = c.tx(TxMode::ReadWrite).unwrap();
        match reads {
            true => assert_eq!(a.get(Some(&tx), "k").unwrap(), None),
            false => put(&a, &tx).unwrap(),
        }
        ctl.change_pool_map();
        again(put(&b, &tx));
        assert!(tx.needs_restart());
        tx.close().unwrap();
        assert_eq!(a.get(None, "k").unwrap(), None);
    }
    // Before the commit, also when the handle has the layout for the new map by then.
    for (reads, looks) in [(true, false), (false, false), (true, true), (false, true)] {
        let a = open().unwrap();
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        if reads {
            assert_eq!(a.get(Some(&tx), "k").unwrap(), None);
        }
        put(&a, &tx).unwrap();
        ctl.change_pool_map();
        if looks {
            assert_eq!(a.get(None, "k").unwrap(), None);
        }
        again(tx.commit());
        tx.close().unwrap();
        assert_eq!(a.get(None, "k").unwrap(), None);
    }
    // The last one of many handles is old, and closed before the commit.
    for (handles, closes) in [(1, true), (2, true), (17, false), (40, true)] {
        for old in [true, false] {
            let mut kvs: Vec<_> = (0..handles).map(|_| open().unwrap()).collect();
            ctl.change_pool_map();
            for kv in &kvs[usize::from(old)..] {
                assert_eq!(kv.get(None, "k").unwrap(), None);
            }
            let mut tx = c.tx(TxMode::ReadWrite).unwrap();
            for kv in kvs.iter().rev() {
                put(kv, &tx).unwrap();
            }
            let ids: Vec<_> = kvs.iter().map(|kv| kv.id()).collect();
            if closes {
                kvs.remove(0).close().unwrap();
            }
            // A new handle can take the place of the closed one. It is up to date.
            let _another = closes.then(|| open().unwrap());
            match old {
                true => again(tx.commit()),
                false => tx.commit().unwrap(),
            }
            tx.close().unwrap();
            for (i, id) in ids.into_iter().enumerate() {
                let kv = c.kv(id, OpenMode::ReadOnly).unwrap();
                let v = kv.get(None, "k").unwrap();
                assert_eq!(v.is_some(), !old, "{i} of {handles}");
            }
        }
    }
    // The reads of a snapshot go on with another pool map, and are not a part of the commit.
    let a = open().unwrap();
    let th = ctl.raw_tx_open_snap(c.as_raw(), c.create_snapshot().unwrap().epoch);
    for _ in 0..2 {
        assert_eq!(ctl.raw_kv_size(a.as_raw(), th, c"k"), 0);
        ctl.change_pool_map();
    }
    for op in ["daos_tx_commit", "daos_tx_close"] {
        assert_eq!(ctl.raw_tx(op, th), 0, "{op}");
    }
    assert_eq!(ctl.live_txs(), 0);
}

/// The C mock enforces the libdaos state rules (abort only while open,
/// restart only after a restart error): close and abort after a restart
/// error or a failed commit succeed without a daos_tx_abort call.
fn libdaos_tx_state_rules() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let c = Container::open("pool", "c").unwrap();
    let kv = c
        .kv(new_oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    ctl.set_fail("daos_tx_commit", -2025, 0, 1);
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    kv.put(Some(&tx), "a", b"1").unwrap();
    assert!(tx.commit().unwrap_err().is_tx_restart());
    tx.close().unwrap();
    ctl.set_fail("daos_tx_commit", -2025, 0, 1);
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    kv.put(Some(&tx), "a", b"1").unwrap();
    assert!(tx.commit().unwrap_err().is_tx_restart());
    tx.abort().unwrap();
    tx.close().unwrap();
    ctl.set_fail("daos_tx_commit", -2001, 0, 1);
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    kv.put(Some(&tx), "b", b"2").unwrap();
    assert!(tx.commit().is_err());
    tx.close().unwrap();
    assert_eq!(ctl.calls("daos_tx_abort"), 0);
    assert_eq!(kv.get(None, "b").unwrap(), None);
    // An open transaction: one abort, then close.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    tx.abort().unwrap();
    tx.close().unwrap();
    assert_eq!(ctl.calls("daos_tx_abort"), 1);
    // The mock itself refuses what libdaos refuses.
    let th = ctl.raw_tx_open(c.as_raw());
    assert_eq!(ctl.raw_tx("daos_tx_restart", th), -1001);
    assert_eq!(ctl.raw_tx("daos_tx_commit", th), 0);
    assert_eq!(ctl.raw_tx("daos_tx_commit", th), -1008);
    assert_eq!(ctl.raw_tx("daos_tx_abort", th), -1001);
    assert_eq!(ctl.raw_tx("daos_tx_close", th), 0);
    let th = ctl.raw_tx_open(c.as_raw());
    assert_eq!(ctl.raw_tx("daos_tx_abort", th), 0);
    assert_eq!(ctl.raw_tx("daos_tx_abort", th), -1008);
    assert_eq!(ctl.raw_tx("daos_tx_commit", th), -1001);
    assert_eq!(ctl.raw_tx("daos_tx_close", th), 0);
    assert_eq!(ctl.live_txs(), 0);
}

/// The same with object I/O: thread A reads an object and stays alive; B closes
/// the last connection and opens again; A reads through the new handle.
fn libdaos_last_close_no_reinit() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let c = Container::open("pool", "c2").unwrap();
    let id = new_oid(&c, ObjectType::MultiHashed);
    let o = c.object(id, OpenMode::ReadWrite).unwrap();
    o.put_single(None, b"d", b"a", b"first").unwrap();
    let (to_a, a_rx) = mpsc::channel::<daos::obj::Object>();
    let (to_b, b_rx) = mpsc::channel::<Result<Option<Vec<u8>>, String>>();
    let a_obj = o.clone();
    let a = thread::spawn(move || {
        to_b.send(
            a_obj
                .get_single_vec(None, b"d", b"a")
                .map_err(|e| e.to_string()),
        )
        .unwrap();
        drop(a_obj);
        let o2 = a_rx.recv().unwrap();
        to_b.send(
            o2.get_single_vec(None, b"d", b"a")
                .map_err(|e| e.to_string()),
        )
        .unwrap();
    });
    assert_eq!(
        b_rx.recv().unwrap().unwrap().as_deref(),
        Some(&b"first"[..])
    );
    drop(o);
    c.close(T).unwrap();
    drop(c);
    assert_eq!(ctl.live_pools(), 0);
    let c = Container::open("pool", "c2").unwrap();
    to_a.send(c.object(id, OpenMode::ReadOnly).unwrap())
        .unwrap();
    let r = b_rx.recv().unwrap();
    a.join().unwrap();
    assert_eq!(r.unwrap().as_deref(), Some(&b"first"[..]));
    assert!(!ctl.trace().contains("fini"));
}

/// The connect calls of the C mock so far.
fn connect_calls(ctl: &MockCtl) -> [u64; 3] {
    ["daos_pool_connect", "daos_cont_open", "dfs_mount"].map(|op| ctl.calls(op))
}

fn close_all_then_connect_again() {
    init_mock(MockVariant::Full);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    dfs.write("/close-all", b"data").unwrap();
    let r = daos::close_all(T).unwrap();
    assert_eq!(
        (r.mounts_closed, r.containers_closed, r.pools_closed),
        (1, 1, 1),
        "{r:?}"
    );
    assert!(dfs.is_closed());
    let again = Dfs::connect("pool", "cont").unwrap();
    assert!(again.generation() > dfs.generation());
    assert_eq!(again.read("/close-all").unwrap(), b"data");
}

fn connect_is_refused_while_close_all_runs() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    ctl.set_hold("dfs_umount", true);
    let closer = thread::spawn(|| daos::close_all(T));
    assert!(wait_for(|| ctl.held("dfs_umount")), "dfs_umount never held");
    let calls = connect_calls(&ctl);
    let r = thread::spawn(|| Dfs::connect("pool", "other").map(|_| ()))
        .join()
        .unwrap();
    assert!(matches!(r, Err(Error::ShuttingDown)), "{r:?}");
    assert_eq!(connect_calls(&ctl), calls);
    ctl.set_hold("dfs_umount", false);
    closer.join().unwrap().unwrap();
    drop(dfs);
    Dfs::connect("pool", "other").unwrap();
}

fn shutdown_refuses_new_connects() {
    init_mock(MockVariant::Full);
    let ctl = MockCtl::open(MockVariant::Full);
    drop(Dfs::connect("pool", "cont").unwrap());
    let r = daos::shutdown(T);
    assert!(r.first_error.is_none(), "{r:?}");
    let calls = connect_calls(&ctl);
    assert!(matches!(
        Dfs::connect("pool", "cont"),
        Err(Error::ShuttingDown)
    ));
    assert!(matches!(
        daos::Pool::connect("pool"),
        Err(Error::ShuttingDown)
    ));
    assert!(matches!(
        daos::Container::open("pool", "cont"),
        Err(Error::ShuttingDown)
    ));
    assert_eq!(connect_calls(&ctl), calls);
    assert!(matches!(daos::init_state(), daos::InitState::Ready(_)));
}

fn close_all_before_init_and_in_a_child() {
    let ctl = MockCtl::open(MockVariant::Full);
    let calls = connect_calls(&ctl);
    assert!(matches!(daos::close_all(T), Err(Error::NotInitialized)));
    assert!(matches!(
        daos::init_state(),
        daos::InitState::NotInitialized
    ));
    let r = daos::shutdown(T);
    assert_eq!(
        (r.containers_closed, r.pools_closed, r.remaining),
        (0, 0, daos::Remaining::default())
    );
    assert!(r.first_error.is_none());
    assert_eq!(connect_calls(&ctl), calls);
    init_mock(MockVariant::Full);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    let calls = connect_calls(&ctl);
    let code = fork_and_wait(move || {
        if !matches!(daos::close_all(T), Err(Error::Forked { .. })) {
            return 2;
        }
        let r = daos::shutdown(T);
        if r.containers_closed != 0 || r.first_error.is_some() {
            return 3;
        }
        let path = mock_lib(MockVariant::Full);
        // SAFETY: the child has one thread.
        if !matches!(
            unsafe { daos::init(&InitOptions::new().library_path(path)) },
            Err(Error::Forked { .. })
        ) {
            return 4;
        }
        if connect_calls(&ctl) != calls {
            return 5;
        }
        0
    });
    assert_eq!(code, 0);
    dfs.write("/parent", b"1").unwrap();
}

fn stats_before_init_are_zero() {
    let s = daos::stats();
    assert_eq!(s.open, daos::OpenCounts::default());
    assert_eq!(s.retired, daos::OpenCounts::default());
    assert_eq!((s.probes, s.probes_gone, s.helper_panics), (0, 0, 0));
    assert!(s.helper_busy.is_none());
    assert!(matches!(
        daos::init_state(),
        daos::InitState::NotInitialized
    ));
    init_mock(MockVariant::Full);
    let dfs = Dfs::connect("pool", "cont").unwrap();
    let s = daos::stats();
    assert_eq!((s.open.pools, s.open.containers, s.open.mounts), (1, 1, 1));
    drop(dfs);
    assert_eq!(daos::stats().open, daos::OpenCounts::default());
}

fn child_of_a_parent_that_only_loaded_the_library() {
    std::env::set_var(daos::LIBDFS_ENV, mock_lib(MockVariant::Full));
    daos::library_info().unwrap();
    let code = fork_and_wait(|| {
        // SAFETY: the child has one thread.
        if unsafe { daos::init(&InitOptions::default()) }.is_err() {
            return 2;
        }
        let dfs = Dfs::connect("pool", "cont").unwrap();
        let r = daos::close_all(Duration::from_secs(1)).unwrap();
        if (r.mounts_closed, r.containers_closed, r.pools_closed) != (1, 1, 1) {
            return 3;
        }
        drop(dfs);
        if Dfs::connect("pool", "cont").is_err() {
            return 4;
        }
        let _ = daos::shutdown(Duration::from_secs(1));
        if !matches!(Dfs::connect("pool", "cont"), Err(Error::ShuttingDown)) {
            return 5;
        }
        0
    });
    assert_eq!(code, 0);
}

/// The end of a process: calls and queue operations in progress are waited
/// for, for a limited time, and other threads begin none. Each case starts a
/// process of its own, which ends with `exit` while threads use DAOS, and reads
/// what a destructor of the mock found then.
mod ends {
    use super::*;
    use std::sync::OnceLock;

    /// How a process ended.
    struct End {
        status: std::process::ExitStatus,
        stderr: String,
        took: Duration,
        /// Threads inside a call, and events not finalised.
        left: String,
    }

    /// Run the helper `name`. The mock writes no record when `record` is
    /// false.
    fn run(name: &str, env: &[(&str, &str)], record: bool) -> End {
        let dir = std::env::temp_dir();
        let file = dir.join(format!("rust-daos-end-{}-{name}", std::process::id()));
        let _ = std::fs::remove_file(&file);
        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
        cmd.env("RUST_DAOS_CASE", format!("helper_{name}"));
        if record {
            cmd.env("RUST_DAOS_MOCK_END", &file);
        }
        for (k, v) in env {
            cmd.env(k, v);
        }
        let t0 = Instant::now();
        let out = cmd.output().unwrap();
        let took = t0.elapsed();
        let left = std::fs::read_to_string(&file).unwrap_or_default();
        let _ = std::fs::remove_file(&file);
        End {
            status: out.status,
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
            took,
            left,
        }
    }

    /// `end` with `status` in less than `limit`, without a word, and with
    /// nothing left in progress.
    fn assert_clean(end: &End, status: i32, limit: Duration) {
        assert_eq!(end.status.code(), Some(status), "{}", end.stderr);
        assert_eq!(end.stderr, "");
        assert_eq!(end.left, "0 0");
        assert!(end.took < limit, "took {:?}", end.took);
    }

    /// Four threads read one file for ever; returns when each has begun.
    fn readers(ctl: &MockCtl, dfs: &Dfs) {
        dfs.write("/f", &[7u8; 64]).unwrap();
        let before = ctl.calls("dfs_read");
        for _ in 0..4 {
            let file = dfs.open("/f").unwrap();
            thread::spawn(move || loop {
                // A refused read would end the thread with a message.
                let mut buf = [0u8; 64];
                assert_eq!(file.read_at(&mut buf, 0).unwrap(), 64);
            });
        }
        assert!(wait_for(|| ctl.calls("dfs_read") >= before + 4));
    }

    fn mock() -> (MockCtl, Dfs) {
        init_mock(MockVariant::Full);
        let ctl = MockCtl::open(MockVariant::Full);
        (ctl, Dfs::connect("pool", "cont").unwrap())
    }

    pub(super) fn exit_waits_for_calls() {
        for how in ["exit", "return"] {
            let end = run("exit_in_calls", &[("RUST_DAOS_HELPER_HOW", how)], true);
            assert_clean(&end, 0, Duration::from_secs(4));
        }
    }

    /// Whether this process is the helper that returns from `main`, which the
    /// runner of the cases does not do.
    pub(super) fn returns_from_main() -> bool {
        let is = |k: &str, v: &str| std::env::var(k).as_deref() == Ok(v);
        is("RUST_DAOS_CASE", "helper_exit_in_calls") && is("RUST_DAOS_HELPER_HOW", "return")
    }

    pub(super) fn helper_exit_in_calls() {
        let (ctl, dfs) = mock();
        ctl.set_delay("dfs_read", 300);
        readers(&ctl, &dfs);
        // Not dropped: a drop would close the mount before the end.
        std::mem::forget(dfs);
        if std::env::var("RUST_DAOS_HELPER_HOW").unwrap() == "exit" {
            // SAFETY: ends this process.
            unsafe { libc::exit(0) }
        }
    }

    /// A call that does not return holds the process for the limit only.
    pub(super) fn exit_does_not_wait_for_ever() {
        let end = run("exit_beside_a_stuck_call", &[], true);
        assert_eq!(end.status.code(), Some(0), "{}", end.stderr);
        assert_eq!(end.left, "4 0");
        assert!(
            end.took >= Duration::from_secs(5) && end.took < Duration::from_secs(7),
            "took {:?}",
            end.took
        );
    }

    pub(super) fn helper_exit_beside_a_stuck_call() {
        let (ctl, dfs) = mock();
        ctl.set_hold("dfs_read", true);
        readers(&ctl, &dfs);
        std::process::exit(0);
    }

    static MOUNT: OnceLock<Dfs> = OnceLock::new();

    /// Register `f` for the end of the process and make the mount: in the
    /// order that `RUST_DAOS_HELPER_ORDER` names, so that `f` runs after the
    /// wait of the crate (`before`) or before it.
    fn register_and_mount(f: extern "C" fn()) -> (MockCtl, Dfs) {
        // SAFETY: a function without arguments.
        let register = || assert_eq!(unsafe { libc::atexit(f) }, 0);
        if std::env::var("RUST_DAOS_HELPER_ORDER").unwrap() == "before" {
            register();
            mock()
        } else {
            let made = mock();
            register();
            made
        }
    }

    /// Call `exit` on the thread that `RUST_DAOS_HELPER_BY` names: this one
    /// (`main`), or a new one that never used DAOS (`fresh`).
    fn exit_by() -> ! {
        if std::env::var("RUST_DAOS_HELPER_BY").unwrap() == "main" {
            std::process::exit(0);
        }
        thread::spawn(|| std::process::exit(0));
        loop {
            thread::park();
        }
    }

    /// The orders of [`register_and_mount`] with the threads of [`exit_by`].
    const ENDS: [(&str, &str); 4] = [
        ("before", "main"),
        ("before", "fresh"),
        ("after", "main"),
        ("after", "fresh"),
    ];

    /// A function registered before `init` runs after the wait. It can use
    /// DAOS, and close everything although the threads were held in calls. So
    /// can one that was registered later and runs before.
    pub(super) fn later_functions_can_use_and_close() {
        for (order, by) in ENDS {
            let env = [
                ("RUST_DAOS_HELPER_ORDER", order),
                ("RUST_DAOS_HELPER_BY", by),
            ];
            println!("registered {order} init, exit by the {by} thread");
            let end = run("close_after_the_wait", &env, true);
            // Threads whose reads are refused then end with a message.
            assert_eq!(end.status.code(), Some(0), "{}", end.stderr);
            assert_eq!(end.left, "0 0");
            assert!(end.took < Duration::from_secs(4), "took {:?}", end.took);
        }
    }

    pub(super) fn helper_close_after_the_wait() {
        extern "C" fn last() {
            let dfs = MOUNT.get().unwrap();
            let ok =
                dfs.write("/last", b"1").is_ok() && dfs.read("/last").is_ok_and(|v| v == b"1") && {
                    let r = daos::shutdown(T);
                    !r.timed_out && r.remaining == daos::Remaining::default()
                };
            if !ok {
                // SAFETY: ends this process.
                unsafe { libc::_exit(3) }
            }
        }
        let (ctl, dfs) = register_and_mount(last);
        ctl.set_delay("dfs_read", 100);
        let dfs = MOUNT.get_or_init(|| dfs);
        readers(&ctl, dfs);
        exit_by()
    }

    /// A fork child does not wait for the calls its parent had in progress.
    pub(super) fn exit_of_a_fork_child_is_immediate() {
        // The record needs a lock that the child may have inherited locked.
        let end = run("exit_in_a_fork_child", &[], false);
        assert_eq!(end.status.code(), Some(0), "{}", end.stderr);
    }

    pub(super) fn helper_exit_in_a_fork_child() {
        let (ctl, dfs) = mock();
        ctl.set_hold("dfs_read", true);
        readers(&ctl, &dfs);
        let t0 = Instant::now();
        // SAFETY: exit runs the registered functions, which is what the case
        // is about.
        let code = fork_and_wait(|| unsafe { libc::exit(7) });
        let took = t0.elapsed();
        ctl.set_hold("dfs_read", false);
        assert_eq!(code, 7);
        assert!(took < Duration::from_secs(3), "took {took:?}");
    }

    #[cfg(feature = "eq")]
    use daos::eq::{Eq, EqOptions, Reaper};

    /// Operations of a queue are waited for, whoever reaps them, also those
    /// that a thread is submitting.
    #[cfg(feature = "eq")]
    pub(super) fn exit_waits_for_queues() {
        for reaper in ["thread", "caller"] {
            let env = [("RUST_DAOS_HELPER_REAPER", reaper)];
            let end = run("exit_with_operations", &env, true);
            assert_clean(&end, 0, Duration::from_secs(4));
            // The end comes at another point of the submits each time.
            for i in 0..20 {
                println!("run {i}, {reaper} mode");
                let end = run("exit_while_submitting", &env, true);
                assert_clean(&end, 0, Duration::from_secs(4));
            }
        }
        // A poll that does not return holds the process for the limit only.
        let env = [
            ("RUST_DAOS_HELPER_REAPER", "caller"),
            ("RUST_DAOS_HELPER_STUCK", "1"),
        ];
        let end = run("exit_with_operations", &env, true);
        assert_eq!(end.status.code(), Some(0), "{}", end.stderr);
        assert_eq!(end.left, "1 8");
        assert!(
            end.took >= Duration::from_secs(5) && end.took < Duration::from_secs(7),
            "took {:?}",
            end.took
        );
    }

    #[cfg(feature = "eq")]
    fn reaper() -> Reaper {
        match std::env::var("RUST_DAOS_HELPER_REAPER").unwrap().as_str() {
            "thread" => Reaper::Thread,
            _ => Reaper::Caller,
        }
    }

    #[cfg(feature = "eq")]
    pub(super) fn helper_exit_with_operations() {
        let (ctl, dfs) = mock();
        ctl.eq_mode(2);
        ctl.eq_delay(300);
        let q = Eq::new(&EqOptions::new().reaper(reaper())).unwrap();
        let file = dfs.create("/q").unwrap();
        let ops: Vec<_> = (0..8u64)
            .map(|i| q.write_at(&file, vec![i as u8; 64], i * 64).unwrap())
            .collect();
        std::mem::forget((ops, q, file, dfs));
        if std::env::var_os("RUST_DAOS_HELPER_STUCK").is_some() {
            ctl.set_hold("daos_eq_poll", true);
        }
        std::process::exit(0);
    }

    /// The operations of two situations in which nobody polls the queue but
    /// the crate at the end: a submit that ends after the queue was empty
    /// once, and a reaper thread held in a waker that submits.
    #[cfg(feature = "eq")]
    pub(super) fn exit_polls_the_queues() {
        for name in ["exit_beside_a_slow_submit", "exit_with_a_submitting_waker"] {
            let end = run(name, &[], true);
            assert_clean(&end, 0, Duration::from_secs(4));
        }
    }

    #[cfg(feature = "eq")]
    pub(super) fn helper_exit_beside_a_slow_submit() {
        let (ctl, dfs) = mock();
        ctl.eq_mode(2);
        ctl.eq_delay(50);
        let q = Eq::new(&EqOptions::new().reaper(Reaper::Caller)).unwrap();
        let q: &'static Eq = Box::leak(Box::new(q));
        let (a, b) = (dfs.create("/a").unwrap(), dfs.create("/b").unwrap());
        std::mem::forget(q.write_at(&a, vec![1u8; 8], 0).unwrap());
        ctl.set_hold("daos_event_init", true);
        thread::spawn(move || {
            std::mem::forget(q.write_at(&b, vec![2u8; 8], 0).unwrap());
            loop {
                thread::park();
            }
        });
        assert!(wait_for(|| ctl.held("daos_event_init")));
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(400));
            ctl.set_hold("daos_event_init", false);
        });
        std::mem::forget((a, dfs));
        std::process::exit(0);
    }

    /// Write to `file` with a waker that writes once more.
    #[cfg(feature = "eq")]
    fn submit_with_a_submitting_waker(q: &'static Eq, file: daos::File) {
        use std::future::Future;
        use std::pin::Pin;
        use std::task::{Context, Wake, Waker};
        struct Submit(&'static Eq, daos::File);
        impl Wake for Submit {
            fn wake(self: std::sync::Arc<Self>) {
                std::mem::forget(self.0.write_at(&self.1, vec![3u8; 8], 0));
            }
        }
        let mut op = q.write_at(&file, vec![1u8; 8], 0).unwrap();
        let waker = Waker::from(std::sync::Arc::new(Submit(q, file)));
        let mut cx = Context::from_waker(&waker);
        assert!(Pin::new(&mut op).poll(&mut cx).is_pending());
        std::mem::forget(op);
    }

    #[cfg(feature = "eq")]
    pub(super) fn helper_exit_with_a_submitting_waker() {
        let (ctl, dfs) = mock();
        ctl.eq_mode(2);
        ctl.eq_delay(300);
        let q = Eq::new(&EqOptions::new().reap_batch(1)).unwrap();
        let q: &'static Eq = Box::leak(Box::new(q));
        for i in 0..4 {
            submit_with_a_submitting_waker(q, dfs.create(&format!("/w{i}")).unwrap());
        }
        std::mem::forget(dfs);
        std::process::exit(0);
    }

    #[cfg(feature = "eq")]
    static QUEUE: OnceLock<Eq> = OnceLock::new();

    /// A function that runs after the wait can close a queue at once,
    /// although a thread was held in a submit to it.
    #[cfg(feature = "eq")]
    pub(super) fn later_functions_can_close_a_queue() {
        for (reaper, order) in [
            ("thread", "before"),
            ("thread", "after"),
            ("caller", "before"),
            ("caller", "after"),
        ] {
            let env = [
                ("RUST_DAOS_HELPER_REAPER", reaper),
                ("RUST_DAOS_HELPER_ORDER", order),
            ];
            let end = run("close_queue_after_the_wait", &env, true);
            // The thread whose submit is refused then ends with a message.
            assert_eq!(end.status.code(), Some(0), "{}", end.stderr);
            assert_eq!(end.left, "0 0");
            assert!(end.took < Duration::from_secs(4), "took {:?}", end.took);
        }
    }

    #[cfg(feature = "eq")]
    pub(super) fn helper_close_queue_after_the_wait() {
        extern "C" fn last() {
            if QUEUE.get().unwrap().close(T).is_err() {
                // SAFETY: ends this process.
                unsafe { libc::_exit(3) }
            }
        }
        let (ctl, dfs) = register_and_mount(last);
        ctl.eq_mode(2);
        ctl.eq_delay(1);
        let q = QUEUE.get_or_init(|| Eq::new(&EqOptions::new().reaper(reaper())).unwrap());
        let file = dfs.create("/q").unwrap();
        thread::spawn(move || loop {
            let op = q.write_at(&file, vec![1u8; 64], 0).unwrap();
            let _ = op.wait(T);
        });
        assert!(wait_for(|| ctl.calls("dfs_write") > 20));
        std::mem::forget(dfs);
        std::process::exit(0);
    }

    /// A function that runs at the end can start the first thread that the
    /// crate needs, in either order and also when a thread that never used
    /// DAOS calls `exit`.
    #[cfg(feature = "eq")]
    pub(super) fn later_functions_can_start_threads() {
        for (order, by) in ENDS {
            let env = [
                ("RUST_DAOS_HELPER_ORDER", order),
                ("RUST_DAOS_HELPER_BY", by),
            ];
            println!("registered {order} init, exit by the {by} thread");
            let end = run("start_threads_at_the_end", &env, true);
            assert_clean(&end, 0, Duration::from_secs(4));
        }
    }

    #[cfg(feature = "eq")]
    pub(super) fn helper_start_threads_at_the_end() {
        fn used() -> daos::Result<()> {
            let file = MOUNT.get().unwrap().create("/last")?;
            let q = Eq::new(&EqOptions::new())?;
            let op = q.write_at(&file, vec![1u8; 8], 0).unwrap();
            assert!(matches!(op.wait(T), daos::eq::Waited::Done(_)));
            q.close(T)?;
            drop(file);
            let r = daos::shutdown(T);
            assert!(!r.timed_out && r.remaining == daos::Remaining::default());
            Ok(())
        }
        extern "C" fn last() {
            if !matches!(std::panic::catch_unwind(used), Ok(Ok(()))) {
                // SAFETY: ends this process.
                unsafe { libc::_exit(3) }
            }
        }
        let (ctl, dfs) = register_and_mount(last);
        ctl.eq_mode(2);
        ctl.eq_delay(1);
        assert!(MOUNT.set(dfs).is_ok());
        exit_by()
    }

    /// A thread that awaits an operation gets the result that came in while
    /// the threads were held, when a function that runs later closes the
    /// queue.
    #[cfg(feature = "eq")]
    pub(super) fn later_functions_can_wait_for_tasks() {
        let env = [("RUST_DAOS_HELPER_ORDER", "before")];
        let end = run("await_at_the_end", &env, true);
        assert_eq!(end.status.code(), Some(0), "{}", end.stderr);
        assert!(end.took < Duration::from_secs(4), "took {:?}", end.took);
    }

    #[cfg(feature = "eq")]
    pub(super) fn helper_await_at_the_end() {
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;
        use std::task::{Context, Wake, Waker};
        static BLOCKED: AtomicBool = AtomicBool::new(false);
        static GO: AtomicBool = AtomicBool::new(false);
        static WAITS: AtomicBool = AtomicBool::new(false);
        static GOT: AtomicBool = AtomicBool::new(false);
        /// Keeps the thread of the queue until `GO`.
        struct Block;
        impl Wake for Block {
            fn wake(self: Arc<Self>) {
                BLOCKED.store(true, Ordering::SeqCst);
                assert!(wait_for(|| GO.load(Ordering::SeqCst)));
            }
        }
        struct Unpark(thread::Thread);
        impl Wake for Unpark {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
        }
        extern "C" fn last() {
            // Until something is closed no waker is called.
            thread::sleep(Duration::from_millis(100));
            let early = GOT.load(Ordering::SeqCst);
            GO.store(true, Ordering::SeqCst);
            let closed = QUEUE.get().unwrap().close(T).is_ok();
            if early || !closed || !wait_for(|| GOT.load(Ordering::SeqCst)) {
                // SAFETY: ends this process.
                unsafe { libc::_exit(3) }
            }
        }
        let (ctl, dfs) = register_and_mount(last);
        ctl.eq_mode(2);
        ctl.eq_delay(1);
        // Nothing completes before its waker is there.
        ctl.eq_hold(true);
        let q = QUEUE.get_or_init(|| Eq::new(&EqOptions::new()).unwrap());
        let mut op = q
            .write_at(&dfs.create("/first").unwrap(), vec![1u8; 8], 0)
            .unwrap();
        let waker = Waker::from(Arc::new(Block));
        assert!(Pin::new(&mut op)
            .poll(&mut Context::from_waker(&waker))
            .is_pending());
        assert_eq!(ctl.eq_release(1), 1);
        assert!(wait_for(|| BLOCKED.load(Ordering::SeqCst)));
        // Only the end of the process polls for this one.
        let file = dfs.create("/awaited").unwrap();
        thread::spawn(move || {
            let mut op = q.write_at(&file, vec![1u8; 8], 0).unwrap();
            let waker = Waker::from(Arc::new(Unpark(thread::current())));
            let mut cx = Context::from_waker(&waker);
            while Pin::new(&mut op).poll(&mut cx).is_pending() {
                WAITS.store(true, Ordering::SeqCst);
                thread::park();
            }
            GOT.store(true, Ordering::SeqCst);
        });
        assert!(wait_for(|| WAITS.load(Ordering::SeqCst)));
        assert_eq!(ctl.eq_release(1), 1);
        std::mem::forget((op, dfs));
        std::process::exit(0);
    }

    #[cfg(feature = "eq")]
    pub(super) fn helper_exit_while_submitting() {
        let (ctl, dfs) = mock();
        ctl.eq_mode(2);
        ctl.eq_delay(1);
        let q = std::sync::Arc::new(Eq::new(&EqOptions::new().reaper(reaper())).unwrap());
        for t in 0..2u64 {
            let (q, file) = (q.clone(), dfs.create(&format!("/s{t}")).unwrap());
            thread::spawn(move || loop {
                let ops: Vec<_> = (0..8u64)
                    .map(|i| q.write_at(&file, vec![1u8; 64], i * 64).unwrap())
                    .collect();
                for op in ops {
                    let _ = op.wait(T);
                }
            });
        }
        assert!(wait_for(|| ctl.calls("dfs_write") > 40));
        let us = u64::from(std::process::id()) % 997;
        thread::sleep(Duration::from_micros(us));
        std::process::exit(0);
    }
}

/// Cases of event queues through the C mock: the queue functions of the
/// loaded library, with real memory and completions made by other threads.
#[cfg(feature = "eq")]
mod queues {
    use super::*;
    use daos::eq::{Done, Eq, EqOptions, Op, Reaper, Waited};

    pub(crate) const T5: Duration = Duration::from_secs(5);

    /// Operations of the stress parts (`RUST_DAOS_EQ_OPS`, 2,000 by default),
    /// rounded down to a multiple of 4, so that the cases that halve it into
    /// writes and reads and those that deal it to 4 threads make exactly
    /// this many.
    pub(crate) fn ops() -> usize {
        std::env::var("RUST_DAOS_EQ_OPS")
            .ok()
            .map(|v| {
                let n: usize = v
                    .parse()
                    .unwrap_or_else(|_| panic!("RUST_DAOS_EQ_OPS is no number: {v:?}"));
                assert!(n >= 4, "RUST_DAOS_EQ_OPS must be at least 4, not {n}");
                n - n % 4
            })
            .unwrap_or(2000)
    }

    pub(crate) fn pattern(seed: u64, len: usize) -> Vec<u8> {
        (0..len)
            .map(|i| (i as u64).wrapping_mul(131).wrapping_add(seed * 7 + 1) as u8)
            .collect()
    }

    pub(crate) fn setup() -> (MockCtl, Dfs) {
        init_mock(MockVariant::Full);
        let ctl = MockCtl::open(MockVariant::Full);
        let dfs = Dfs::connect("pool", "cont").unwrap();
        (ctl, dfs)
    }

    pub(crate) fn queue(reaper: Reaper) -> Eq {
        Eq::new(&EqOptions::new().reaper(reaper)).unwrap()
    }

    /// The result and the buffer of an operation that must complete in `T5`.
    pub(crate) fn done<T: std::fmt::Debug, B>(op: Op<T, B>) -> (Result<T, Error>, B) {
        match op.wait(T5) {
            Waited::Done(d) => {
                let Done { result, buf, .. } = d;
                (result, buf)
            }
            other => panic!("{other:?}"),
        }
    }

    /// Wait at most `T5` for `cond`.
    pub(crate) fn until(what: &str, mut cond: impl FnMut() -> bool) {
        let end = Instant::now() + T5;
        while !cond() {
            assert!(Instant::now() < end, "{what}: not within {T5:?}");
            thread::sleep(Duration::from_millis(1));
        }
    }

    const MODES: [Reaper; 2] = [Reaper::Thread, Reaper::Caller];

    pub(crate) fn eq_file_io_through_the_library() {
        let (ctl, dfs) = setup();
        for (m, reaper) in MODES.into_iter().enumerate() {
            let creates = ctl.calls("daos_eq_create");
            let destroys = ctl.calls("daos_eq_destroy");
            let q = queue(reaper);
            let file = dfs.create(&format!("/eqio{m}")).unwrap();
            let mut off = 0u64;
            for (i, size) in [1usize, 4096, (1 << 20) + 1].into_iter().enumerate() {
                let data = pattern(i as u64 + 10 * m as u64, size);
                let (r, back) = done(q.write_at(&file, data.clone(), off).unwrap());
                r.unwrap();
                assert_eq!(back, data);
                let (r, back) = done(q.read_at(&file, vec![0u8; size], off).unwrap());
                assert_eq!(r.unwrap(), size);
                assert_eq!(back, data);
                let mut twin = vec![0u8; size];
                assert_eq!(file.read_at(&mut twin, off).unwrap(), size);
                assert_eq!(twin, data);
                // A read past the end gives the count the blocking call gives.
                let (r, _) = done(q.read_at(&file, vec![0u8; size + 7], off).unwrap());
                let mut twin = vec![0u8; size + 7];
                assert_eq!(r.unwrap(), file.read_at(&mut twin, off).unwrap());
                off += size as u64;
            }
            q.close(T5).unwrap();
            assert_eq!(ctl.calls("daos_eq_create"), creates + 1);
            assert_eq!(ctl.calls("daos_eq_destroy"), destroys + 1);
        }
        assert_eq!(ctl.eq_forced_destroys(), 0);
        assert_eq!(ctl.eq_open(), 0);
        assert_eq!(ctl.live_events(), 0);
        assert_eq!(ctl.eq_fini_unreaped(), 0);
        assert_eq!(ctl.calls("daos_event_init"), ctl.calls("daos_event_fini"));
        dfs.close(T).unwrap();
    }

    /// A byte array and an array of 8-byte cells in a container of the
    /// mock.
    fn arrays() -> (MockCtl, Container, daos::Array, daos::Array) {
        init_mock(MockVariant::Full);
        let ctl = MockCtl::open(MockVariant::Full);
        let c = Container::open("pool", "eq-arrays").unwrap();
        let byte = c
            .array_open_with_attr(
                super::new_oid(&c, ObjectType::ArrayByte),
                OpenMode::ReadWrite,
                1,
                64,
            )
            .unwrap();
        let cells = c
            .array_create(super::new_oid(&c, ObjectType::Array), 8, 64)
            .unwrap();
        (ctl, c, byte, cells)
    }

    pub(crate) fn eq_array_io_through_the_library() {
        let (ctl, c, byte, cells) = arrays();
        for (m, reaper) in MODES.into_iter().enumerate() {
            let q = queue(reaper);
            let data = pattern(20 + m as u64, 100);
            done(q.array_write_at(&byte, 0, data.clone()).unwrap())
                .0
                .unwrap();
            for (index, len) in [(0u64, 100usize), (50, 100), (200, 16)] {
                let (r, back) = done(q.array_read_at(&byte, index, vec![0xEEu8; len]).unwrap());
                let mut twin = vec![0xEEu8; len];
                let blocking = byte.read_at(None, index, &mut twin).unwrap();
                assert_eq!(r.unwrap(), blocking, "{index} {len}");
                assert_eq!(back, twin, "{index} {len}");
            }
            let data = pattern(30 + m as u64, 32);
            done(q.array_write_at(&cells, 2, data.clone()).unwrap())
                .0
                .unwrap();
            let (r, back) = done(q.array_read_at(&cells, 0, vec![0xEEu8; 48]).unwrap());
            let mut twin = vec![0xEEu8; 48];
            let blocking = cells.read_at(None, 0, &mut twin).unwrap();
            let r = r.unwrap();
            assert_eq!(r, blocking);
            assert_eq!(r.counts(), None);
            assert_eq!(back, twin);
            assert_eq!(&back[16..], &data[..]);
            q.close(T5).unwrap();
        }
        assert_eq!(ctl.live_events(), 0);
        assert_eq!(ctl.calls("daos_event_init"), ctl.calls("daos_event_fini"));
        drop((byte, cells));
        c.close(T).unwrap();
        assert_eq!(ctl.live_objs(), 0);
    }

    /// The wait for an operation without a value, for later.
    fn done_unit<B: 'static>(op: Op<(), B>) -> Box<dyn FnOnce() -> Result<(), Error>> {
        Box::new(move || done(op).0)
    }

    pub(crate) fn eq_kv_io_through_the_library() {
        init_mock(MockVariant::Full);
        let ctl = MockCtl::open(MockVariant::Full);
        let c = Container::open("pool", "eq-kv").unwrap();
        let kv = c
            .kv(
                super::new_oid(&c, ObjectType::KvHashed),
                OpenMode::ReadWrite,
            )
            .unwrap();
        for (m, reaper) in MODES.into_iter().enumerate() {
            let q = queue(reaper);
            let value = pattern(40 + m as u64, 24);
            // Completions held: the library reads the key after the submit
            // returned, and the key string of the caller is gone by then.
            ctl.eq_hold(true);
            let key = format!("key-{m}");
            let put = q.kv_put(&kv, &key, value.clone()).unwrap();
            drop(key);
            ctl.eq_hold(false);
            ctl.eq_release(0);
            done(put).0.unwrap();
            let key = format!("key-{m}");
            // The library read the key after the caller's string was gone:
            // the value is under that key, and not under "key-x".
            assert_eq!(kv.get(None, &key).unwrap(), Some(value.clone()));
            assert_eq!(kv.get(None, "key-x").unwrap(), None);
            for len in [32usize, 24, 8, 0] {
                let (r, back) = done(q.kv_get(&kv, &key, vec![0xEEu8; len]).unwrap());
                let mut twin = vec![0xEEu8; len];
                let blocking = kv.get_into(None, &key, &mut twin);
                assert_eq!(format!("{r:?}"), format!("{blocking:?}"), "{len}");
                assert_eq!(back, twin, "{len}");
            }
            done(q.kv_remove(&kv, &key).unwrap()).0.unwrap();
            assert_eq!(kv.get(None, &key).unwrap(), None);
            let (r, _) = done(q.kv_get(&kv, &key, vec![0u8; 8]).unwrap());
            assert_eq!(r.unwrap(), None);
            q.close(T5).unwrap();
        }
        // A failure set while a call of the same function is held belongs
        // to the next call submitted, not to the one that completes next.
        let q = queue(Reaper::Caller);
        kv.put(None, "a", &[1u8; 4]).unwrap();
        for op in ["daos_kv_put", "daos_kv_get", "daos_kv_remove"] {
            ctl.eq_hold(true);
            let submit = || -> Box<dyn FnOnce() -> Result<(), Error>> {
                match op {
                    "daos_kv_put" => done_unit(q.kv_put(&kv, "b", vec![2u8; 3]).unwrap()),
                    "daos_kv_get" => {
                        let op = q.kv_get(&kv, "a", vec![0u8; 8]).unwrap();
                        Box::new(move || done(op).0.map(|_| ()))
                    }
                    _ => done_unit(q.kv_remove(&kv, "b").unwrap()),
                }
            };
            let first = submit();
            ctl.eq_fail_completion(op, -1005);
            let second = submit();
            ctl.eq_hold(false);
            ctl.eq_release(0);
            first().unwrap();
            match second() {
                Err(Error::Daos { op: o, code, .. }) => assert_eq!((o, code.value()), (op, 1005)),
                other => panic!("{op}: {other:?}"),
            }
        }
        q.close(T5).unwrap();
        assert_eq!(ctl.live_events(), 0);
        assert_eq!(ctl.calls("daos_event_init"), ctl.calls("daos_event_fini"));
        drop(kv);
        c.close(T).unwrap();
        assert_eq!(ctl.live_objs(), 0);
    }

    pub(crate) fn eq_single_value_io_through_the_library() {
        init_mock(MockVariant::Full);
        let ctl = MockCtl::open(MockVariant::Full);
        let c = Container::open("pool", "eq-single").unwrap();
        let hashed = c
            .object(
                super::new_oid(&c, ObjectType::MultiHashed),
                OpenMode::ReadWrite,
            )
            .unwrap();
        let int = c
            .object(
                super::new_oid(&c, ObjectType::DkeyUint64),
                OpenMode::ReadWrite,
            )
            .unwrap();
        for (m, reaper) in MODES.into_iter().enumerate() {
            let q = queue(reaper);
            for (o, dkey) in [(&hashed, b"dkey".to_vec()), (&int, u64_key(5).to_vec())] {
                let value = pattern(60 + m as u64, 24);
                // Completions held: the library reads the keys, the iod and
                // the list after the submit returned, and the key vectors of
                // the caller are gone by then.
                ctl.eq_hold(true);
                let (d, a) = (dkey.clone(), format!("akey-{m}").into_bytes());
                let update = q.update_single(o, &d, &a, value.clone()).unwrap();
                drop((d, a));
                ctl.eq_hold(false);
                ctl.eq_release(0);
                done(update).0.unwrap();
                let akey = format!("akey-{m}").into_bytes();
                // The value is under those keys, and not under "akey-x".
                assert_eq!(
                    o.get_single_vec(None, &dkey, &akey).unwrap(),
                    Some(value.clone())
                );
                assert_eq!(o.get_single_vec(None, &dkey, b"akey-x").unwrap(), None);
                for (key, len) in [
                    (&akey[..], 32usize),
                    (&akey[..], 24),
                    (&akey[..], 8),
                    (&akey[..], 0),
                    (b"akey-x", 8),
                    (b"akey-x", 0),
                ] {
                    ctl.eq_hold(true);
                    let op = q.fetch_single(o, &dkey, key, vec![0xEEu8; len]).unwrap();
                    ctl.eq_hold(false);
                    ctl.eq_release(0);
                    let (r, back) = done(op);
                    let mut twin = vec![0xEEu8; len];
                    let blocking = o.get_single(None, &dkey, key, &mut twin);
                    assert_eq!(format!("{r:?}"), format!("{blocking:?}"), "{key:?} {len}");
                    assert_eq!(back, twin, "{key:?} {len}");
                    match (key == &akey[..], len) {
                        (true, 0 | 8) => assert!(
                            matches!(r, Err(Error::BufferTooSmall { needed: 24, .. })),
                            "{r:?}"
                        ),
                        (true, _) => assert_eq!(r.unwrap(), Some(24)),
                        (false, _) => assert_eq!(r.unwrap(), None),
                    }
                }
            }
            q.close(T5).unwrap();
        }
        // A failure set while a call of the same function is held belongs
        // to the next call submitted, not to the one that completes next.
        let q = queue(Reaper::Caller);
        hashed.put_single(None, b"d", b"a", &[1u8; 4]).unwrap();
        for op in ["daos_obj_update", "daos_obj_fetch"] {
            ctl.eq_hold(true);
            let submit = || -> Box<dyn FnOnce() -> Result<(), Error>> {
                if op == "daos_obj_update" {
                    done_unit(q.update_single(&hashed, b"d", b"b", vec![2u8; 3]).unwrap())
                } else {
                    let op = q.fetch_single(&hashed, b"d", b"a", vec![0u8; 8]).unwrap();
                    Box::new(move || done(op).0.map(|_| ()))
                }
            };
            let first = submit();
            ctl.eq_fail_completion(op, -1005);
            let second = submit();
            ctl.eq_hold(false);
            ctl.eq_release(0);
            first().unwrap();
            match second() {
                Err(Error::Daos { op: o, code, .. }) => assert_eq!((o, code.value()), (op, 1005)),
                other => panic!("{op}: {other:?}"),
            }
        }
        q.close(T5).unwrap();
        assert_eq!(ctl.live_events(), 0);
        assert_eq!(ctl.calls("daos_event_init"), ctl.calls("daos_event_fini"));
        drop((hashed, int));
        c.close(T).unwrap();
        assert_eq!(ctl.live_objs(), 0);
    }

    pub(crate) fn eq_closed_handle_through_the_library() {
        let (ctl, c, byte, cells) = arrays();
        let q = queue(Reaper::Caller);
        let closes = ctl.calls("daos_array_close");
        ctl.eq_hold(true);
        let op = q.array_write_at(&byte, 0, pattern(5, 64)).unwrap();
        byte.close().unwrap();
        assert_eq!(ctl.calls("daos_array_close"), closes);
        ctl.eq_hold(false);
        ctl.eq_release(0);
        done(op).0.unwrap();
        until("the deferred close", || {
            ctl.calls("daos_array_close") == closes + 1 && daos::stats().deferred_pending == 0
        });
        assert_eq!(ctl.calls("daos_array_close"), closes + 1);
        q.close(T5).unwrap();
        assert_eq!(ctl.live_events(), 0);
        drop(cells);
        c.close(T).unwrap();
        assert_eq!(ctl.live_objs(), 0);
    }

    pub(crate) fn eq_completion_modes() {
        let (ctl, dfs) = setup();
        let n = ops();
        let size = 64usize;
        // progress, inline, thread
        for mode in 0..3 {
            ctl.eq_mode(mode);
            ctl.eq_delay(if mode == 2 { 5 } else { 0 });
            for reaper in MODES {
                for (order, seed) in [(0, 0u64), (1, 0), (2, 7 + mode as u64)] {
                    ctl.eq_order(order, seed);
                    let slice = if mode == 2 && reaper == Reaper::Thread {
                        Duration::from_secs(10)
                    } else {
                        Duration::from_millis(1)
                    };
                    let q = Eq::new(
                        &EqOptions::new()
                            .reaper(reaper)
                            .max_in_flight(256)
                            .poll_slice(slice),
                    )
                    .unwrap();
                    let path = format!("/modes-{mode}-{order}-{reaper:?}");
                    let file = dfs.create(&path).unwrap();
                    let inits = ctl.calls("daos_event_init");
                    let finis = ctl.calls("daos_event_fini");
                    let comps = ctl.eq_completions("dfs_write") + ctl.eq_completions("dfs_read");
                    let t0 = Instant::now();
                    // Writes first, then the reads of the same places; each
                    // batch is held and let go at once, so the order applies
                    // (inline mode is not held: it completes in the submit).
                    let writes = n / 2;
                    let mut i = 0;
                    while i < n {
                        // A batch holds writes or reads, never both: a
                        // read may complete before a write of its batch.
                        let end = if i < writes { writes } else { n };
                        let batch = (end - i).min(128);
                        if mode != 1 {
                            ctl.eq_hold(true);
                        }
                        let mut w = Vec::new();
                        let mut r = Vec::new();
                        for k in i..i + batch {
                            if k < writes {
                                let op = q
                                    .write_at(&file, pattern(k as u64, size), (k * size) as u64)
                                    .unwrap();
                                w.push(op);
                            } else {
                                let j = k - writes;
                                let op = q
                                    .read_at(&file, vec![0u8; size], (j * size) as u64)
                                    .unwrap();
                                r.push((j, op));
                            }
                        }
                        if mode != 1 {
                            ctl.eq_hold(false);
                            ctl.eq_release(0);
                        }
                        for op in w {
                            done(op).0.unwrap();
                        }
                        for (j, op) in r {
                            let (res, buf) = done(op);
                            assert_eq!(res.unwrap(), size);
                            assert_eq!(buf, pattern(j as u64, size), "read {j}");
                        }
                        i += batch;
                    }
                    let took = t0.elapsed();
                    let s = q.stats();
                    println!(
                        "mode {mode} order {order} {reaper:?}: {n} operations in {took:?}, claimed at submit {}",
                        s.claimed_at_submit
                    );
                    assert_eq!(s.submitted, n as u64);
                    assert_eq!(s.completed, n as u64);
                    assert_eq!(s.failed, 0);
                    assert_eq!(
                        ctl.eq_completions("dfs_write") + ctl.eq_completions("dfs_read") - comps,
                        n as u64
                    );
                    assert_eq!(ctl.calls("daos_event_init") - inits, n as u64);
                    assert_eq!(ctl.calls("daos_event_fini") - finis, n as u64);
                    if mode == 1 && reaper == Reaper::Caller {
                        assert_eq!(s.claimed_at_submit, n as u64);
                    }
                    if mode == 2 && reaper == Reaper::Thread {
                        // The blocking poll of the queue's thread was woken by
                        // the completions; it did not wait out its slice.
                        assert!(took < T5, "{took:?}");
                    }
                    q.close(T5).unwrap();
                    file.close().unwrap();
                }
            }
        }
        ctl.eq_mode(0);
        assert_eq!(ctl.eq_open(), 0);
        assert_eq!(ctl.live_events(), 0);
        assert_eq!(ctl.eq_fini_unreaped(), 0);
        dfs.close(T).unwrap();
    }

    pub(crate) fn eq_progress_by_a_test_of_another_event() {
        let (ctl, dfs) = setup();
        let q = queue(Reaper::Caller);
        let file = dfs.create("/another").unwrap();
        ctl.eq_hold(true);
        let a = q.write_at(&file, pattern(1, 16), 0).unwrap();
        // A may complete at the next progress of its queue; nothing makes any.
        assert_eq!(ctl.eq_release(1), 1);
        assert_eq!(ctl.eq_query(0), (1, 0));
        let finis = ctl.calls("daos_event_fini");
        // B is held; its own test at submit makes the progress that
        // completes A.
        let b = q.write_at(&file, pattern(2, 16), 16).unwrap();
        assert_eq!(ctl.eq_query(0), (1, 1));
        assert!(!a.is_done(), "A was finalised before a poll");
        assert_eq!(ctl.calls("daos_event_fini"), finis);
        assert_eq!(q.poll(Duration::ZERO).unwrap(), 1);
        assert!(a.is_done());
        assert_eq!(ctl.calls("daos_event_fini"), finis + 1);
        done(a).0.unwrap();
        ctl.eq_hold(false);
        ctl.eq_release(0);
        done(b).0.unwrap();
        assert_eq!(ctl.eq_query(0), (0, 0));
        q.close(T5).unwrap();
        assert_eq!(ctl.live_events(), 0);
        dfs.close(T).unwrap();
    }

    pub(crate) fn eq_buffer_is_read_at_completion() {
        let (ctl, dfs) = setup();
        let q = queue(Reaper::Thread);
        let file = dfs.create("/late").unwrap();
        let data = pattern(3, 4096);
        let sum: u64 = data.iter().map(|b| *b as u64).sum();
        ctl.eq_hold(true);
        drop(q.write_at(&file, data.clone(), 0).unwrap());
        assert_eq!(q.abandoned(), 1);
        ctl.eq_hold(false);
        ctl.eq_release(0);
        // The entry leaves the table before the abandoned count goes down.
        until("the dropped write", || {
            q.in_flight() == 0 && q.abandoned() == 0
        });
        assert_eq!(ctl.eq_last_sum(), sum);
        let mut back = vec![0u8; 4096];
        file.read_at(&mut back, 0).unwrap();
        assert_eq!(back, data);
        // A read whose `Op` is dropped: its buffer stays until it completed.
        ctl.eq_hold(true);
        drop(q.read_at(&file, vec![0u8; 4096], 0).unwrap());
        assert_eq!(q.abandoned(), 1);
        ctl.eq_hold(false);
        ctl.eq_release(0);
        until("the dropped read", || {
            q.in_flight() == 0 && q.abandoned() == 0
        });
        q.close(T5).unwrap();
        assert_eq!(ctl.live_events(), 0);
        dfs.close(T).unwrap();
    }

    pub(crate) fn eq_unlaunched_event_is_claimed() {
        let (ctl, dfs) = setup();
        let q = queue(Reaper::Caller);
        let file = dfs.create("/unlaunched").unwrap();
        file.write_all_at(b"bytes", 0).unwrap();
        ctl.eq_unlaunched("dfs_read", 5);
        let polls = ctl.calls("daos_eq_poll");
        let op = q.read_at(&file, vec![0u8; 5], 0).unwrap();
        assert_eq!(ctl.eq_query(0), (0, 0));
        match done(op).0 {
            Err(Error::Dfs { op, errno, .. }) => {
                assert_eq!(op, "dfs_read");
                assert_eq!(errno, 5);
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(ctl.eq_query(0), (0, 0));
        assert_eq!(ctl.calls("daos_eq_poll"), polls);
        assert_eq!(q.stats().claimed_at_submit, 1);
        assert_eq!(ctl.live_events(), 0);
        q.close(T5).unwrap();
        dfs.close(T).unwrap();
    }

    pub(crate) fn eq_table_and_library_agree() {
        let (ctl, dfs) = setup();
        // Completions on the mock's thread, so nothing polls the queue
        // unless the case does.
        ctl.eq_mode(2);
        let q = queue(Reaper::Caller);
        let file = dfs.create("/agree").unwrap();
        ctl.eq_hold(true);
        let mut ops: Vec<_> = (0..5)
            .map(|i| q.write_at(&file, pattern(i, 8), i * 8).unwrap())
            .collect();
        assert_eq!(ctl.eq_query(0), (5, 0));
        assert_eq!(q.in_flight(), 5);
        assert_eq!(ctl.eq_release(2), 2);
        until("two completions", || ctl.eq_query(0) == (3, 2));
        assert_eq!(q.in_flight(), 5);
        assert_eq!(q.poll(T5).unwrap(), 2);
        assert_eq!(ctl.eq_query(0), (3, 0));
        assert_eq!(q.in_flight(), 3);
        ctl.eq_hold(false);
        ctl.eq_release(0);
        while q.in_flight() > 0 {
            q.poll(T5).unwrap();
        }
        assert_eq!(ctl.eq_query(0), (0, 0));
        for op in ops.drain(..) {
            done(op).0.unwrap();
        }
        q.close(T5).unwrap();
        ctl.eq_mode(0);
        dfs.close(T).unwrap();
    }

    pub(crate) fn eq_close_and_destroy_rules() {
        let (ctl, dfs) = setup();
        let file = dfs.create("/rules").unwrap();
        let q = queue(Reaper::Thread);
        let destroys = ctl.calls("daos_eq_destroy");
        ctl.eq_hold(true);
        let a = q.write_at(&file, pattern(1, 8), 0).unwrap();
        match q.close(Duration::ZERO) {
            Err(Error::Busy {
                async_in_flight, ..
            }) => assert_eq!(async_in_flight, 1),
            other => panic!("{other:?}"),
        }
        assert_eq!(ctl.calls("daos_eq_destroy"), destroys);
        // The queue takes submits again.
        let b = q.write_at(&file, pattern(2, 8), 8).unwrap();
        ctl.eq_hold(false);
        ctl.eq_release(0);
        q.close(T5).unwrap();
        assert_eq!(ctl.calls("daos_eq_destroy"), destroys + 1);
        done(a).0.unwrap();
        done(b).0.unwrap();
        // The last handle dropped while an operation is held: the destroy
        // waits for the completion.
        let q = queue(Reaper::Thread);
        ctl.eq_hold(true);
        let c = q.write_at(&file, pattern(3, 8), 16).unwrap();
        drop(q);
        thread::sleep(Duration::from_millis(50));
        assert_eq!(ctl.calls("daos_eq_destroy"), destroys + 1);
        ctl.eq_hold(false);
        ctl.eq_release(0);
        done(c).0.unwrap();
        until("the destroy of the dropped queue", || {
            ctl.calls("daos_eq_destroy") == destroys + 2
        });
        until("no queue", || ctl.eq_open() == 0);
        // The same in caller mode, where no thread of the queue holds it:
        // the `Op` reaps, and only then is the queue destroyed.
        let q = queue(Reaper::Caller);
        ctl.eq_hold(true);
        let c = q.write_at(&file, pattern(4, 8), 24).unwrap();
        drop(q);
        thread::sleep(Duration::from_millis(50));
        assert_eq!(ctl.calls("daos_eq_destroy"), destroys + 2);
        ctl.eq_hold(false);
        ctl.eq_release(0);
        done(c).0.unwrap();
        until("the destroy of the dropped queue", || {
            ctl.calls("daos_eq_destroy") == destroys + 3
        });
        until("no queue", || ctl.eq_open() == 0);
        assert_eq!(ctl.eq_forced_destroys(), 0);
        assert_eq!(ctl.live_events(), 0);
        dfs.close(T).unwrap();
    }

    /// Two writes on the main queue, the second submitted while that
    /// queue's poll is held inside the mock (a write on a caller-mode queue
    /// comes in between), then 4 threads submit `ops()` writes to a thread-mode queue that
    /// polls with a slice of 50 ms, completed on the mock's thread after
    /// 1 ms; the statistics of the queue at the end.
    fn submit_beside_a_blocking_poll(ctl: &MockCtl, dfs: &Dfs, path: &str) -> daos::eq::EqStats {
        ctl.eq_mode(2);
        ctl.eq_delay(1);
        let q = Eq::new(
            &EqOptions::new()
                .reaper(Reaper::Thread)
                .poll_slice(Duration::from_millis(50)),
        )
        .unwrap();
        let file = std::sync::Arc::new(dfs.create(path).unwrap());
        // One test that meets the poll for sure, whatever the scheduling: a
        // held write keeps the queue's thread polling, that poll is held
        // inside the mock as a waiting one, and then a second write on the
        // same queue is submitted (a write on a caller-mode queue comes in
        // between). The count is read after the first write returned (its
        // own test may already have met the poll), so the one test measured
        // is that of the second write.
        let other = queue(Reaper::Caller);
        let (first, second, third) = {
            let _park = ctl.park_polls();
            let first = q.write_at(&file, pattern(0, 64), 0).unwrap();
            until("a poll held in the mock", || ctl.eq_poll_parked());
            // A poll with timeout zero of another queue leaves the park as
            // it is.
            let third = other.write_at(&file, pattern(2, 64), 128).unwrap();
            let polls = ctl.calls("daos_eq_poll");
            other.poll(Duration::ZERO).unwrap();
            assert!(ctl.calls("daos_eq_poll") > polls);
            assert!(
                ctl.eq_poll_parked(),
                "the park ended by a poll of another queue"
            );
            let (c0, m0) = (q.stats().tests_beside_poll, ctl.eq_overlaps());
            let second = q.write_at(&file, pattern(1, 64), 64).unwrap();
            // The one test counts once on both sides.
            assert_eq!(ctl.eq_overlaps(), m0 + 1, "the test beside the parked poll");
            assert_eq!(
                q.stats().tests_beside_poll,
                c0 + 1,
                "the same test by the crate"
            );
            (first, second, third)
        };
        done(first).0.unwrap();
        done(second).0.unwrap();
        done(third).0.unwrap();
        other.close(T5).unwrap();
        let mut back = vec![0u8; 128];
        assert_eq!(file.read_at(&mut back, 0).unwrap(), 128);
        assert_eq!(back[..64], pattern(0, 64)[..]);
        assert_eq!(back[64..], pattern(1, 64)[..]);
        let n = ops();
        let threads = 4;
        let each = n / threads;
        assert!(each > 0);
        let mut hs = Vec::new();
        for t in 0..threads {
            let q = q.clone();
            let file = std::sync::Arc::clone(&file);
            hs.push(thread::spawn(move || {
                let mut ring = std::collections::VecDeque::new();
                for k in 0..each {
                    let i = (t * each + k) as u64;
                    ring.push_back(q.write_at(&file, pattern(i, 64), i * 64).unwrap());
                    if ring.len() >= 16 {
                        done(ring.pop_front().unwrap()).0.unwrap();
                    }
                }
                for op in ring {
                    done(op).0.unwrap();
                }
            }));
        }
        for h in hs {
            h.join().unwrap();
        }
        let s = q.stats();
        assert_eq!(s.completed, (each * threads + 2) as u64);
        q.close(T5).unwrap();
        ctl.eq_mode(0);
        s
    }

    pub(crate) fn eq_submit_beside_a_blocking_poll_on_the_mock() {
        let (ctl, dfs) = setup();
        let s = submit_beside_a_blocking_poll(&ctl, &dfs, "/beside");
        let overlaps = ctl.eq_overlaps();
        println!(
            "submitted {}, claimed at submit {}, tests beside a poll on the mock {overlaps}",
            s.submitted, s.claimed_at_submit
        );
        assert!(overlaps > 0, "no test ran beside a blocking poll");
        dfs.close(T).unwrap();
    }

    pub(crate) fn eq_overlap_count_matches_the_mock() {
        let (ctl, dfs) = setup();
        // Caller mode and completions inside the submitting call: nothing
        // polls, so no test can be beside a poll.
        ctl.eq_mode(1);
        let q = queue(Reaper::Caller);
        let file = dfs.create("/nopoll").unwrap();
        for i in 0..100u64 {
            let op = q.write_at(&file, pattern(i, 8), i * 8).unwrap();
            assert!(op.is_done());
            done(op).0.unwrap();
        }
        assert_eq!(ctl.calls("daos_eq_poll"), 0);
        assert_eq!(q.stats().tests_beside_poll, 0);
        assert_eq!(ctl.eq_overlaps(), 0);
        q.close(T5).unwrap();
        ctl.eq_mode(0);
        // The load of the case beside a blocking poll: the crate counts too.
        let s = submit_beside_a_blocking_poll(&ctl, &dfs, "/beside");
        println!(
            "tests beside a poll: {} by the crate, {} on the mock",
            s.tests_beside_poll,
            ctl.eq_overlaps()
        );
        // The crate marks the poll from before its call to after it, a span
        // that holds the mock's, so every test the mock counts it counts too.
        assert!(ctl.eq_overlaps() > 0);
        assert!(s.tests_beside_poll >= ctl.eq_overlaps());
        dfs.close(T).unwrap();
    }

    pub(crate) fn eq_failed_test_and_failed_poll() {
        let (ctl, dfs) = setup();
        let file = dfs.create("/failed").unwrap();
        // A failed test at submit: the poll owner finds the completion.
        let q = queue(Reaper::Thread);
        ctl.set_fail("daos_event_test", -1003, 0, 1);
        done(q.write_at(&file, pattern(1, 8), 0).unwrap())
            .0
            .unwrap();
        assert_eq!(q.stats().event_test_errors, 1);
        q.close(T5).unwrap();
        // A failed poll in caller mode: the wait goes on and completes.
        let q = queue(Reaper::Caller);
        ctl.eq_hold(true);
        let op = q.write_at(&file, pattern(2, 8), 8).unwrap();
        ctl.eq_hold(false);
        ctl.eq_release(0);
        ctl.set_fail("daos_eq_poll", -1003, 0, 1);
        done(op).0.unwrap();
        let s = q.stats();
        assert_eq!(s.poll_errors, 1);
        assert_eq!(s.event_test_errors, 0);
        q.close(T5).unwrap();
        // A failed test at submit of an event that was never launched: no
        // poll returns it, so only the repeated test finds it.
        let q = queue(Reaper::Caller);
        ctl.eq_unlaunched("dfs_write", 5);
        ctl.set_fail("daos_event_test", -1003, 0, 1);
        match done(q.write_at(&file, pattern(3, 8), 16).unwrap()).0 {
            Err(Error::Dfs { op, errno, .. }) => {
                assert_eq!(op, "dfs_write");
                assert_eq!(errno, 5);
            }
            other => panic!("{other:?}"),
        }
        let s = q.stats();
        assert_eq!(s.event_test_errors, 1);
        assert_eq!(s.claimed_at_submit, 0);
        q.close(T5).unwrap();
        assert_eq!(ctl.live_events(), 0);
        dfs.close(T).unwrap();
    }

    /// 4 threads submit writes while tests at submit fail: only the thread
    /// that owns the poll repeats a failed test, never another submitter.
    pub(crate) fn eq_only_the_poller_repeats_a_failed_test() {
        let (ctl, dfs) = setup();
        ctl.eq_mode(2);
        ctl.eq_delay(1);
        let failures = 32;
        ctl.set_fail("daos_event_test", -1003, 0, failures);
        let q = queue(Reaper::Thread);
        let file = std::sync::Arc::new(dfs.create("/repeat").unwrap());
        let threads = 4;
        let each = 32;
        let mut hs = Vec::new();
        for t in 0..threads {
            let q = q.clone();
            let file = std::sync::Arc::clone(&file);
            hs.push(thread::spawn(move || {
                let ops: Vec<_> = (0..each)
                    .map(|k| {
                        let i = (t * each + k) as u64;
                        q.write_at(&file, pattern(i, 8), i * 8).unwrap()
                    })
                    .collect();
                for op in ops {
                    done(op).0.unwrap();
                }
            }));
        }
        for h in hs {
            h.join().unwrap();
        }
        let s = q.stats();
        assert_eq!(s.completed, (threads * each) as u64);
        assert_eq!(s.event_test_errors, u64::from(failures));
        assert_eq!(ctl.eq_foreign_tests(), 0);
        q.close(T5).unwrap();
        ctl.eq_mode(0);
        assert_eq!(ctl.live_events(), 0);
        dfs.close(T).unwrap();
    }

    pub(crate) fn eq_stuck_event_keeps_its_queue_through_the_library() {
        let (ctl, dfs) = setup();
        let file = dfs.create("/stuck").unwrap();
        let q = queue(Reaper::Caller);
        let destroys = ctl.calls("daos_eq_destroy");
        ctl.set_fail("daos_event_fini", -1012, 0, 1);
        match q.write_at(&file, pattern(1, 8), 0).unwrap().wait(T5) {
            Waited::Lost(Error::Daos { op, .. }) => assert_eq!(op, "daos_event_fini"),
            other => panic!("{other:?}"),
        }
        assert_eq!(q.stats().stuck, 1);
        assert!(matches!(q.close(Duration::ZERO), Err(Error::Busy { .. })));
        assert_eq!(ctl.calls("daos_eq_destroy"), destroys);
        assert_eq!(ctl.live_events(), 1);
    }

    pub(crate) fn eq_never_launched_with_a_failed_fini() {
        let (ctl, dfs) = setup();
        let file = dfs.create("/never").unwrap();
        let destroys = ctl.calls("daos_eq_destroy");
        // Only the call fails: the submit gives the buffer back.
        let q = queue(Reaper::Caller);
        ctl.set_fail("dfs_write", 5, 0, 1);
        match q.write_at(&file, pattern(1, 8), 0) {
            Err(r) => {
                assert_eq!(r.buf, pattern(1, 8));
                assert!(
                    matches!(r.error, Error::Dfs { errno: 5, .. }),
                    "{:?}",
                    r.error
                );
            }
            Ok(op) => panic!("{op:?}"),
        }
        assert_eq!(ctl.live_events(), 0);
        q.close(T5).unwrap();
        // The call and the fini fail: the event keeps the block, and the
        // operation is accepted and lost.
        let q = queue(Reaper::Caller);
        ctl.set_fail("dfs_write", 5, 0, 1);
        ctl.set_fail("daos_event_fini", -1012, 0, 1);
        let op = q.write_at(&file, pattern(2, 8), 0).unwrap();
        match op.wait(T5) {
            Waited::Lost(Error::Daos { op, .. }) => assert_eq!(op, "daos_event_fini"),
            other => panic!("{other:?}"),
        }
        assert_eq!(q.stats().stuck, 1);
        assert_eq!(ctl.live_events(), 1);
        assert!(matches!(q.close(Duration::ZERO), Err(Error::Busy { .. })));
        assert_eq!(ctl.calls("daos_eq_destroy"), destroys + 1);
    }

    pub(crate) fn eq_shutdown_through_the_library() {
        let (ctl, dfs) = setup();
        let file = dfs.create("/down").unwrap();
        let q = queue(Reaper::Thread);
        done(q.write_at(&file, pattern(1, 8), 0).unwrap())
            .0
            .unwrap();
        let report = daos::shutdown(T5);
        assert_eq!(report.remaining.queues, 1, "{report:?}");
        match q.write_at(&file, vec![0u8; 8], 0) {
            Err(r) => assert!(matches!(r.error, Error::ShuttingDown), "{:?}", r.error),
            Ok(op) => panic!("{op:?}"),
        }
        assert!(matches!(
            Eq::new(&EqOptions::new()),
            Err(Error::ShuttingDown)
        ));
        q.close(T5).unwrap();
        assert_eq!(ctl.eq_open(), 0);
        drop(file);
        drop(dfs);
    }

    /// The case that proves the other cases run under the checker named by
    /// `RUST_DAOS_CASE_WRAPPER`: it reads freed memory and returns as if
    /// nothing happened. The runner counts it as passed only when its child
    /// ended with `RUST_DAOS_CASE_WRAPPER_STATUS`.
    pub(crate) fn eq_checker_reports_a_read_after_free() {
        if case_wrapper().is_empty() {
            skip("runs only under RUST_DAOS_CASE_WRAPPER");
        }
        init_mock(MockVariant::Full);
        let ctl = MockCtl::open(MockVariant::Full);
        println!("read after free: {}", ctl.read_after_free());
    }

    pub(crate) fn fork_child_refuses_queues() {
        let (ctl, dfs) = setup();
        let file = dfs.create("/forked").unwrap();
        let q = queue(Reaper::Caller);
        ctl.eq_hold(true);
        let op = q.write_at(&file, pattern(1, 8), 0).unwrap();
        let names = [
            "daos_eq_create",
            "daos_eq_destroy",
            "daos_eq_poll",
            "daos_eq_query",
            "daos_event_init",
            "daos_event_fini",
            "daos_event_test",
            "dfs_write",
            "dfs_release",
        ];
        let at_fork: Vec<u64> = names.iter().map(|n| ctl.calls(n)).collect();
        let events = ctl.live_events();
        // The child takes these out and drops them; the parent keeps its own.
        let mut slots = Some((op, q.clone(), dfs.open("/forked").unwrap()));
        let code = fork_and_wait(|| {
            let (op, q2, f2) = slots.take().unwrap();
            let mut ok = true;
            match q2.write_at(&f2, pattern(2, 8), 8) {
                Err(r) => {
                    ok &= matches!(r.error, Error::Forked { .. });
                    ok &= r.buf == pattern(2, 8);
                }
                Ok(_) => ok = false,
            }
            ok &= matches!(q2.poll(Duration::ZERO), Err(Error::Forked { .. }));
            ok &= matches!(q2.close(Duration::ZERO), Err(Error::Forked { .. }));
            drop(op);
            drop(q2);
            drop(f2);
            let after: Vec<u64> = names.iter().map(|n| ctl.calls(n)).collect();
            ok &= after == at_fork;
            ok &= ctl.live_events() == events;
            if ok {
                0
            } else {
                1
            }
        });
        assert_eq!(code, 0, "child checks failed");
        let (op, q2, f2) = slots.take().unwrap();
        ctl.eq_hold(false);
        ctl.eq_release(0);
        done(op).0.unwrap();
        drop(q2);
        f2.close().unwrap();
        q.close(T5).unwrap();
        assert_eq!(ctl.live_events(), 0);
        file.close().unwrap();
        dfs.close(T).unwrap();
    }
}

fn main() {
    if ends::returns_from_main() {
        return ends::helper_exit_in_calls();
    }
    let cases = [
        case("close_all_then_connect_again", close_all_then_connect_again),
        case(
            "connect_is_refused_while_close_all_runs",
            connect_is_refused_while_close_all_runs,
        ),
        case(
            "shutdown_refuses_new_connects",
            shutdown_refuses_new_connects,
        ),
        case(
            "close_all_before_init_and_in_a_child",
            close_all_before_init_and_in_a_child,
        ),
        case(
            "child_of_a_parent_that_only_loaded_the_library",
            child_of_a_parent_that_only_loaded_the_library,
        ),
        case("stats_before_init_are_zero", stats_before_init_are_zero),
        case("libdaos_walk_and_close_order", libdaos_walk_and_close_order),
        Case {
            name: "a_long_directory_is_removed_in_one_pass",
            run: a_long_directory_is_removed_in_one_pass,
            env: &[("DFS_USE_DTX", None)],
        },
        case(
            "record_extent_of_a_byte_akey_through_the_library",
            record_extent_of_a_byte_akey_through_the_library,
        ),
        case(
            "the_other_kind_of_value_through_the_library",
            the_other_kind_of_value_through_the_library,
        ),
        case(
            "a_new_container_has_no_old_keys",
            a_new_container_has_no_old_keys,
        ),
        case(
            "a_mount_during_a_forced_destroy",
            a_mount_during_a_forced_destroy,
        ),
        case(
            "conditional_punch_through_the_library",
            conditional_punch_through_the_library,
        ),
        case(
            "committed_reads_through_the_library",
            committed_reads_through_the_library,
        ),
        case(
            "array_of_16_kib_through_the_library",
            array_of_16_kib_through_the_library,
        ),
        case(
            "partial_transfer_through_the_library",
            partial_transfer_through_the_library,
        ),
        case(
            "nothing_found_through_the_library",
            nothing_found_through_the_library,
        ),
        case("libdaos_lazy_missing_group", libdaos_lazy_missing_group),
        case("libdaos_key2big_rules", libdaos_key2big_rules),
        case("listing_memory_of_the_c_mock", listing_memory_of_the_c_mock),
        case(
            "a_listing_goes_on_when_its_last_key_is_removed",
            a_listing_goes_on_when_its_last_key_is_removed,
        ),
        case(
            "ec_listing_drains_through_the_loaded_library",
            ec_listing_drains_through_the_loaded_library,
        ),
        case(
            "ec_directory_listing_drains_through_the_loaded_library",
            ec_directory_listing_drains_through_the_loaded_library,
        ),
        case("ec_listing_offered_by_line", ec_listing_offered_by_line),
        case("helper_ec_listing_line", helper_ec_listing_line),
        case("libdaos_tx_restart_loop", libdaos_tx_restart_loop),
        case(
            "libdaos_writes_after_a_pool_map_change",
            libdaos_writes_after_a_pool_map_change,
        ),
        case(
            "libdaos_looks_at_the_pool_map_in_a_commit",
            libdaos_looks_at_the_pool_map_in_a_commit,
        ),
        case("libdaos_tx_state_rules", libdaos_tx_state_rules),
        case("libdaos_last_close_no_reinit", libdaos_last_close_no_reinit),
        case("absent_library", absent_library),
        case("missing_symbol", missing_symbol),
        case(
            "library_info_through_dependency",
            library_info_through_dependency,
        ),
        case("no_reinit_variant", no_reinit_variant),
        Case {
            name: "init_order_idempotence_and_report",
            run: init_order_idempotence_and_report,
            env: &[("CRT_MRC_ENABLE", None), ("FI_MR_CACHE_MAX_COUNT", None)],
        },
        Case {
            name: "init_report_quiet_when_launcher_disables_mr_cache",
            run: init_report_quiet_when_launcher_disables_mr_cache,
            env: &[
                ("CRT_MRC_ENABLE", Some("0")),
                ("FI_MR_CACHE_MAX_COUNT", Some("0")),
            ],
        },
        Case {
            name: "init_report_warns_for_nonzero_value",
            run: init_report_warns_for_nonzero_value,
            env: &[("CRT_MRC_ENABLE", Some("1"))],
        },
        Case {
            name: "mr_cache_state_requested_disabled",
            run: mr_cache_state_requested_disabled,
            env: &[
                ("CRT_MRC_ENABLE", Some("0")),
                ("FI_MR_CACHE_MAX_COUNT", None),
                ("UCX_RCACHE_ENABLE", None),
            ],
        },
        Case {
            name: "mr_cache_state_requested_enabled",
            run: mr_cache_state_requested_enabled,
            env: &[
                ("CRT_MRC_ENABLE", Some("1")),
                ("FI_MR_CACHE_MAX_COUNT", None),
                ("UCX_RCACHE_ENABLE", None),
            ],
        },
        Case {
            name: "mr_cache_state_requested_enabled_by_a_negative_value",
            run: mr_cache_state_requested_enabled,
            env: &[
                ("CRT_MRC_ENABLE", Some("-1")),
                ("FI_MR_CACHE_MAX_COUNT", None),
                ("UCX_RCACHE_ENABLE", None),
            ],
        },
        Case {
            name: "mr_cache_state_unknown",
            run: mr_cache_state_unknown,
            env: &[
                ("CRT_MRC_ENABLE", None),
                ("FI_MR_CACHE_MAX_COUNT", None),
                ("UCX_RCACHE_ENABLE", None),
            ],
        },
        Case {
            name: "mr_cache_state_unknown_for_a_hex_value",
            run: mr_cache_state_unknown,
            env: &[
                ("CRT_MRC_ENABLE", Some("0x0")),
                ("FI_MR_CACHE_MAX_COUNT", None),
                ("UCX_RCACHE_ENABLE", None),
            ],
        },
        Case {
            name: "mr_cache_state_unknown_for_minus_zero",
            run: mr_cache_state_unknown,
            env: &[
                ("CRT_MRC_ENABLE", Some("-0")),
                ("FI_MR_CACHE_MAX_COUNT", None),
                ("UCX_RCACHE_ENABLE", None),
            ],
        },
        Case {
            name: "strict_refusal_loads_no_library",
            run: strict_refusal_loads_no_library,
            env: &[
                ("CRT_MRC_ENABLE", None),
                ("FI_MR_CACHE_MAX_COUNT", None),
                ("UCX_RCACHE_ENABLE", None),
            ],
        },
        Case {
            name: "strict_mr_cache_accepts_a_disabled_request",
            run: strict_mr_cache_accepts_a_disabled_request,
            env: &[("CRT_MRC_ENABLE", Some("0"))],
        },
        Case {
            name: "plain_then_strict_with_a_qualifying_report",
            run: plain_then_strict_with_a_qualifying_report,
            env: &[("CRT_MRC_ENABLE", Some("0"))],
        },
        Case {
            name: "strict_refuses_a_server_supplied_zero",
            run: strict_refuses_a_server_supplied_zero,
            env: &[
                ("CRT_MRC_ENABLE", None),
                ("FI_MR_CACHE_MAX_COUNT", None),
                ("UCX_RCACHE_ENABLE", None),
            ],
        },
        Case {
            name: "server_supplied_value_with_leading_zeros",
            run: server_supplied_value_with_leading_zeros,
            env: &[
                ("CRT_MRC_ENABLE", None),
                ("FI_MR_CACHE_MAX_COUNT", None),
                ("UCX_RCACHE_ENABLE", None),
            ],
        },
        Case {
            name: "server_value_does_not_replace_a_launcher_value",
            run: server_value_does_not_replace_a_launcher_value,
            env: &[
                ("CRT_MRC_ENABLE", Some("1")),
                ("FI_MR_CACHE_MAX_COUNT", None),
                ("UCX_RCACHE_ENABLE", None),
            ],
        },
        Case {
            name: "strict_accepts_after_an_earlier_foreign_init",
            run: strict_accepts_after_an_earlier_foreign_init,
            env: &[
                ("CRT_MRC_ENABLE", None),
                ("FI_MR_CACHE_MAX_COUNT", None),
                ("UCX_RCACHE_ENABLE", None),
            ],
        },
        case(
            "daos_init_failure_is_retryable",
            daos_init_failure_is_retryable,
        ),
        case("dfs_init_failure_is_fatal", dfs_init_failure_is_fatal),
        case(
            "io_close_reconnect_never_finalises",
            io_close_reconnect_never_finalises,
        ),
        case("errno_injection", errno_injection),
        case(
            "error_classes_through_the_c_mock",
            error_classes_through_the_c_mock,
        ),
        case("mount_enoent_retry", mount_enoent_retry),
        case("plain_names_variant", plain_names_variant),
        Case {
            name: "optional_functions_are_resolved_one_by_one",
            run: optional_functions_are_resolved_one_by_one,
            env: &[("DFS_USE_DTX", None)],
        },
        Case {
            name: "mount_modes_through_the_library",
            run: mount_modes_through_the_library,
            env: &[("DFS_USE_DTX", None)],
        },
        Case {
            name: "mount_flags_reach_libdfs",
            run: mount_flags_reach_libdfs,
            env: &[("DFS_USE_DTX", None)],
        },
        case(
            "line_follows_the_library_markers",
            line_follows_the_library_markers,
        ),
        case("helper_line_marker", helper_line_marker),
        Case {
            name: "structures_cross_the_library_as_c_lays_them_out",
            run: structures_cross_the_library_as_c_lays_them_out,
            env: &[("DFS_USE_DTX", None)],
        },
        case(
            "read_dir_plus_ends_after_a_failed_batch",
            read_dir_plus_ends_after_a_failed_batch,
        ),
        Case {
            name: "moves_through_the_library",
            run: moves_through_the_library,
            env: &[("DFS_USE_DTX", None)],
        },
        case("registry_rules", registry_rules),
        case("last_close_no_reinit", last_close_no_reinit),
        case(
            "mock_detects_fini_then_reinit",
            mock_detects_fini_then_reinit,
        ),
        case(
            "fork_child_is_refused_and_drop_is_silent",
            fork_child_is_refused_and_drop_is_silent,
        ),
        case(
            "fork_child_does_not_hang_on_parent_locks",
            fork_child_does_not_hang_on_parent_locks,
        ),
        case("fork_before_init_is_fine", fork_before_init_is_fine),
        case("fork_during_daos_init", fork_during_daos_init),
        case("fork_during_library_load", fork_during_library_load),
        case(
            "fork_after_probe_child_initialises",
            fork_after_probe_child_initialises,
        ),
        case(
            "fork_after_retryable_init_failure_child_initialises",
            fork_after_retryable_init_failure_child_initialises,
        ),
        case("threads_on_one_file", threads_on_one_file),
        case(
            "init_state_walks_through_init",
            init_state_walks_through_init,
        ),
        case(
            "init_state_after_retryable_failure",
            init_state_after_retryable_failure,
        ),
        case(
            "init_state_after_fatal_failure",
            init_state_after_fatal_failure,
        ),
        case(
            "fork_child_of_a_ready_parent_keeps_observers",
            fork_child_of_a_ready_parent_keeps_observers,
        ),
    ];
    let mut cases = Vec::from(cases);
    #[cfg(feature = "eq")]
    cases.extend([
        case(
            "queue_functions_are_optional_at_load",
            queue_functions_are_optional_at_load,
        ),
        case(
            "eq_file_io_through_the_library",
            queues::eq_file_io_through_the_library,
        ),
        case("eq_completion_modes", queues::eq_completion_modes),
        case(
            "eq_array_io_through_the_library",
            queues::eq_array_io_through_the_library,
        ),
        case(
            "eq_kv_io_through_the_library",
            queues::eq_kv_io_through_the_library,
        ),
        case(
            "eq_single_value_io_through_the_library",
            queues::eq_single_value_io_through_the_library,
        ),
        case(
            "eq_closed_handle_through_the_library",
            queues::eq_closed_handle_through_the_library,
        ),
        case(
            "eq_progress_by_a_test_of_another_event",
            queues::eq_progress_by_a_test_of_another_event,
        ),
        case(
            "eq_buffer_is_read_at_completion",
            queues::eq_buffer_is_read_at_completion,
        ),
        case(
            "eq_unlaunched_event_is_claimed",
            queues::eq_unlaunched_event_is_claimed,
        ),
        case(
            "eq_table_and_library_agree",
            queues::eq_table_and_library_agree,
        ),
        case(
            "eq_close_and_destroy_rules",
            queues::eq_close_and_destroy_rules,
        ),
        case(
            "eq_submit_beside_a_blocking_poll_on_the_mock",
            queues::eq_submit_beside_a_blocking_poll_on_the_mock,
        ),
        case(
            "eq_overlap_count_matches_the_mock",
            queues::eq_overlap_count_matches_the_mock,
        ),
        case(
            "eq_failed_test_and_failed_poll",
            queues::eq_failed_test_and_failed_poll,
        ),
        case(
            "eq_only_the_poller_repeats_a_failed_test",
            queues::eq_only_the_poller_repeats_a_failed_test,
        ),
        case(
            "eq_stuck_event_keeps_its_queue_through_the_library",
            queues::eq_stuck_event_keeps_its_queue_through_the_library,
        ),
        case(
            "eq_never_launched_with_a_failed_fini",
            queues::eq_never_launched_with_a_failed_fini,
        ),
        case(
            "eq_shutdown_through_the_library",
            queues::eq_shutdown_through_the_library,
        ),
        case(
            "eq_checker_reports_a_read_after_free",
            queues::eq_checker_reports_a_read_after_free,
        ),
        case(
            "fork_child_refuses_queues",
            queues::fork_child_refuses_queues,
        ),
    ]);
    cases.extend([
        case("exit_waits_for_calls", ends::exit_waits_for_calls),
        case(
            "exit_does_not_wait_for_ever",
            ends::exit_does_not_wait_for_ever,
        ),
        case(
            "later_functions_can_use_and_close",
            ends::later_functions_can_use_and_close,
        ),
        case(
            "exit_of_a_fork_child_is_immediate",
            ends::exit_of_a_fork_child_is_immediate,
        ),
        case("helper_exit_in_calls", ends::helper_exit_in_calls),
        case(
            "helper_exit_beside_a_stuck_call",
            ends::helper_exit_beside_a_stuck_call,
        ),
        case(
            "helper_close_after_the_wait",
            ends::helper_close_after_the_wait,
        ),
        case(
            "helper_exit_in_a_fork_child",
            ends::helper_exit_in_a_fork_child,
        ),
    ]);
    #[cfg(feature = "eq")]
    cases.extend([
        case("exit_waits_for_queues", ends::exit_waits_for_queues),
        case("exit_polls_the_queues", ends::exit_polls_the_queues),
        case(
            "helper_exit_beside_a_slow_submit",
            ends::helper_exit_beside_a_slow_submit,
        ),
        case(
            "helper_exit_with_a_submitting_waker",
            ends::helper_exit_with_a_submitting_waker,
        ),
        case(
            "later_functions_can_close_a_queue",
            ends::later_functions_can_close_a_queue,
        ),
        case(
            "later_functions_can_start_threads",
            ends::later_functions_can_start_threads,
        ),
        case(
            "helper_start_threads_at_the_end",
            ends::helper_start_threads_at_the_end,
        ),
        case(
            "later_functions_can_wait_for_tasks",
            ends::later_functions_can_wait_for_tasks,
        ),
        case("helper_await_at_the_end", ends::helper_await_at_the_end),
        case(
            "helper_close_queue_after_the_wait",
            ends::helper_close_queue_after_the_wait,
        ),
        case(
            "helper_exit_with_operations",
            ends::helper_exit_with_operations,
        ),
        case(
            "helper_exit_while_submitting",
            ends::helper_exit_while_submitting,
        ),
    ]);
    #[cfg(target_os = "linux")]
    cases.push(case(
        "network_plugins_stay_loaded",
        network_plugins_stay_loaded,
    ));
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    cases.extend([
        case(
            "raw_clone_child_is_refused_after_init",
            raw_clone_child_is_refused_after_init,
        ),
        case(
            "fork_child_with_equal_pid_is_refused",
            fork_child_with_equal_pid_is_refused,
        ),
    ]);
    run_main(&cases, prepare_mocks);
}
