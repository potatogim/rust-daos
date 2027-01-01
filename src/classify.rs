// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Error classes and scopes.
//!
//! The class tables are generated from `abi/error-classes.txt` into
//! `src/class_table.rs` by `tools/gen-error-classes.sh`; the reasons for the
//! classes that differ from DAOS's own errno are written beside the codes in
//! that list.

use crate::class_table::{errno_class, DER_CLASS};
use crate::error::{DerCode, Error};

/// What kind of failure an [`Error`] is, independent of the DAOS release that
/// produced it.
///
/// An [`Error::Daos`] is classified by its DER code, an [`Error::Dfs`] by the
/// errno libdfs returned. DFS merges several DER codes into one errno, so the
/// class of a DFS error is the cautious one: `EINVAL` is `InvalidInput` (see
/// [`Error::may_be_stale_handle`]), `EIO` and `ENOMEM` are `Other`, `EPERM` is
/// `PermissionDenied`. One known difference between DAOS lines:
/// `DER_INPROGRESS` reaches DFS callers as `EIO` on 2.6 (`Other`) and as
/// `EINPROGRESS` on 2.8 (`TryAgain`).
///
/// Classification itself retries nothing. [`Container::transaction`] restarts
/// and reruns its closure on `DER_TX_RESTART`; every other repeat is left
/// to the caller.
///
/// [`Container::transaction`]: crate::Container::transaction
///
/// ```
/// assert_eq!(daos::Error::Closed.class(), daos::ErrorClass::Closed);
/// assert_eq!(
///     daos::Error::InvalidArgument("x").class(),
///     daos::ErrorClass::InvalidInput
/// );
/// assert!(!daos::Error::NotInitialized.is_transient());
/// ```
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorClass {
    /// The item, object, container or pool does not exist.
    NotFound,
    /// The item to create exists already.
    AlreadyExists,
    /// The caller may not do this. From DFS, `EPERM` also covers a container
    /// that is being destroyed on DAOS 2.8.
    PermissionDenied,
    /// An argument, path, key or size was rejected.
    InvalidInput,
    /// The pool or a quota has no room left.
    NoSpace,
    /// The call did not complete in time.
    TimedOut,
    /// A peer could not be reached or was not the right one (network, service
    /// membership, agent).
    Unreachable,
    /// Exactly the errors for which [`Error::is_busy`] is true.
    Busy,
    /// DAOS asked for the call to be made again (`DER_AGAIN`,
    /// `DER_INPROGRESS`, `EAGAIN`, `EINPROGRESS`).
    TryAgain,
    /// The transaction must be restarted before any further call on it; not
    /// transient. The restart is signalled once, by the call that got the
    /// code; a later call on the same transaction is refused with
    /// [`Error::InvalidArgument`], which is `InvalidInput`.
    TxRestart,
    /// `DER_NO_HDL`. Reachable only from a libdaos call, because DFS reports
    /// it as `EINVAL`.
    StaleHandle,
    /// `DER_CSUM`, `DER_DATA_LOSS`. Reachable only from a libdaos call, DFS
    /// reports both as `EIO`.
    DataIntegrity,
    /// Not offered by the library or by this crate: `DER_NOSYS`,
    /// `DER_NOTSUPPORTED`, `ENOTSUP` and `ENOSYS` from DFS, and the crate's
    /// own [`Error::Unsupported`], [`Error::MissingSymbol`] and
    /// [`Error::UnsupportedPlatform`].
    Unsupported,
    /// The operation was cancelled or interrupted.
    Interrupted,
    /// [`Error::Closed`].
    Closed,
    /// [`Error::Forked`].
    Forked,
    /// [`Error::NotInitialized`].
    NotInitialized,
    /// Raised by this crate about this process's own setup or data and not
    /// described by another class.
    Local,
    /// No class applies. Includes `EIO`, which DFS uses for many unrelated DER
    /// codes.
    Other,
}

/// Which layer the failing call belongs to.
///
/// The layer of the call that failed, taken from the name in the error. It is
/// where the error was reported, nothing more, and does not show that the
/// library was called.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorScope {
    /// Library load, `init`, the process state, and event queues and
    /// events (`daos_eq_*`, `daos_event_*`).
    Runtime,
    /// A pool call (`daos_pool_*`).
    Pool,
    /// A container call (`daos_cont_*`, `dfs_cont_create*`) or the object ID
    /// generation of a container (`daos_obj_generate_oid`).
    Container,
    /// Mounting or unmounting DFS (`dfs_mount`, `dfs_umount`), and asking
    /// a mount for its attributes (`dfs_query`).
    Mount,
    /// Any other DFS call: files and directories.
    Entry,
    /// An object, key-value or array call (`daos_obj_*`, `daos_kv_*`,
    /// `daos_array_*`), also when it runs in a transaction.
    Object,
    /// A transaction call of its own (`daos_tx_*`), such as the commit.
    Transaction,
    /// Refused or failed in this crate; no DAOS call is named.
    Local,
}

/// Scope of a C function name.
pub(crate) fn op_scope(op: &str) -> ErrorScope {
    if op == "daos_init"
        || op == "dfs_init"
        || op.starts_with("daos_eq_")
        || op.starts_with("daos_event_")
    {
        ErrorScope::Runtime
    } else if op == "daos_obj_generate_oid"
        || op.starts_with("daos_cont_")
        || op.starts_with("dfs_cont_")
    {
        ErrorScope::Container
    } else if op.starts_with("daos_pool_") {
        ErrorScope::Pool
    } else if op == "dfs_connect" || op == "dfs_mount" || op == "dfs_umount" || op == "dfs_query" {
        ErrorScope::Mount
    } else if op.starts_with("dfs_") {
        ErrorScope::Entry
    } else if op.starts_with("daos_obj_")
        || op.starts_with("daos_kv_")
        || op.starts_with("daos_array_")
    {
        ErrorScope::Object
    } else if op.starts_with("daos_tx_") {
        ErrorScope::Transaction
    } else {
        // Also daos_prop_alloc, a local allocation.
        ErrorScope::Local
    }
}

/// Class of a raw DER code; `Other` for a value not in the table.
pub(crate) fn der_class(code: DerCode) -> ErrorClass {
    DER_CLASS
        .iter()
        .find(|e| e.0 == code)
        .map_or(ErrorClass::Other, |e| e.1)
}

impl Error {
    /// The class of this error.
    ///
    /// The older predicates ([`is_not_found`](Error::is_not_found) and the
    /// others) are separate and answer as they always did. Where they and the
    /// class differ:
    ///
    /// - a raw `DER_CONT_NONEXIST` is `NotFound` while `is_not_found()` is
    ///   false, because DAOS maps it to `EIO`;
    /// - a raw `DER_METRIC_NOT_FOUND` is `NotFound` while `is_not_found()` is
    ///   false, for the same reason;
    /// - a raw `DER_SHMEM_PERMS` is `PermissionDenied` while
    ///   `is_permission_denied()` is false, because DAOS maps it to `EIO`;
    /// - a raw `DER_CONT_DESTROYING` is `Other` while `is_permission_denied()`
    ///   is true: servers return it for a container being destroyed before
    ///   they look at the caller's rights;
    /// - a DFS `ERESTART` is `TxRestart` while `is_tx_restart()` is false,
    ///   because that predicate looks at DER codes only.
    pub fn class(&self) -> ErrorClass {
        match self {
            Error::Daos { code, .. } => der_class(*code),
            Error::Dfs { errno, .. } => errno_class(*errno),
            Error::LibraryNotFound { .. }
            | Error::AlreadyInitialized
            | Error::Conflict { .. }
            | Error::ShortRead { .. }
            | Error::NotUtf8 { .. } => ErrorClass::Local,
            Error::MissingSymbol { .. }
            | Error::UnsupportedPlatform
            | Error::Unsupported { .. } => ErrorClass::Unsupported,
            Error::InvalidPath { .. }
            | Error::InvalidArgument(_)
            | Error::BufferTooSmall { .. } => ErrorClass::InvalidInput,
            Error::Forked { .. } => ErrorClass::Forked,
            Error::Closed | Error::ShuttingDown => ErrorClass::Closed,
            Error::Busy { .. } => ErrorClass::Busy,
            Error::NotInitialized => ErrorClass::NotInitialized,
            Error::TimedOut { .. } => ErrorClass::TimedOut,
            Error::Unconfirmed { .. } => ErrorClass::Other,
            Error::QueueFull { .. } => ErrorClass::TryAgain,
        }
    }

    /// The class is [`ErrorClass::TimedOut`].
    pub fn is_timed_out(&self) -> bool {
        self.class() == ErrorClass::TimedOut
    }

    /// The class is [`ErrorClass::NoSpace`].
    pub fn is_no_space(&self) -> bool {
        self.class() == ErrorClass::NoSpace
    }

    /// The same call may succeed later without any change by the caller: the
    /// class is `TimedOut`, `Unreachable`, `Busy`, `TryAgain` or
    /// `Interrupted`.
    ///
    /// Says nothing about whether repeating the call is safe (a write that
    /// timed out may have been applied). `TxRestart` is not transient: see
    /// [`is_tx_restart`](Error::is_tx_restart).
    ///
    /// ```no_run
    /// # fn main() -> Result<(), daos::Error> {
    /// # let dfs = daos::Dfs::connect("tank", "data")?;
    /// let mut attempts = 0;
    /// let bytes = loop {
    ///     match dfs.read("/train/sample.bin") {
    ///         Ok(bytes) => break bytes,
    ///         Err(e) if e.is_transient() && attempts < 5 => {
    ///             attempts += 1;
    ///             std::thread::sleep(std::time::Duration::from_millis(100 << attempts));
    ///         }
    ///         Err(e) => return Err(e),
    ///     }
    /// };
    /// # let _ = bytes;
    /// # Ok(()) }
    /// ```
    pub fn is_transient(&self) -> bool {
        matches!(
            self.class(),
            ErrorClass::TimedOut
                | ErrorClass::Unreachable
                | ErrorClass::Busy
                | ErrorClass::TryAgain
                | ErrorClass::Interrupted
        )
    }

    /// The layer of the call that failed.
    ///
    /// An `Object` or `Entry` scope does not show that the container or the
    /// pool still exists: a call on a key of a destroyed container fails in
    /// the object layer. Do not treat "not found" from a key, object or file
    /// call as proof that only that item is missing, for example before
    /// reporting a delete as done. A connect reports the step that failed:
    /// `daos_pool_connect` is `Pool`, `daos_cont_open` is `Container`,
    /// `dfs_mount` is `Mount`.
    pub fn scope(&self) -> ErrorScope {
        match self {
            Error::Daos { op, .. }
            | Error::Dfs { op, .. }
            | Error::BufferTooSmall { op, .. }
            | Error::TimedOut { op }
            | Error::Unconfirmed { op } => op_scope(op),
            Error::ShortRead { .. } => ErrorScope::Entry,
            Error::LibraryNotFound { .. }
            | Error::MissingSymbol { .. }
            | Error::UnsupportedPlatform
            | Error::NotInitialized
            | Error::AlreadyInitialized
            | Error::Conflict { .. }
            | Error::Forked { .. } => ErrorScope::Runtime,
            Error::InvalidPath { .. }
            | Error::InvalidArgument(_)
            | Error::NotUtf8 { .. }
            | Error::Unsupported { .. }
            | Error::Closed
            | Error::ShuttingDown
            | Error::Busy { .. }
            | Error::QueueFull { .. } => ErrorScope::Local,
        }
    }

    /// The resource the DER code itself names as missing, when it names one:
    /// `Some(ErrorScope::Container)` for `DER_CONT_NONEXIST`. `None` does not
    /// mean the resource exists.
    pub fn missing_resource(&self) -> Option<ErrorScope> {
        match self {
            Error::Daos { code, .. } if *code == DerCode::CONT_NONEXIST => {
                Some(ErrorScope::Container)
            }
            _ => None,
        }
    }

    /// `DER_NO_HDL`, or `EINVAL` from DFS, which is what DFS turns
    /// `DER_NO_HDL` into, together with five other codes. The errno alone
    /// cannot tell.
    ///
    /// A `DER_NO_HDL` from an object, key-value or array call can also mean
    /// that only that object handle is unknown; it does not prove that the
    /// container or pool connection is gone.
    pub fn may_be_stale_handle(&self) -> bool {
        self.class() == ErrorClass::StaleHandle
            || matches!(self, Error::Dfs { errno, .. } if *errno == libc::EINVAL)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::der_table::DER_TABLE;
    use crate::error::tests::{predicate_fixture, Subject};
    use crate::error::ERRNO_RESTART;
    use std::collections::{BTreeMap, BTreeSet, HashSet};

    const CLASS_LIST: &str = include_str!("../abi/error-classes.txt");

    fn class_by_name(name: &str) -> ErrorClass {
        use ErrorClass::*;
        let all = [
            NotFound,
            AlreadyExists,
            PermissionDenied,
            InvalidInput,
            NoSpace,
            TimedOut,
            Unreachable,
            Busy,
            TryAgain,
            TxRestart,
            StaleHandle,
            DataIntegrity,
            Unsupported,
            Interrupted,
            Closed,
            Forked,
            NotInitialized,
            Local,
            Other,
        ];
        *all.iter()
            .find(|c| format!("{c:?}") == name)
            .unwrap_or_else(|| panic!("{name} is not an ErrorClass"))
    }

    fn der(name: &str) -> DerCode {
        let e = DER_TABLE
            .iter()
            .find(|e| e.1 == name)
            .unwrap_or_else(|| panic!("{name} is not in the table"));
        DerCode(e.0)
    }

    fn raw(name: &str) -> ErrorClass {
        Error::daos("x", -der(name).value()).class()
    }

    fn dfs(errno: i32) -> Error {
        Error::dfs("x", errno, "/")
    }

    /// `(name, class)` of the der lines and `(name, value, class)` of the
    /// errno lines of `abi/error-classes.txt`.
    #[allow(clippy::type_complexity)]
    fn class_list() -> (Vec<(String, ErrorClass)>, Vec<(String, i32, ErrorClass)>) {
        let mut ders = Vec::new();
        let mut errnos = Vec::new();
        for (i, line) in CLASS_LIST.lines().enumerate() {
            if line.trim().is_empty() || line.starts_with('#') {
                continue;
            }
            let f: Vec<&str> = line.split_whitespace().collect();
            match (f[0], f.len()) {
                ("der", 3) => ders.push((f[1].to_string(), class_by_name(f[2]))),
                ("errno", 4) => {
                    errnos.push((f[1].to_string(), f[2].parse().unwrap(), class_by_name(f[3])))
                }
                _ => panic!("abi/error-classes.txt line {}: {line:?}", i + 1),
            }
        }
        (ders, errnos)
    }

    #[test]
    fn class_table_matches_the_class_list() {
        let (ders, errnos) = class_list();
        // DER_CLASS: same codes and order as DER_TABLE, no duplicate.
        assert_eq!(DER_CLASS.len(), DER_TABLE.len());
        let mut seen = HashSet::new();
        for (row, entry) in DER_CLASS.iter().zip(DER_TABLE) {
            assert_eq!(row.0.value(), entry.0, "order of {}", entry.1);
            assert!(seen.insert(row.0), "{} twice", entry.1);
        }
        // Each der line of the list, and nothing else.
        assert_eq!(ders.len(), DER_TABLE.len());
        let mut names = HashSet::new();
        for (name, class) in &ders {
            assert!(names.insert(name.clone()), "{name} listed twice");
            assert_eq!(der_class(der(name)), *class, "{name}");
        }
        for v in [0, 7777, i32::MAX] {
            assert_eq!(der_class(DerCode(v)), ErrorClass::Other, "{v}");
        }
        // Each errno line. Its number is the one recorded on Linux x86_64 and
        // is only compared with other recorded numbers; the classifier gets
        // the native constant of the name.
        let mut values = HashSet::new();
        let mut native = HashSet::new();
        for (name, value, class) in &errnos {
            assert!(values.insert(*value), "{name} listed twice");
            assert_ne!(*class, ErrorClass::Other, "{name}");
            assert_eq!(recorded_errno(name), Some(*value), "{name}");
            if let Some(n) = native_errno(name) {
                native.insert(n);
                assert_eq!(errno_class(n), *class, "{name}");
            } else {
                // Only ERESTART has no constant, and only outside Linux.
                assert!(
                    name == "ERESTART" && !cfg!(target_os = "linux"),
                    "{name} has no constant"
                );
            }
        }
        // Every other errno of this platform is Other.
        for n in 0..=4095 {
            if !native.contains(&n) {
                assert_eq!(errno_class(n), ErrorClass::Other, "errno {n}");
            }
        }
    }

    /// The errno numbers of the recorded files (`abi/error-classes.txt` and
    /// the `der2errno` fixtures), recorded on Linux x86_64.
    const RECORDED_ERRNOS: [(&str, i32); 27] = [
        ("EPERM", 1),
        ("ENOENT", 2),
        ("EINTR", 4),
        ("EIO", 5),
        ("E2BIG", 7),
        ("EAGAIN", 11),
        ("ENOMEM", 12),
        ("EACCES", 13),
        ("EBUSY", 16),
        ("EEXIST", 17),
        ("ENOTDIR", 20),
        ("EISDIR", 21),
        ("EINVAL", 22),
        ("ENOSPC", 28),
        ("ENAMETOOLONG", 36),
        ("ENOSYS", 38),
        ("EPROTO", 71),
        ("EOVERFLOW", 75),
        ("ERESTART", 85),
        ("ENOTSUP", 95),
        ("ETIMEDOUT", 110),
        ("EHOSTUNREACH", 113),
        ("EALREADY", 114),
        ("EINPROGRESS", 115),
        ("ESTALE", 116),
        ("EDQUOT", 122),
        ("ECANCELED", 125),
    ];

    fn recorded_errno(name: &str) -> Option<i32> {
        RECORDED_ERRNOS.iter().find(|r| r.0 == name).map(|r| r.1)
    }

    fn recorded_errno_name(value: i32) -> &'static str {
        RECORDED_ERRNOS
            .iter()
            .find(|r| r.1 == value)
            .map(|r| r.0)
            .unwrap_or_else(|| panic!("recorded errno {value} has no name"))
    }

    /// The constant of this platform for an errno name.
    fn native_errno(name: &str) -> Option<i32> {
        (0..=4095).find(|n| crate::error::errno_name(*n) == Some(name))
    }

    #[test]
    fn recorded_errnos_are_distinct_and_named() {
        let mut values = HashSet::new();
        let mut names = HashSet::new();
        for (name, value) in RECORDED_ERRNOS {
            assert!(values.insert(value), "{value} twice");
            assert!(names.insert(name), "{name} twice");
            if cfg!(target_os = "linux") {
                assert!(native_errno(name).is_some(), "{name}");
            }
        }
        // Where the native numbers are the recorded ones, they agree.
        if cfg!(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        )) {
            for (name, value) in RECORDED_ERRNOS {
                assert_eq!(native_errno(name), Some(value), "{name}");
            }
        }
    }

    #[test]
    fn der_class_counts() {
        use ErrorClass::*;
        let mut counts: BTreeMap<String, usize> = BTreeMap::new();
        for row in DER_CLASS {
            *counts.entry(format!("{:?}", row.1)).or_default() += 1;
        }
        let expected = [
            (NotFound, 4),
            (AlreadyExists, 1),
            (PermissionDenied, 4),
            (InvalidInput, 12),
            (NoSpace, 1),
            (TimedOut, 1),
            (Unreachable, 9),
            (Busy, 2),
            (TryAgain, 2),
            (TxRestart, 1),
            (StaleHandle, 1),
            (DataIntegrity, 2),
            (Unsupported, 2),
            (Interrupted, 2),
            (Other, 55),
        ];
        let expected: BTreeMap<String, usize> = expected
            .iter()
            .map(|(c, n)| (format!("{c:?}"), *n))
            .collect();
        assert_eq!(counts, expected);
        assert_eq!(expected.values().sum::<usize>(), 99);
    }

    #[test]
    fn pinned_classes_of_merged_groups() {
        use ErrorClass::*;
        // EPERM group.
        assert_eq!(raw("DER_NO_PERM"), PermissionDenied);
        assert_eq!(raw("DER_EP_RO"), PermissionDenied);
        assert_eq!(raw("DER_EP_OLD"), PermissionDenied);
        assert_eq!(raw("DER_CONT_DESTROYING"), Other);
        // EINVAL group.
        assert_eq!(raw("DER_INVAL"), InvalidInput);
        assert_eq!(raw("DER_NOTYPE"), InvalidInput);
        assert_eq!(raw("DER_NOSCHEMA"), InvalidInput);
        assert_eq!(raw("DER_IO_INVAL"), InvalidInput);
        assert_eq!(raw("DER_NO_HDL"), StaleHandle);
        assert_eq!(raw("DER_NOLOCAL"), Other);
        // EIO group.
        assert_eq!(raw("DER_NOSYS"), Unsupported);
        assert_eq!(raw("DER_NOTSUPPORTED"), Unsupported);
        assert_eq!(raw("DER_TRUNC"), InvalidInput);
        assert_eq!(raw("DER_EXCEEDS_PATH_LEN"), InvalidInput);
        assert_eq!(raw("DER_REC_SIZE"), InvalidInput);
        assert_eq!(raw("DER_OOG"), Unreachable);
        assert_eq!(raw("DER_HG"), Unreachable);
        assert_eq!(raw("DER_EXCLUDED"), Unreachable);
        assert_eq!(raw("DER_NOREPLY"), Unreachable);
        assert_eq!(raw("DER_NOTLEADER"), Unreachable);
        assert_eq!(raw("DER_NOTREPLICA"), Unreachable);
        assert_eq!(raw("DER_AGENT_COMM"), Unreachable);
        assert_eq!(raw("DER_NO_SERVICE"), Unreachable);
        assert_eq!(raw("DER_METRIC_NOT_FOUND"), NotFound);
        assert_eq!(raw("DER_CONT_NONEXIST"), NotFound);
        assert_eq!(raw("DER_SHMEM_PERMS"), PermissionDenied);
        assert_eq!(raw("DER_CSUM"), DataIntegrity);
        assert_eq!(raw("DER_DATA_LOSS"), DataIntegrity);
        assert_eq!(raw("DER_OP_CANCELED"), Interrupted);
        assert_eq!(raw("DER_INPROGRESS"), TryAgain);
        assert_eq!(raw("DER_IO"), Other);
        assert_eq!(raw("DER_TX_BUSY"), Other);
        assert_eq!(raw("DER_CHKPT_BUSY"), Other);
        assert_eq!(raw("DER_TX_UNCERTAIN"), Other);
        assert_eq!(raw("DER_MISC"), Other);
    }

    #[test]
    fn pinned_classes_of_direct_dfs_errnos() {
        use ErrorClass::*;
        assert_eq!(dfs(libc::ENOSYS).class(), Unsupported);
        assert_eq!(dfs(libc::EACCES).class(), PermissionDenied);
        assert_eq!(dfs(libc::EISDIR).class(), InvalidInput);
        assert_eq!(dfs(libc::ENAMETOOLONG).class(), InvalidInput);
        assert_eq!(dfs(libc::EDQUOT).class(), NoSpace);
        assert_eq!(dfs(libc::EINTR).class(), Interrupted);
        assert_eq!(dfs(libc::ENOTEMPTY).class(), Other);
        assert_eq!(dfs(libc::EXDEV).class(), Other);
        assert_eq!(dfs(libc::ENOMEM).class(), Other);
        assert_eq!(dfs(0).class(), Other);
    }

    /// `(name, errno)` of a saved `daos_der2errno` fixture.
    fn der2errno(text: &str) -> Vec<(&str, i32)> {
        text.lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| {
                let mut it = l.split_whitespace();
                (it.next().unwrap(), it.next().unwrap().parse().unwrap())
            })
            .collect()
    }

    const FIXTURES: [(&str, &str); 3] = [
        ("v2.6.0", include_str!("../abi/der2errno-v2.6.0.txt")),
        ("v2.6.4", include_str!("../abi/der2errno-v2.6.4.txt")),
        ("v2.8.1", include_str!("../abi/der2errno-v2.8.1.txt")),
    ];

    // The fixture values are recorded Linux x86_64 errnos. They are grouped
    // as recorded; the classifier gets the native constant of each group's
    // name. ERESTART exists only on Linux.
    #[cfg(target_os = "linux")]
    #[test]
    fn errno_class_agrees_with_der_class_per_tag() {
        let native = |name: &str| native_errno(name).unwrap_or_else(|| panic!("{name}"));
        // The merged errnos and their cautious classes, by name.
        let cautious = [
            ("EPERM", ErrorClass::PermissionDenied),
            ("EINVAL", ErrorClass::InvalidInput),
            ("EIO", ErrorClass::Other),
        ];
        let expected_merged: [(&str, &[&str], usize); 3] = [
            ("v2.6.0", &["EIO", "EINVAL"], 46),
            ("v2.6.4", &["EIO", "EINVAL"], 46),
            ("v2.8.1", &["EPERM", "EIO", "EINVAL"], 48),
        ];
        for ((tag, text), (tag2, merged_want, eio_other)) in FIXTURES.iter().zip(expected_merged) {
            assert_eq!(*tag, tag2);
            let mut groups: BTreeMap<i32, Vec<&str>> = BTreeMap::new();
            for (name, errno) in der2errno(text) {
                groups.entry(errno).or_default().push(name);
            }
            let mut merged = Vec::new();
            for (recorded, names) in &groups {
                let errno_name = recorded_errno_name(*recorded);
                let errno = native(errno_name);
                let classes: BTreeSet<String> = names
                    .iter()
                    .map(|n| format!("{:?}", der_class(der(n))))
                    .collect();
                if classes.len() == 1 {
                    assert_eq!(
                        format!("{:?}", errno_class(errno)),
                        *classes.iter().next().unwrap(),
                        "{tag}: {errno_name} ({names:?})"
                    );
                } else {
                    let c = cautious
                        .iter()
                        .find(|c| c.0 == errno_name)
                        .unwrap_or_else(|| panic!("{tag}: {errno_name} merges {classes:?}"));
                    assert_eq!(errno_class(errno), c.1, "{tag}: {errno_name}");
                    merged.push(errno_name);
                }
            }
            assert_eq!(merged, merged_want, "{tag}: merged errnos");
            let others = groups[&recorded_errno("EIO").unwrap()]
                .iter()
                .filter(|n| der_class(der(n)) == ErrorClass::Other)
                .count();
            assert_eq!(others, eio_other, "{tag}: Other names in the EIO group");
        }
    }

    #[test]
    fn inprogress_differs_between_lines() {
        let errno_of = |text: &str, name: &str| {
            der2errno(text)
                .into_iter()
                .find(|e| e.0 == name)
                .map(|e| e.1)
        };
        let (v260, v264, v281) = (FIXTURES[0].1, FIXTURES[1].1, FIXTURES[2].1);
        // Recorded Linux values: EIO 5, EINPROGRESS 115, ERESTART 85.
        assert_eq!(errno_of(v260, "DER_INPROGRESS"), Some(5));
        assert_eq!(errno_of(v264, "DER_INPROGRESS"), Some(5));
        assert_eq!(errno_of(v281, "DER_INPROGRESS"), Some(115));
        assert_eq!(errno_of(v281, "DER_TX_RESTART"), Some(85));
        assert_eq!(errno_class(libc::EIO), ErrorClass::Other);
        assert_eq!(errno_class(libc::EINPROGRESS), ErrorClass::TryAgain);
        assert_eq!(der_class(DerCode::INPROGRESS), ErrorClass::TryAgain);
        if cfg!(any(target_os = "linux", target_os = "android")) {
            assert_eq!(errno_class(ERRNO_RESTART), ErrorClass::TxRestart);
        }
        // The only name whose errno differs between 2.6.4 and 2.8.1.
        let old = der2errno(v264);
        let changed: Vec<&str> = der2errno(v281)
            .into_iter()
            .filter(|(n, e)| old.iter().any(|o| o.0 == *n && o.1 != *e))
            .map(|(n, _)| n)
            .collect();
        assert_eq!(changed, ["DER_INPROGRESS"]);
        // DER_NOTSUPPORTED is EIO in the 2.6.0 file and ENOTSUP (95) later.
        assert_eq!(errno_of(v260, "DER_NOTSUPPORTED"), Some(5));
        assert_eq!(errno_of(v264, "DER_NOTSUPPORTED"), Some(95));
        assert_eq!(errno_of(v281, "DER_NOTSUPPORTED"), Some(95));
    }

    fn subjects() -> Vec<(Subject, Error)> {
        predicate_fixture()
            .into_iter()
            .map(|(s, _)| {
                let e = s.error();
                (s, e)
            })
            .collect()
    }

    fn der_subject(name: &str) -> Subject {
        Subject::Der(der(name).value())
    }

    #[test]
    fn classes_and_predicates_are_consistent() {
        use ErrorClass::*;
        let mut perm = BTreeSet::new();
        let mut not_found_extra = BTreeSet::new();
        let mut restart_extra = BTreeSet::new();
        for (s, e) in subjects() {
            let c = e.class();
            assert_eq!(e.is_busy(), c == Busy, "{s:?}");
            assert_eq!(e.is_already_exists(), c == AlreadyExists, "{s:?}");
            assert_eq!(e.is_no_handle(), c == StaleHandle, "{s:?}");
            if e.is_permission_denied() != (c == PermissionDenied) {
                perm.insert(format!("{s:?}"));
            }
            if e.is_not_found() {
                assert_eq!(c, NotFound, "{s:?}");
            } else if c == NotFound {
                not_found_extra.insert(format!("{s:?}"));
            }
            if e.is_tx_restart() {
                assert_eq!(c, TxRestart, "{s:?}");
            } else if c == TxRestart {
                restart_extra.insert(format!("{s:?}"));
            }
        }
        let set = |v: Vec<Subject>| -> BTreeSet<String> {
            v.into_iter().map(|s| format!("{s:?}")).collect()
        };
        assert_eq!(
            perm,
            set(vec![
                der_subject("DER_CONT_DESTROYING"),
                der_subject("DER_SHMEM_PERMS")
            ])
        );
        assert!(Error::daos("x", -DerCode::CONT_DESTROYING.value()).is_permission_denied());
        assert!(!Error::daos("x", -der("DER_SHMEM_PERMS").value()).is_permission_denied());
        assert_eq!(
            not_found_extra,
            set(vec![
                der_subject("DER_CONT_NONEXIST"),
                der_subject("DER_METRIC_NOT_FOUND")
            ])
        );
        let restart = if cfg!(any(target_os = "linux", target_os = "android")) {
            vec![Subject::Dfs(ERRNO_RESTART)]
        } else {
            vec![]
        };
        assert_eq!(restart_extra, set(restart));
    }

    #[test]
    fn transient_set() {
        use ErrorClass::*;
        for (s, e) in subjects() {
            let want = matches!(
                e.class(),
                TimedOut | Unreachable | Busy | TryAgain | Interrupted
            );
            assert_eq!(e.is_transient(), want, "{s:?}");
        }
        assert!(!Error::daos("x", -DerCode::TX_RESTART.value()).is_transient());
        assert!(!Error::daos("x", -DerCode::NO_HDL.value()).is_transient());
        assert!(!Error::Closed.is_transient());
        assert!(!Error::ShuttingDown.is_transient());
        assert!(!Error::Forked {
            created_pid: 1,
            current_pid: 2
        }
        .is_transient());
    }

    #[test]
    fn stale_handle_hint() {
        assert!(Error::daos("x", -1002).may_be_stale_handle());
        assert!(dfs(libc::EINVAL).may_be_stale_handle());
        assert!(!Error::daos("x", -DerCode::INVAL.value()).may_be_stale_handle());
        assert!(!dfs(libc::EIO).may_be_stale_handle());
        assert!(!Error::InvalidArgument("x").may_be_stale_handle());
    }

    #[test]
    fn local_variant_classes() {
        use crate::error::tests::local_variant;
        use ErrorClass::*;
        let class = |name: &str| local_variant(name).unwrap().class();
        assert_eq!(class("LibraryNotFound"), Local);
        assert_eq!(class("AlreadyInitialized"), Local);
        assert_eq!(class("Conflict"), Local);
        assert_eq!(class("ShortRead"), Local);
        assert_eq!(class("NotUtf8"), Local);
        assert_eq!(class("MissingSymbol"), Unsupported);
        assert_eq!(class("UnsupportedPlatform"), Unsupported);
        assert_eq!(class("Unsupported"), Unsupported);
        assert_eq!(class("InvalidPath"), InvalidInput);
        assert_eq!(class("InvalidArgument"), InvalidInput);
        assert_eq!(class("BufferTooSmall"), InvalidInput);
        assert_eq!(class("Forked"), Forked);
        assert_eq!(class("Closed"), Closed);
        assert_eq!(class("ShuttingDown"), Closed);
        assert_eq!(class("Busy"), Busy);
        assert_eq!(class("NotInitialized"), NotInitialized);
        // A call on a transaction after DER_TX_RESTART is refused locally.
        assert_eq!(
            Error::InvalidArgument("the transaction needs a restart").class(),
            InvalidInput
        );
    }

    /// Every operation name the crate produces, with its scope.
    const OPS: &[(&str, ErrorScope)] = &[
        ("daos_array_close", ErrorScope::Object),
        ("daos_array_create", ErrorScope::Object),
        ("daos_array_destroy", ErrorScope::Object),
        ("daos_array_get_size", ErrorScope::Object),
        ("daos_array_open", ErrorScope::Object),
        ("daos_array_open_with_attr", ErrorScope::Object),
        ("daos_array_punch", ErrorScope::Object),
        ("daos_array_read", ErrorScope::Object),
        ("daos_array_set_size", ErrorScope::Object),
        ("daos_array_stat", ErrorScope::Object),
        ("daos_array_write", ErrorScope::Object),
        ("daos_cont_alloc_oids", ErrorScope::Container),
        ("daos_cont_close", ErrorScope::Container),
        ("daos_cont_create", ErrorScope::Container),
        ("daos_cont_create_snap", ErrorScope::Container),
        ("daos_cont_create_with_label", ErrorScope::Container),
        ("daos_cont_destroy", ErrorScope::Container),
        ("daos_cont_destroy_snap", ErrorScope::Container),
        ("daos_cont_list_snap", ErrorScope::Container),
        ("daos_cont_open", ErrorScope::Container),
        ("daos_cont_query", ErrorScope::Container),
        ("daos_eq_create", ErrorScope::Runtime),
        ("daos_eq_destroy", ErrorScope::Runtime),
        ("daos_eq_poll", ErrorScope::Runtime),
        ("daos_event_fini", ErrorScope::Runtime),
        ("daos_event_init", ErrorScope::Runtime),
        ("daos_init", ErrorScope::Runtime),
        ("daos_kv_close", ErrorScope::Object),
        ("daos_kv_destroy", ErrorScope::Object),
        ("daos_kv_get", ErrorScope::Object),
        ("daos_kv_list", ErrorScope::Object),
        ("daos_kv_open", ErrorScope::Object),
        ("daos_kv_put", ErrorScope::Object),
        ("daos_kv_remove", ErrorScope::Object),
        ("daos_obj_close", ErrorScope::Object),
        ("daos_obj_fetch", ErrorScope::Object),
        ("daos_obj_generate_oid", ErrorScope::Container),
        ("daos_obj_list_akey", ErrorScope::Object),
        ("daos_obj_list_dkey", ErrorScope::Object),
        ("daos_obj_open", ErrorScope::Object),
        ("daos_obj_punch", ErrorScope::Object),
        ("daos_obj_punch_akeys", ErrorScope::Object),
        ("daos_obj_punch_dkeys", ErrorScope::Object),
        ("daos_obj_query_key", ErrorScope::Object),
        ("daos_obj_update", ErrorScope::Object),
        ("daos_pool_connect", ErrorScope::Pool),
        ("daos_pool_disconnect", ErrorScope::Pool),
        ("daos_pool_list_cont", ErrorScope::Pool),
        ("daos_pool_query", ErrorScope::Pool),
        ("daos_pool_query_target", ErrorScope::Pool),
        ("daos_prop_alloc", ErrorScope::Local),
        ("daos_tx_abort", ErrorScope::Transaction),
        ("daos_tx_close", ErrorScope::Transaction),
        ("daos_tx_commit", ErrorScope::Transaction),
        ("daos_tx_hdl2epoch", ErrorScope::Transaction),
        ("daos_tx_open", ErrorScope::Transaction),
        ("daos_tx_open_snap", ErrorScope::Transaction),
        ("daos_tx_restart", ErrorScope::Transaction),
        ("dfs_cont_create", ErrorScope::Container),
        ("dfs_cont_create_with_label", ErrorScope::Container),
        ("dfs_osetattr", ErrorScope::Entry),
        ("dfs_get_size", ErrorScope::Entry),
        ("dfs_get_symlink_value", ErrorScope::Entry),
        ("dfs_init", ErrorScope::Runtime),
        ("dfs_iterate", ErrorScope::Entry),
        ("dfs_lookup", ErrorScope::Entry),
        ("dfs_lookup_rel", ErrorScope::Entry),
        ("dfs_mkdir", ErrorScope::Entry),
        ("dfs_move", ErrorScope::Entry),
        ("dfs_mount", ErrorScope::Mount),
        ("dfs_obj2id", ErrorScope::Entry),
        ("dfs_obj_get_info", ErrorScope::Entry),
        ("dfs_obj_set_chunk_size", ErrorScope::Entry),
        ("dfs_obj_set_oclass", ErrorScope::Entry),
        ("dfs_open", ErrorScope::Entry),
        ("dfs_ostat", ErrorScope::Entry),
        ("dfs_punch", ErrorScope::Entry),
        ("dfs_query", ErrorScope::Mount),
        ("dfs_read", ErrorScope::Entry),
        ("dfs_readdirplus", ErrorScope::Entry),
        ("dfs_release", ErrorScope::Entry),
        ("dfs_remove", ErrorScope::Entry),
        ("dfs_stat", ErrorScope::Entry),
        ("dfs_umount", ErrorScope::Mount),
        ("dfs_write", ErrorScope::Entry),
    ];

    /// Names that occur only in unit tests, with their scope.
    const TEST_ONLY_OPS: &[(&str, ErrorScope)] = &[
        ("daos_eq_query", ErrorScope::Runtime),
        ("daos_event_test", ErrorScope::Runtime),
        ("dfs_connect", ErrorScope::Mount),
    ];

    /// String literals of the operation-name shape that are not operations:
    /// a system name, and C symbols whose calls the unit tests count on the
    /// in-memory backend.
    const NOT_OPS: &[&str] = &[
        "daos_cont_destroy2",
        "daos_cont_open2",
        "daos_pool_local2global",
        "daos_pool_connect2",
        "daos_server",
    ];

    #[test]
    fn queue_functions_have_the_runtime_scope() {
        for op in [
            "daos_eq_create",
            "daos_eq_destroy",
            "daos_eq_poll",
            "daos_eq_query",
            "daos_event_init",
            "daos_event_fini",
            "daos_event_test",
        ] {
            assert_eq!(op_scope(op), ErrorScope::Runtime, "{op}");
        }
    }

    #[test]
    fn op_scope_table() {
        for (op, scope) in OPS.iter().chain(TEST_ONLY_OPS) {
            assert_eq!(op_scope(op), *scope, "{op}");
        }
        assert_eq!(op_scope("daos_server"), ErrorScope::Local);
    }

    /// Literals `"daos_..."` and `"dfs_..."` (lower-case letters, digits and
    /// underscores only) in `text`.
    fn op_literals(text: &str, out: &mut BTreeSet<String>) {
        let b = text.as_bytes();
        let mut i = 0;
        while i < b.len() {
            if b[i] == b'"' && (i == 0 || b[i - 1] != b'\\') {
                let start = i + 1;
                let mut j = start;
                while j < b.len()
                    && (b[j].is_ascii_lowercase() || b[j].is_ascii_digit() || b[j] == b'_')
                {
                    j += 1;
                }
                if j < b.len() && b[j] == b'"' && j > start {
                    let word = &text[start..j];
                    let rest = word
                        .strip_prefix("daos_")
                        .or_else(|| word.strip_prefix("dfs_"));
                    if rest.is_some_and(|r| !r.is_empty()) {
                        out.insert(word.to_string());
                    }
                    i = j + 1;
                    continue;
                }
            }
            i += 1;
        }
    }

    fn walk(dir: &std::path::Path, out: &mut BTreeSet<String>) {
        let mut entries: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        entries.sort();
        for p in entries {
            let name = p.file_name().unwrap().to_string_lossy().into_owned();
            if p.is_dir() {
                // The backends and the declarations name C symbols, not
                // operations reported in errors.
                if name != "mock" && name != "sys" {
                    walk(&p, out);
                }
            } else if name.ends_with(".rs") && name != "classify.rs" {
                op_literals(&std::fs::read_to_string(&p).unwrap(), out);
            }
        }
    }

    #[test]
    fn every_operation_name_in_the_sources_has_a_scope() {
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut found = BTreeSet::new();
        walk(&src, &mut found);
        let expected: BTreeSet<String> = OPS
            .iter()
            .chain(TEST_ONLY_OPS)
            .map(|o| o.0)
            .chain(NOT_OPS.iter().copied())
            .map(String::from)
            .collect();
        let unlisted: Vec<_> = found.difference(&expected).collect();
        let gone: Vec<_> = expected.difference(&found).collect();
        assert!(
            unlisted.is_empty() && gone.is_empty(),
            "operation names not in the lists: {unlisted:?}; listed but not found: {gone:?}"
        );
    }

    #[test]
    fn scope_of_local_variants() {
        use crate::error::tests::local_variant;
        use ErrorScope::*;
        let scope = |name: &str| local_variant(name).unwrap().scope();
        assert_eq!(scope("ShortRead"), Entry);
        for name in [
            "LibraryNotFound",
            "MissingSymbol",
            "UnsupportedPlatform",
            "NotInitialized",
            "AlreadyInitialized",
            "Conflict",
            "Forked",
        ] {
            assert_eq!(scope(name), Runtime, "{name}");
        }
        for name in [
            "InvalidPath",
            "InvalidArgument",
            "NotUtf8",
            "Unsupported",
            "Closed",
            "ShuttingDown",
            "Busy",
        ] {
            assert_eq!(scope(name), Local, "{name}");
        }
        // BufferTooSmall takes the scope of its operation.
        assert_eq!(scope("BufferTooSmall"), Object);
        assert_eq!(dfs(libc::ENOENT).scope(), Local, "operation \"x\"");
        assert_eq!(Error::dfs("dfs_open", 2, "/").scope(), Entry);
        assert_eq!(Error::daos("daos_tx_commit", -2025).scope(), Transaction);
    }

    #[test]
    fn queue_errors_classes_and_scopes() {
        use crate::error::tests::local_variant;
        let class = |name: &str| local_variant(name).unwrap().class();
        let scope = |name: &str| local_variant(name).unwrap().scope();
        assert_eq!(class("TimedOut"), ErrorClass::TimedOut);
        // TimedOut takes the scope of its operation.
        assert_eq!(scope("TimedOut"), ErrorScope::Runtime);
        assert_eq!(class("QueueFull"), ErrorClass::TryAgain);
        assert_eq!(scope("QueueFull"), ErrorScope::Local);
    }

    #[test]
    fn missing_resource_only_for_cont_nonexist() {
        for (s, e) in subjects() {
            let want = if s == der_subject("DER_CONT_NONEXIST") {
                Some(ErrorScope::Container)
            } else {
                None
            };
            assert_eq!(e.missing_resource(), want, "{s:?}");
        }
        assert_eq!(raw("DER_METRIC_NOT_FOUND"), ErrorClass::NotFound);
        assert_eq!(
            Error::daos("x", -der("DER_METRIC_NOT_FOUND").value()).missing_resource(),
            None
        );
    }

    #[test]
    fn timed_out_and_no_space() {
        let mut timed_out = BTreeSet::new();
        let mut no_space = BTreeSet::new();
        // The fixture covers errnos 0 to 200; some targets number these
        // errnos higher (EDQUOT is 1133 on MIPS).
        let mut inputs = subjects();
        for errno in [libc::ETIMEDOUT, libc::ENOSPC, libc::EDQUOT] {
            if !(0..=200).contains(&errno) {
                let s = Subject::Dfs(errno);
                let e = s.error();
                inputs.push((s, e));
            }
        }
        for (s, e) in inputs {
            if e.is_timed_out() {
                timed_out.insert(format!("{s:?}"));
            }
            if e.is_no_space() {
                no_space.insert(format!("{s:?}"));
            }
        }
        let set = |v: Vec<Subject>| -> BTreeSet<String> {
            v.into_iter().map(|s| format!("{s:?}")).collect()
        };
        assert_eq!(
            timed_out,
            set(vec![
                der_subject("DER_TIMEDOUT"),
                Subject::Dfs(libc::ETIMEDOUT)
            ])
        );
        assert_eq!(
            no_space,
            set(vec![
                der_subject("DER_NOSPACE"),
                Subject::Dfs(libc::ENOSPC),
                Subject::Dfs(libc::EDQUOT)
            ])
        );
    }
}
