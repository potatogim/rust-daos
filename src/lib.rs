// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Client for DAOS: the DAOS File System (DFS, POSIX containers) and the
//! pool, container, object, key-value, array and transaction APIs, with
//! blocking calls and, behind feature `eq`, asynchronous I/O on DAOS event
//! queues.
//!
//! `daos` loads `libdfs.so` at run time with `dlopen` and reaches libdaos
//! through it, so it has no build-time dependency on DAOS: it compiles on any
//! Unix machine and reports a clear error when the libraries are absent. One
//! binary works with the DAOS 2.6 and 2.8 client libraries: tested against
//! DAOS 2.8.1 and 2.6.4 systems; the 2.6.0 client library loads (I/O not run
//! before 2.6.4). Two- and three-way replicated classes and several
//! erasure-code classes are tested on five engines; the README lists which
//! calls were run with which class, and other erasure-code classes are offered
//! and untested.
//!
//! # Quick start
//!
//! ```no_run
//! fn main() -> Result<(), daos::Error> {
//!     // SAFETY: first statement of main, no other thread exists yet.
//!     let report = unsafe { daos::init(&daos::InitOptions::default())? };
//!     for w in &report.warnings {
//!         eprintln!("daos: {w}");
//!     }
//!     let dfs = daos::Dfs::connect("tank", "data")?;
//!     dfs.write("/train/sample.bin", &[1, 2, 3])?;
//!     let file = dfs.open("/train/sample.bin")?;
//!     let mut buf = vec![0u8; file.size()? as usize];
//!     file.read_exact_at(&mut buf, 0)?; // straight into buf, no copy
//!     for entry in dfs.read_dir("/train")? {
//!         println!("{}", entry?.path());
//!     }
//!     dfs.remove_all("/train")?;
//!     dfs.close(std::time::Duration::from_secs(30))?;
//!     Ok(())
//! }
//! ```
//!
//! # Object API
//!
//! ```no_run
//! # fn main() -> Result<(), daos::Error> {
//! use daos::obj::{ClassHints, ObjectClass, ObjectType, OpenMode};
//! unsafe { daos::init(&daos::InitOptions::default())? };
//! let cont = daos::Container::open("tank", "objects")?;
//! let ids = cont.oid_allocator();
//! let kv = cont.kv(
//!     ids.next(ObjectType::KvHashed, ObjectClass::UNKNOWN, ClassHints::default())?,
//!     OpenMode::ReadWrite,
//! )?;
//! kv.put(None, "model", b"resnet50")?;
//! cont.transaction(daos::tx::TxMode::ReadWrite, |tx| kv.put(Some(tx), "epoch", b"2"))?;
//! # Ok(()) }
//! ```
//!
//! [`Pool`], [`Container`] and [`Dfs`] share pool and container handles
//! through a process-wide registry; [`Dfs::container_handle`] gives the
//! connection of a mount to the object API. Modules: [`pool`], [`cont`],
//! [`obj`], [`kv`], [`array`](mod@array), [`tx`].
//!
//! # Transactions
//!
//! The blocking object, key-value and array calls take `tx: Option<&Tx>`; DFS
//! calls and operations of an event queue take no transaction. A [`Tx`] is
//! neither `Send` nor `Sync`; [`Container::transaction`] runs a closure and
//! restarts it on `DER_TX_RESTART`.
//!
//! # Initialisation
//!
//! [`init`] is `unsafe` because `daos_init` writes the process environment
//! (server-provided client variables, provider settings). Call it before other
//! threads start. [`Dfs::connect`], [`Pool::connect`] and [`Container::open`]
//! never initialise; without [`init`] they return [`Error::NotInitialized`].
//! The crate never finalises DAOS: the runtime stays until the process exits,
//! and closing a mount, container or pool only returns its handles.
//! [`init_state`] tells where the process stands (not initialised, inside
//! [`init`], ready, failed for good, or a refused fork child) without
//! blocking, loading anything or changing state.
//!
//! # Errors
//!
//! [`Error::Dfs`] carries the errno libdfs returned, [`Error::Daos`] the DER
//! code of a libdaos call. [`Error::raw_os_error`] and [`Error::kind`] work on
//! both; `From<Error> for std::io::Error` keeps the errno for those two.
//!
//! [`Error::class`] says what kind of failure an error is ([`ErrorClass`]),
//! the same way on DAOS 2.6 and 2.8, and [`Error::is_transient`] whether the
//! same call may succeed later unchanged. DFS merges several DER codes into
//! one errno, so the class of an [`Error::Dfs`] is the cautious one: `EINVAL`
//! is `InvalidInput` although it may stand for a stale handle
//! ([`Error::may_be_stale_handle`]), and `EIO` is `Other`. [`Error::scope`]
//! gives the layer of the call that failed ([`ErrorScope`]); it does not show
//! that the layers above it still exist.
//!
//! # Threads
//!
//! [`Dfs`], [`File`], [`Pool`], [`Container`], [`Object`], [`Kv`] and
//! [`Array`] are `Send + Sync`; [`Writer`], [`ReadDir`] and the key
//! iterators are `Send`; [`Tx`] and what borrows it are neither. These calls
//! block: from async code use `spawn_blocking`, or an event queue (feature
//! `eq`), whose operations are futures. libdfs and libdaos protect shared
//! state with their own locks and run blocking calls on per-thread events.
//!
//! # Processes
//!
//! libdaos and DFS mount state do not survive `fork`. A fork child is
//! refused when the parent had stored the result of [`init`], or when a
//! thread of the parent was inside [`init`] or inside the library load of
//! [`library_info`] at the moment of the fork. In a refused child [`init`],
//! connects and operations that call DAOS on inherited handles return
//! [`Error::Forked`] before they take a lock of the crate, so the child does
//! not wait for a lock a parent thread held, and dropping inherited handles
//! calls nothing in DAOS. [`init_state`] returns [`InitState::Forked`] in a
//! refused child; [`library_info`], [`is_available`] and [`init_report`]
//! answer there from the parent's report when the parent had stored it. The
//! Processes part of the README lists the answers of these observers, what
//! is not covered and how a child is recognised. Start workers with spawn
//! (or fork then exec) and call [`init`] and connect in each process.
//! Forking before [`init`] is fine, also after a [`library_info`] probe in
//! the parent.
//!
//! # One system per process
//!
//! The crate opens pool and container handles itself and shares them through
//! a registry keyed by the pool and container strings and the access mode.
//! The first successful connect fixes the DAOS system for the life of the
//! process; a request for another system returns [`Error::Conflict`].
//! Read-only and read-write connections to the same pool or container are
//! separate handles.
//!
//! # Known issue: MR cache in multi-threaded processes
//!
//! Multi-threaded processes without MPI have crashed in the fabric provider's
//! memory-registration cache (`ofi_mr_cache_search`) when freeing buffers used
//! for reads. Set `CRT_MRC_ENABLE=0` in the launcher (shell, `mpirun -x`,
//! systemd unit, container spec) before the process starts. The crate never
//! writes the environment; [`InitReport`] shows what it found and warns.
//! [`InitReport::mr_cache`] is the request this process observed before its
//! own `daos_init`, read with the number rule of libdaos
//! ([`MrCacheState`]); [`InitOptions::require_mr_cache_disabled`] makes
//! [`init`] refuse unless that request is `RequestedDisabled`. What libdaos
//! does with the request depends on the release: DAOS 2.6.5 and 2.8 differ
//! from 2.6.4 in the default and in `UCX_RCACHE_ENABLE` (see
//! [`MrCacheState`]).
//!
//! # Testing without DAOS
//!
#![cfg_attr(
    feature = "mock",
    doc = "Feature `mock` adds [`mock::MemDfs`] (also named `MemDaos`), an in-memory"
)]
#![cfg_attr(
    not(feature = "mock"),
    doc = "Feature `mock` adds `mock::MemDfs` (also named `MemDaos`), an in-memory"
)]
//! backend, with `Dfs::connect_mock`, `Pool::connect_mock` and
//! `Container::open_mock`.
//!
//! # Event queues
//!
//! Feature `eq` adds the module `eq` (experimental): asynchronous reads and
//! writes of files, arrays, key-value pairs and single values on DAOS event
//! queues, with the loaded library and with the in-memory backend. An
//! operation owns its buffer and is a future that needs no runtime.

#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

pub mod array;
mod classify;
mod conn;
pub mod cont;
mod dfs;
mod drain;
#[cfg(feature = "eq")]
pub mod eq;
mod error;
mod fork;
mod gate;
mod handles;
mod helper;
pub mod kv;
pub mod obj;
pub mod path;
pub mod pool;
mod runtime;
mod shutdown;
mod stats;
mod sys;
pub mod tx;
mod uuid;

#[rustfmt::skip]
mod class_table;
#[rustfmt::skip]
mod der_table;

#[cfg(doctest)]
mod doc_checks;

#[cfg(feature = "mock")]
pub mod mock;

pub use array::Array;
pub use classify::{ErrorClass, ErrorScope};
pub use conn::{Access, Health};
pub use cont::Container;
pub use dfs::{
    ConnectOptions, Consistency, CreateLayout, Dfs, DfsAttributes, DirDefaults, DirEntry,
    EffectiveConsistency, File, FileType, Layout, Metadata, MountOptions, OpenOptions, ReadDir,
    ReadDirPlus, Writer, DEFAULT_DIR_CACHE_CAPACITY,
};
pub use error::{DerCode, Error, Result};
pub use kv::Kv;
pub use obj::{Object, ObjectClass, ObjectId, ObjectType};
pub use pool::Pool;
pub use runtime::{
    init, init_report, init_state, is_available, library_info, InitOptions, InitReport, InitState,
    LibraryInfo, MrCacheState, DEFAULT_LIBDFS, LIBDFS_ENV,
};
pub use shutdown::{close_all, shutdown, CloseReport, Remaining};
pub use stats::{stats, IoCounts, IoStats, OpenCounts, Stats};
pub use tx::Tx;
pub use uuid::Uuid;
