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
//! DAOS 2.6.0 to 2.6.5, 2.8.0 and 2.8.1 with one engine. Two- and three-way
//! replicated classes and several erasure-code classes are tested on five
//! engines with DAOS 2.6.4 and 2.8.1; `tests/README.md` of the repository lists
//! which calls were run with which class. Other erasure-code classes are
//! offered and untested.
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
//!     dfs.create_dir("/daos-example")?; // fails when the name is taken
//!     dfs.write("/daos-example/sample.bin", &[1, 2, 3])?;
//!     let file = dfs.open("/daos-example/sample.bin")?;
//!     let mut buf = vec![0u8; file.size()? as usize];
//!     file.read_exact_at(&mut buf, 0)?; // straight into buf, no copy
//!     file.close()?;
//!     for entry in dfs.read_dir("/daos-example")? {
//!         println!("{}", entry?.path());
//!     }
//!     dfs.remove_file("/daos-example/sample.bin")?;
//!     dfs.remove_dir("/daos-example")?;
//!     dfs.close(std::time::Duration::from_secs(30))?;
//!     Ok(())
//! }
//! ```
//!
//! # Object API
//!
//! Every `ids.next` gives a new object id. Save the id of an object
//! ([`Kv::id`], [`Object::id`], [`Array::id`]) to open the same one later.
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
//! [`Container::transaction`] runs a closure in a transaction, commits it, and
//! restarts it on `DER_TX_RESTART`. A call belongs to the transaction only when
//! it is given the [`Tx`], also inside the closure; [`tx`] tells how, and what a
//! read in a transaction sees. DFS calls and operations of an event queue take
//! no transaction. A [`Tx`] is neither `Send` nor `Sync`.
//!
//! # Initialisation
//!
//! [`init`] is `unsafe` because `daos_init` writes the process environment
//! (server-provided client variables, provider settings). Call it before other
//! threads start. [`Dfs::connect`], [`Pool::connect`] and [`Container::open`]
//! never initialise; without [`init`] they return [`Error::NotInitialized`].
//! The crate never finalises DAOS, because a library that is initialised again
//! would let other threads use events of the old one: the runtime stays until
//! the process exits, and closing a mount, container or pool only returns its
//! handles. When `main` returns or `exit` is called, the crate waits up to
//! five seconds for the DAOS calls of other threads, see [`shutdown`].
//! [`init_state`] tells where the process stands (not initialised, inside
//! [`init`], ready, failed for good, or a refused fork child) without
//! blocking, loading anything or changing state.
//!
//! # Errors
//!
//! [`Error::Dfs`] carries the errno of a DFS operation, [`Error::Daos`] the
//! DER code of a libdaos one; in a few cases the crate finds the failure
//! itself. [`Error::raw_os_error`] and [`Error::kind`] work on both;
//! `From<Error> for std::io::Error` keeps the errno for those two, but not the
//! operation, the path and the DER code, so convert at the last moment.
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
//! Limit how many blocking calls run at the same time, for example to twice
//! the number of CPU cores the process may use. While it waits for its I/O,
//! each call drives the network library itself: a thread that takes a
//! completion waits, spinning, for the threads that began to take one before
//! it. With many more calls than cores such a thread may not be running, and
//! the others use up the CPU time it needs. In tests with 64 and 256 threads
//! the throughput fell to a few percent of its usual value in some runs. The
//! blocking pool of an async runtime usually allows far more threads than
//! that, so bound the calls with a semaphore. Operations of an event queue do
//! not need a thread each and did not show this.
//!
//! # Processes
//!
//! libdaos and DFS mount state do not survive `fork`: a read-write mount
//! keeps its object id allocator in process memory, so a parent and a child
//! would hand out the same ids. Start workers with spawn (or fork then exec)
//! and call [`init`] and connect in each process. Forking before [`init`] is
//! fine, also after a [`library_info`] probe in the parent.
//!
//! A fork child is refused when the parent had stored the result of [`init`]
//! (a report or a `dfs_init` failure), or when a thread of the parent was
//! inside [`init`] or inside the library load of [`library_info`] at the
//! moment of the fork. In a refused child these return [`Error::Forked`]
//! before they take a lock of the crate or call DAOS, so the child does not
//! wait for a lock a parent thread held:
//!
//! - [`init`], and the connect of a pool, container or mount, also to an
//!   in-memory backend that was made before the fork;
//! - every operation that calls DAOS on an inherited pool, container, mount,
//!   file, object, key-value object, array or event queue;
//! - `next` of a [`ReadDir`], also when names were buffered (an iterator that
//!   had already ended with an error before the fork returns `None`).
//!
//! Dropping inherited handles calls nothing in DAOS and takes no lock of the
//! crate.
//!
//! Not covered: a call that fails on its arguments or on a missing library
//! symbol may report that instead. Key listings of objects and key-value
//! objects may still hand out keys they had buffered before the fork; the next
//! request to DAOS returns [`Error::Forked`]. An in-memory backend made in the
//! child is one of its own and works there. A child that shares its parent's
//! memory (`vfork`, `clone` with `CLONE_VM`, which `posix_spawn` uses) must not
//! use the crate before `exec`.
//!
//! ## Answers in a refused child
//!
//! [`init_state`], [`init_report`], [`library_info`] and [`is_available`] do
//! not call DAOS:
//!
//! | In a refused child | Parent's `init` had stored its report | Parent's `init` failed for good |
//! |---|---|---|
//! | [`init_state`] | [`InitState::Forked`] | [`InitState::Forked`] |
//! | [`init_report`] | `Some` (the parent's report) | `None` |
//! | [`library_info`] | `Ok` (the parent's library) | `Err(Error::Forked)` |
//! | [`is_available`] | `true` | `false` |
//! | [`init`], connect of a pool, container or mount | `Err(Error::Forked)` | `Err(Error::Forked)` |
//!
//! A child refused because a thread of the parent was inside [`init`] or the
//! library load answers as in the last column only when the parent had not
//! stored its report yet at the fork. A parent whose [`init`] had stored its
//! report but had not returned yet gives the answers of the middle column,
//! [`init_state`] being `Forked` all the same. The parent's stored `dfs_init`
//! error is not reported in the child. When they answer from the report,
//! [`library_info`] and [`is_available`] copy that data: in a child made with
//! a raw `clone` of a multithreaded process the copy may wait on an allocator
//! lock that another thread of the parent held. [`init_state`] and
//! [`init_report`] only borrow the report, and the refusal without a report
//! copies nothing.
//!
//! ## How a child is recognised
//!
//! Handles and the process state record the process that made them. The crate
//! keeps a token in a private page and asks the kernel to clear that page in
//! every child (`MADV_WIPEONFORK`, Linux 4.14 and newer). Where this works, any
//! other process with its own copy of the address space is recognised on each
//! call that checks the process (those listed above), however it was created
//! (`fork`, `clone`, `clone3`) and whatever its process id.
//!
//! Where the page cannot be set up, the crate compares the kernel's process id
//! with the recorded one on those calls and installs a `pthread_atfork`
//! handler. A descendant with another process id is then still recognised on
//! each of them. A descendant with the recorded process id (possible with PID
//! namespaces) is recognised only if it or one of its ancestors since the
//! record was made came from the C library's `fork` after the handler was
//! installed. In this mode a process whose `getpid` system call is denied gets
//! [`Error::Forked`], and the first use of the crate in a child made with a raw
//! `clone` from a multithreaded process may wait on a lock of the C library.
//!
//! # One system per process
//!
//! The crate opens pool and container handles itself (`daos_pool_connect`,
//! `daos_cont_open`, then `dfs_mount`), without the handle caches of libdfs, and
//! shares them through a registry keyed by the pool and container strings and
//! the access mode.
//! The first successful connect fixes the DAOS system for the life of the
//! process (no name and `daos_server`, the DAOS default, are the same system);
//! a request for another system returns [`Error::Conflict`].
//! Read-only and read-write connections to the same pool or container are
//! separate handles, and so are those of a pool or container given once by its
//! label and once by its UUID. Two copies of this crate in one process (two
//! versions in one dependency graph) each have a registry of their own.
//!
//! # Known issue: MR cache in multi-threaded processes
//!
//! Multi-threaded processes that do not load MPI have hung or crashed inside
//! the fabric provider's memory-registration cache (`ofi_mr_cache_search`,
//! `ofi_insert_rebalance`) after freeing large buffers used for reads. This was
//! seen with the verbs provider and a server configuration that pushed
//! `CRT_MRC_ENABLE=1` to clients. The object and array read paths register
//! their buffers the same way as file reads.
//!
//! Setting `CRT_MRC_ENABLE=0` avoids it, at the cost of a memory registration
//! per I/O. It is recommended for multi-threaded processes on verbs and
//! wherever the servers push `CRT_MRC_ENABLE=1`. The variable must be in the
//! environment before `daos_init`, so set it in the launcher (shell,
//! `mpirun -x`, systemd unit, container spec, or the parent that spawns the
//! worker). A value the launcher sets wins over one pushed by the servers. The
//! crate never writes the environment; [`InitReport`] shows what it found and
//! warns.
//!
//! [`InitReport::mr_cache`] is the request this process observed before its
//! own `daos_init`, read with the number rule of libdaos;
//! [`InitOptions::require_mr_cache_disabled`] makes [`init`] refuse unless that
//! request is `RequestedDisabled`. [`MrCacheState`] tells what libdaos does with
//! the request, which depends on the release.
//!
//! The stress test of the crate did not reproduce the problem with DAOS 2.8.1
//! (client and single-engine server on one machine, provider `ofi+tcp`, no
//! variables pushed by the servers): 16 threads each read a 64 MiB file 40
//! times into a new buffer that was freed after the read, once with
//! `CRT_MRC_ENABLE=0` and once with the variable unset.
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
mod ending;
#[cfg(feature = "eq")]
pub mod eq;
mod error;
mod fork;
mod gate;
mod handles;
mod helper;
pub mod kv;
mod layouts;
pub mod obj;
pub mod path;
pub mod pool;
mod runtime;
mod shutdown;
mod slots;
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
