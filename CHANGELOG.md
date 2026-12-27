# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
Versions before 1.0 may change the API in minor releases. MSRV bumps are a
minor-version change and are listed here.

## [Unreleased]

## [0.2.1] - 2026-12-28

Fixes only; the API is the one of 0.2.0.

### Fixed

- A process that ended while threads of it were inside DAOS calls, or with
  operations of an event queue in flight, could harm other processes. The
  servers try to deliver the replies for up to two minutes, and a new process of
  the same node that got the same port took them for replies to itself: it
  found existing keys missing, got errors such as `DER_CANCELED` and
  `DER_NOMEM`, or crashed. When `main` returns or `exit` is called, the crate
  now lets no other thread begin a DAOS call and waits for what is in progress,
  at most five seconds. In a test with DAOS 2.6.4 and few ports, 17 of 48 later
  processes got a wrong reply before, and none of 60 now. A process that is
  killed, aborts or calls `_exit` still leaves replies behind.
- A process that ended while threads of it were inside DAOS calls could crash
  with SIGSEGV: where mercury loads its network plugins from files of their
  own, a destructor closes them, which removed the code that those threads
  were running. The crate now tries to keep the loaded `libna_plugin_*`
  libraries in memory until the process has ended. In a test with six reading
  threads, 35 of 60 processes crashed on DAOS 2.6.4 and 33 of 60 on DAOS 2.8.1
  before; now none of 60 and none of 200 did.
- `Pool::destroy_container` with `force` could remove a POSIX container of the
  same label while `Pool::create_container` was setting it up. The two calls
  now wait for each other when one process makes them with the same pool and
  container strings.
- `Dfs::connect`, `Pool::connect`, `Container::open` and `Dfs::connect_mock`
  allocated memory before they checked the process, and in a child made with a
  raw `clone` of a multithreaded process could wait on a lock of the allocator
  for ever. They return `Error::Forked` there without a call of the allocator.
- With Rust 1.84 to 1.86, `shutdown` and `Eq::new` could panic in a function
  registered with `atexit` when they had to start the first thread of the
  crate or the thread of the queue.
- A queue in which only operations were left whose `daos_event_fini` had failed
  was still polled, for as long as it was open.

### Changed

- The suites for a DAOS system were run against DAOS 2.6.0 to 2.6.3, 2.6.5 and
  2.8.0 too, each with one engine. They passed without a change of the crate;
  before, I/O with these releases had not been run.
- The README names DAOS 2.6.5 among the releases whose libdaos can end the
  process with a failed assertion in `reserve_grp_by_rf`, and has a roadmap.

## [0.2.0] - 2026-12-26
DFS gains renames, entry types without a size query, layouts, consistency
modes, resizing and per-directory classes; erasure-code objects can be listed;
errors are classified; pool and container handles can be closed together in
one call. The experimental feature `eq` adds asynchronous I/O on DAOS event
queues. No signature of 0.1 changed; "Upgrading from 0.1" in the README lists
what can behave differently in an existing program.

### Added

DFS:

- `Dfs::rename` for regular files and `Dfs::rename_dir` for directories,
  inside one mount (`dfs_move`). The crate resolves both paths itself and
  refuses what libdfs would let damage the tree. Replacing a file and moving a
  directory need a mount that runs with a distributed transaction (DTX).
- Mount consistency: `Consistency` (`Auto`, `Relaxed`, `Balanced`) as the
  option `consistency` of `ConnectOptions` and `MountOptions`,
  `Dfs::requested_consistency`, and `Dfs::effective_consistency` with
  `EffectiveConsistency` (`Dtx`, `NoDtx`, `Unknown`), which takes the mode of
  the container and `DFS_USE_DTX` into account.
- `File::set_len` and `File::punch` (`dfs_punch`), with DAOS 2.6.4 or newer.
- Entry types without a size query: `Dfs::file_type`, `Dfs::try_file_type` and
  `ReadDir::file_type_of`, which also answers for names that are not UTF-8.
- `Dfs::read_dir_plus` returns a `ReadDirPlus`, an iterator of
  `(DirEntry, Metadata)` over `dfs_readdirplus`.
- `Dfs::layout` and `File::layout` return a `Layout`: object id, object class,
  chunk size, and for a directory the default classes of new entries.
  `Dfs::attributes` returns the `DfsAttributes` of the container.
- `Dfs::write_with` writes a file with a `CreateLayout`: object class, chunk
  size and mode for a file the call creates.
- `Dfs::create_dir_with` for a directory whose own object has a given class,
  `Dfs::set_dir_defaults` with `DirDefaults` for the class and chunk size of
  new entries, and `cont::ContainerCreate::hints` for creation hints, with
  DAOS 2.6.4 or newer. An erasure-code class as the default of a directory
  needs 2.8.
- Functions of libdfs that only some calls need are looked up one by one: the
  library loads without them, and a call that needs an absent one returns
  `Error::MissingSymbol` with its name.

Objects:

- Key listings of erasure-code objects (`Object::dkeys`, `akeys`, `Kv::keys`
  and their transaction forms), and `Dfs::read_dir_plus` of a directory of an
  erasure-code class, on DAOS 2.8, 2.6.4 and 2.6.5 (run on 2.8.1 and 2.6.4).
  libdaos can return a key of such an object more than once. Older libraries
  return `Error::Unsupported` as before.
- `finish` of `KeyIter`, `TxKeyIter`, `KvKeys`, `TxKvKeys`, `ReadDir` and
  `ReadDirPlus`. libdaos keeps memory for a listing of an erasure-code object
  or directory until its end, or the end of one group of the object; `finish`
  continues the listing until none is left. `Stats::enumerations_leaked`
  counts the listings that ended with memory left.
- Conditional punch: `Cond::PUNCH`, `Object::punch_dkey_with` and
  `Object::punch_akeys_with`.
- `Object::query_recx`: the largest or smallest record extent of an akey that
  may be a byte akey, under an integer dkey that is found or given, for the
  object types `DkeyUint64` and `MultiUint64`.
- Class geometry without the library: `ObjectClass::redundancy` returns a
  `ClassRedundancy`, `ObjectId::geometry` a `Geometry`, and
  `ObjectId::shards_per_group` the shards of one group.

Errors and initialisation:

- `Error::class` returns an `ErrorClass` (`NotFound`, `PermissionDenied`,
  `NoSpace`, `TimedOut`, `TryAgain` and others), the same for libdaos and DFS
  errors and on DAOS 2.6 and 2.8. DFS turns several DER codes into one errno,
  so the class of a DFS error is the cautious one: `EINVAL` is `InvalidInput`,
  `EIO` is `Other`.
- `Error::is_transient`, `is_timed_out`, `is_no_space` and
  `may_be_stale_handle`; `Error::scope` returns an `ErrorScope`, the layer of
  the call that failed; `Error::missing_resource` names the resource when the
  DER code itself does.
- New variants of `Error`: `ShuttingDown`, `TimedOut` (a native call that had
  not returned at the deadline goes on, and a later call returns its outcome)
  and `QueueFull`. `Error::Busy` has the new field `async_in_flight`:
  operations of event queues that still use the handle.
- `daos::init_state` and `InitState` tell where the process stands with
  initialisation, without a lock and also in a fork child.
- `InitReport::mr_cache` with `MrCacheState`: what `CRT_MRC_ENABLE` asked for
  before `daos_init`, read with the number rule of libdaos;
  `InitReport::ucx_rcache_enable_after`. With
  `InitOptions::require_mr_cache_disabled`, `init` refuses, before it loads
  the library, unless that request is to turn the cache off.

Closing and handles:

- `daos::close_all` and `daos::shutdown` close the pool and container handles
  of the process that can be closed within a timeout, on a helper thread, and
  report what is left in a `CloseReport`. They do not close event queues. Pool
  connects, container opens and mounts return `Error::ShuttingDown` while a
  call runs, and for good after `shutdown`.
- `Container::probe` and `Dfs::probe` ask the servers whether they still know
  the handles and return a `Health`; a handle found gone is retired. A libdaos
  call that returns `DER_NO_HDL` marks its connection, and the crate probes a
  marked connection before it shares it or opens a child on it.
- `generation`, `retire` and `is_retired` of `Dfs`, `Container` and `Pool`:
  `retire` stops sharing a connection, so that the next connect makes a new
  one.
- `daos::stats` returns `Stats`, read without a lock: open handles and mounts,
  retirements, probes, the helper thread, deferred releases, and in
  `Stats::io` the calls, errors and bytes of file and array reads and writes,
  blocking ones and those of event queues.

Feature `eq` (experimental):

- `daos::eq::Eq`, an event queue, with `EqOptions`, `Reaper` and `EqStats`. A
  thread of the queue reaps the completed operations, or the program does with
  `Eq::poll`.
- Asynchronous forms of file reads and writes (`Eq::read_at`, `write_at`),
  array reads and writes of one range (`array_read_at`, `array_write_at`),
  key-value calls (`kv_get`, `kv_put`, `kv_remove`) and single values
  (`fetch_single`, `update_single`), without a transaction or a condition.
- A submit returns an `Op`, a future that needs no runtime. `Op::wait` waits
  without an executor and returns a `Waited`, `Op::timeout` makes a `Timeout`.
  Buffers are owned by the operation (`IoBuf`, `IoBufMut`) and come back in
  `Done` or `Rejected`.
- Counters of all queues in `Stats` and `Remaining::queues`; they read 0
  without the feature.
- Run against DAOS 2.6.4 and 2.8.1, also with replicated and erasure-code
  classes, and file writes while an engine was lost.

In-memory backend (feature `mock`):

- `MemDfs::latency`, `capacity` (`ENOSPC` beyond a limit of file data),
  `bytes_read`, `bytes_written` and `fail_after_partial`.
- `MemDfs::evict_pool_handles`, `evict_container_handles` and
  `evict_object_handles`: the handles are forgotten, as after an eviction.
- `MemDfs::close_all`, `shutdown` and `stats` for one backend.
- For event queues: `MemDfs::hold_completions`, `complete_order`,
  `complete_inline`, `fail_completion`, `leave_unlaunched`, `queued_events`
  and `open_queues`.

### Changed

DFS:

- The default mount (`Consistency::Auto`) calls `dfs_mount` once more with
  `DFS_BALANCED` when the first call returns `EPERM`, so a container created
  in the balanced mode mounts. A read-write request that libdfs refuses with
  `EPERM` for another reason gets the result of that second call.
- A request for another consistency mode on one container is a second mount on
  the same container handle. `Container::close` unmounts all of them. With
  more than one mount in use, a close that returns `Busy`, or `Forked` from
  the check of a mount, has unmounted none of the mounts that have users; when
  an unmount fails, the mounts unmounted before it stay unmounted and the
  later ones are not tried.
- Dropping a `ReadDir` early on a directory of an erasure-code class continues
  the listing for at most 64 calls, starting none after 2 seconds, so that
  libdaos frees the memory it keeps for it. That memory stayed allocated
  before.

Objects and arrays:

- `Object::query_key`, `max_dkey_u64` and `max_recx` pass a query to the
  library only where its answer can be relied on, and are `Error::Unsupported`
  otherwise, without a call. In those cases the library returns a key 0 that
  does not exist, an akey it never wrote, an empty or order-dependent result,
  passes over a dkey that has the records, or leaves a transaction without its
  epoch. The documentation of `Object::query_key` has the table.
- The same three calls return `None` when nothing was found. `max_dkey_u64` of
  an object without dkeys returned `Some(0)` before, and `max_recx` of keys
  without records `Some` of an empty extent.
- `Object::punch_dkeys` with several keys makes one call of the library per
  key, after it checked every key. libdaos punches one dkey per call, so the
  call failed with `DER_INVAL` before. It is not atomic outside a transaction.
- `Array::set_size` to a size one cell past the start of a chunk (`1`, and
  `k * chunk_size + 1`) returns `Error::Unsupported` without a call, on every
  library, as `File::set_len` does: libdaos before 2.8.1 keeps the rest of
  that chunk and writes a zero over the cell that was to stay.
- `Array::write_ranges`, `read_ranges` and `punch` copy the caller's range
  list only when an entry is empty.

Process, closing and initialisation:

- The crate may start one helper thread ("daos-helper") per backend, at the
  first `close_all` or `shutdown`, or when it has deferred work for it.
- A file, array, KV or object handle that is closed or dropped while an
  operation of an event queue uses it is released after the last such
  operation completed, usually on the helper thread. A failure that no caller
  is told of is counted in `Stats::deferred_release_errors`.
- `InitReport::warnings` decides with the number rule of libdaos: a
  `CRT_MRC_ENABLE` value such as `00` or `+0` no longer produces the warning
  about an enabled MR cache, and one that libdaos rejects, such as `0`
  followed by a space, does. The warning texts are unchanged.
- `LibraryInfo::has_reinit` and `has_connect_snap` are no longer for
  information only: the crate tells the release line of the library from them.

Error predicates:

- `is_not_found`, `is_already_exists`, `is_permission_denied`, `is_busy`,
  `is_tx_restart` and `is_no_handle` answer exactly as in 0.1 for every DER
  code, errno and variant. `Error::class` can say something else for a few
  codes: its documentation lists them.

In-memory backend:

- In a transaction it reads committed data, or the snapshot of a snapshot
  transaction, as DAOS does: a fetch, a key listing, a KV get, an array read
  or size, a key query and the existence check of a conditional update or
  punch no longer see the changes staged in the same transaction. The size of
  an array changes at the commit.
- It keeps the size of an array as libdaos reads it, the end of the last cell
  that is left: a punch of the last cells makes the array smaller, and
  `set_size` shrinks only the chunks a read lists and writes a zero cell at
  the new end unless a read finds one there. libdaos also lists a chunk whose
  only change was a punch, so its `set_size` drops cells that a transaction
  wrote there; the backend keeps them.
- A key query is answered as by the library: nothing found is success with a
  dkey length of 0 or an empty extent, and a given akey is looked at only when
  the akey or the extent is queried. An extent is the whole run of consecutive
  records around the extreme index, where DAOS returns the extent of one
  write.
- A read of a byte array through a snapshot counts all cells as read, as
  libdaos does, when the highest cell of every fetch from the highest
  requested chunk holds data, and fills every hole with zeros then. Otherwise
  it counts by the latest size of the array and fills the holes below that
  size; libdaos can fill more of them.
- It refuses several dkeys in one native punch, and the punch condition on an
  update or a fetch, as the library does.

### Fixed

- `Object::dkeys` and `Kv::keys` of an object spread over many groups (`SX`,
  for example) failed with `DER_IO` when 64 groups in a row held no key.
- A key listing whose buffer was too small ended with `BufferTooSmall` when
  twice the size was over `max_key_buffer`, also for a key that fits the
  limit. It now goes up to the limit.

### Known limitations

"Rules that protect data" and "Known limitations" in the README have the
complete list. New with the calls of this version:

- Replacing a file with `rename` empties the old one, also for readers that
  have it open. The documentation of `rename` has an example that publishes a
  file and says what its readers have to do.
- `rename` and `rename_dir` are not atomic with their checks: the caller keeps
  other clients from changing the entries and directories involved. A
  destination directory that another client removes or replaces meanwhile can
  leave the entry unreachable although the call returned `Ok`. Without DTX a
  failed file move can leave two names for one object; the documentation of
  `rename` gives the recovery.
- On DAOS 2.8.1 the name that a replace leaves is to be removed or moved
  through a mount with DTX. On a mount without it, removing a file under such
  a name returns `ENOENT` and leaves the name, but its content is gone, and
  moving it leaves both names.
- `File::set_len` to a size one byte past the start of a chunk, and
  `File::punch` of a non-empty range that starts there, return `Unsupported`
  on every library.
- On DAOS 2.6.4 a file of an erasure-code class that was shortened, also by
  opening it with `truncate`, can report a size up to the old one again when
  an engine is lost. This is not new: `Dfs::write`, `create` and `writer` of
  0.1 truncate too. The documentation of `File::set_len` says what to do
  instead.
- On objects of an erasure-code class lexical keys, and akeys where only one
  of dkeys and akeys are integers, cannot be listed. Memory that libdaos keeps
  for a listing that was dropped early can stay allocated until the process
  exits.
- Operations of event queues cannot be cancelled.

## [0.1.2] - 2026-12-25
### Fixed
- `Container::alloc_oids` and `OidAllocator` never return an object id whose
  `lo` half is 0. DAOS numbers the objects of a new container from 0, and in a
  POSIX container DFS keeps its superblock in an object with that number.
  With 0.1.0 and 0.1.1, the first object made with `oid_allocator` in a new
  POSIX container, before anything mounted it for writing, could be that
  superblock: with the type `MultiHashed` and the class `UNKNOWN`, or the
  class of the superblock (`S1` or `RP_2G1`, for example). Its listing then
  showed two keys of DFS, and after `Object::punch` the container could no
  longer be mounted. `Kv` objects and arrays in POSIX containers were not
  affected. In a new Python container the first `KvHashed` object could in
  the same way be the root dictionary of PyDAOS.
  An id that a program has saved is still opened as it is. If a program saved
  the id of such an object and its `lo` is 0, treat the object as the one of
  DFS or PyDAOS: its keys do not tell, a listing can show the program's own
  keys alone. Copy the program's data to a new object, remove only the
  program's own keys from the old one, and never punch or destroy the old
  one. This version does not repair a container whose superblock is gone.
  DAOS has a command that writes a new one (`daos filesystem fix-sb`); it was
  not tested here.

## [0.1.1] - 2026-11-20
### Fixed
- Fork during initialisation no longer hangs the child. A child forked while
  another thread of the parent was inside `init`, inside the library load of
  `library_info` or `is_available`, or inside the registration of the
  crate's atfork handler, waited for ever on a lock or `Once` that thread
  held. A child forked during `init` before its result was stored, or during
  the library load, now gets `Error::Forked` at once from `init`,
  `library_info` and every connect (`is_available` returns false). A child
  forked while the fork detection was being set up is not refused; it sets
  the detection up itself. A child of a parent that only probed the library,
  or whose `daos_init` failed, may still initialise. A child of a parent
  whose `dfs_init` failed gets `Error::Forked` from `library_info` and from
  `init`, not the error stored in the parent. A child forked after a parent
  thread released one of these locks but before it lowered its counter is
  refused as well.
- A process is no longer taken for the owner of the crate's state, or for
  the maker of a handle, because its process id matches (a child in a new
  PID namespace can have its parent's id), and a child made with a raw
  `clone` is refused on the checked calls that use inherited state (those
  listed under Processes in the README), not only on the calls that
  compared process ids. The crate keeps a token in a page that the kernel
  clears in every child (`MADV_WIPEONFORK`, Linux 4.14 and newer) and reads
  it on the checked calls; `library_info`, `is_available` and `init_report`
  answer from a stored report without reading it. Where that page cannot
  be set up it compares the kernel's process id with the recorded one on
  those calls and uses a
  `pthread_atfork` handler; there a descendant with the recorded process id
  is recognised only if a `fork` of the C library lies between, after the
  handler was installed, and the first use of the crate in a raw `clone`
  child of a multithreaded process may wait on a lock of the C library.
- Process ids are read from the kernel. The C library's `getpid()` could
  return the parent's id in a child made with a raw `clone` (glibc before
  2.25). Where the page cannot be set up, a process whose `getpid` system
  call is denied is refused, and `init` then fails before it loads the
  library; `Error::Forked` carries 0 for an unknown id.
- `ReadDir::next` returns `Error::Forked` once in a fork child, also when
  names were buffered before the fork, then `None`, and frees nothing in
  these calls. An iterator that had already ended with an error before the
  fork keeps returning `None` in the child, as it does in the parent.
- A cached pool, container or mount whose process check fails is no longer
  taken for a closed one: the call returns `Error::Forked` where it could
  open a second connection or let a forced `destroy_container` pass a
  container that is open in this process.
- `close` on an inherited handle returns `Error::Forked` before any DAOS
  call when the process check at entry fails, as before. It now also
  reports that error when the process that owns the last pool or container
  reference cannot be confirmed during cleanup; the native release of that
  handle is skipped, and an unmount or container close already done is not
  undone. A container whose handle was left open this way, or whose
  `daos_cont_close` failed, stays busy for `destroy_container` in this
  process, as does one whose last `daos_cont_close` is still running.
  Connections that a registry lookup or a destroy check found are dropped
  only after the registry lock was released.
- `Container::close` never reaches `daos_cont_close` while a DFS mount of
  the container is still being unmounted, by a dropped `Dfs` or by a
  `Dfs::close` in another thread, or while a directory handle of the mount
  is still being released. It waits for the unmount and returns
  `Error::Busy` when it has not finished by the deadline, with
  `open_connections` giving the number of such mounts; when transactions
  of the container are open as well, the `Busy` reports those instead and
  `open_connections` is 0. In 0.1.0 a container close that overlapped the
  drop of the last `Dfs` could run `daos_cont_close` under the mount and
  leave the container unusable and not closed.
- A container connection with a DFS mount that could not be unmounted,
  with a mount or transaction dropped while the process could not be
  confirmed as its owner, or with a failed `daos_tx_close`, stays open for
  the rest of the process, together with its pool connection: `close`
  returns that error at once and before any `Busy`, no `daos_cont_close` or
  `daos_pool_disconnect` is attempted when its handles are dropped, a call
  that would make a new DFS mount on it returns the same error (a mount of
  it that is still live stays shared, and a mount whose `dfs_mount` was
  already admitted when the error appeared may complete, its retries on
  `ENOENT` included), and `Pool::close` and `destroy_container` for it stay
  `Error::Busy`.
- `Container::mount_dfs` on a connection that is being closed returns
  `Error::Closed` instead of a live mount that a newer connection to the
  same container made.
- The reason in a `Busy` from `Container::close` no longer depends on
  whether calls were running on the container at the deadline, and a reason
  that has gone by the deadline is not reported: the close is tried once
  more.
- A transaction that was closed is no longer looked at again when it is
  dropped.
- A `Busy` from `Container::close` whose mounts could not be examined by
  the deadline carries only `in_flight`, or no count.
- `Container::close` no longer holds the container while it waits for
  calls of its DFS mount. New calls of the container get `Error::Closed`
  while the close waits; new calls of the mount get it from when the close
  installs its hold, after its first successful process check of the
  mount, until it drops that hold on return (in 0.1.0 only while it waited
  on the mount itself); after a `Busy` each of them works again when it is
  still open and its last waiting close has returned.
- The result of `pthread_atfork` is checked; a failed installation is tried
  again later.
- Docs: in a refused fork child `library_info`, `is_available` and
  `init_report` answer with the parent's data when the parent's `init` had
  stored its report.
- The docs build without features (the crate-level text named
  `mock::MemDfs` as a link).
- `path::MAX_PATH` docs state the longest accepted normalised path:
  `MAX_PATH - 1` = 4095 bytes, as in `dfs_lookup`; tests at 4095 and 4096
  bytes.

### Tests
- `multi_engine_ec_objects` is split by class (`_ec_2p1` needs 3 engines,
  `_ec_4p1` needs 5) and uses `rd_fac` 1 at rank level; every multi-engine
  case skips with its reason when the pool spans too few engines, and the
  node-level redundancy case runs only with `RUST_DAOS_TEST_NODES` of 3 or
  more. The runner lists skips by reason.
- The `enumeration` case inserts 2,000 keys per class on 8 threads sharing
  one object (`RUST_DAOS_ENUM_KEYS` raises the count) and times each
  listing pass.

## [0.1.0] - 2026-11-18
### Added
- DFS client: connect, open/create, read_at, read_exact_at, write_all_at,
  size, metadata, create_dir(_all), remove_file/dir(_all), remove_all,
  read_dir, Writer, close with timeout.
- Pools and containers (`daos::pool`, `daos::cont`): connect, query, target
  query, list, create (POSIX through libdfs, other layouts through libdaos,
  with or without a label), open, query, properties, destroy, unnamed
  snapshots, `close` with timeout, `as_raw`.
- Objects (`daos::obj`): object ids, types and classes, an id allocator,
  update and fetch builders with single values and records, size probes,
  conditional flags, punch, key enumeration, `query_key`.
- Key-value objects (`daos::kv`) and arrays (`daos::array`).
- Transactions (`daos::tx`): `Tx`, the `Container::transaction` closure API
  with restart, snapshot transactions.
- `Dfs::container_handle`, `Dfs::pool_handle` and `Container::mount_dfs`:
  DFS and the object API share one pool and one container connection.
- Run-time loading of libdfs; libdaos is reached through it. Symbols are
  grouped: DFS and connect symbols are required at load, the others are
  reported as `Error::MissingSymbol` at first use. `LibraryInfo` reports
  names found only without their `*2` export and missing optional symbols.
- DFS integration suite passes against DAOS 2.8.1 and DAOS 2.6.4 systems;
  the 2.6.0 client library loads (I/O not run). The object, key-value, array
  and transaction API is tested on DAOS 2.8.1 (two engines, also with
  `RP_2` classes) and 2.6.4 (one engine) with non-redundant classes;
  three-way replication and erasure-code classes are offered and untested
  on multi-engine systems.
- Explicit `unsafe fn init` with an `InitReport` of the MR cache environment.
- Typed errors with DER names; conversion to `std::io::Error` keeping errno;
  `Error::BufferTooSmall`, `Error::Unsupported`, `Error::NotUtf8`;
  `is_tx_restart`, `is_busy`, `is_no_handle`.
- `Container::class_from_name` and `Container::class_name` (object classes
  through the container's own library or backend).
- Fork guard: every use in a fork child returns `Error::Forked`.
- One DAOS system per process, enforced with `Error::Conflict`.
- Directory handle cache, checked with `dfs_ostat` before creates and
  listings so that directories removed or recreated elsewhere are noticed.
- `mock` feature with the in-memory `MemDfs` (`MemDaos`) backend for DFS
  and the libdaos layer.
- MSRV 1.77.

### Changed
- `Dfs::connect` opens the pool and container itself and mounts with
  `dfs_mount` instead of `dfs_connect`; it opens existing containers only.
  Connect errors are `Error::Daos` with `op` `daos_pool_connect` or
  `daos_cont_open`, or `Error::Dfs` with `op` `dfs_mount`.
- Read-only and read-write connections to the same pool are allowed side by
  side (separate handles); the "one access mode per pool" conflict is gone.
- `Error::Daos` has a `target` field, `Error::Busy` the fields
  `transactions` and `open_connections` (open connections no longer count as
  `in_flight`); struct-like variants are `#[non_exhaustive]`.

### Known limitations
- Key enumeration of objects of an erasure-code class returns
  `Error::Unsupported`.
- Dropping a `ReadDir` early on a directory of an erasure-code class leaves
  enumeration memory allocated inside libdfs.
- No `Container::set_label`, named snapshots, event queues.

[Unreleased]: https://github.com/potatogim/rust-daos/compare/v0.2.1...HEAD
[0.2.1]: https://github.com/potatogim/rust-daos/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/potatogim/rust-daos/compare/v0.1.2...v0.2.0
[0.1.2]: https://github.com/potatogim/rust-daos/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/potatogim/rust-daos/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/potatogim/rust-daos/releases/tag/v0.1.0
