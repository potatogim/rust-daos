# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
Versions before 1.0 may change the API in minor releases. MSRV bumps are a
minor-version change and are listed here.

## [Unreleased]

## [0.2.0] - 2026-12-25
DFS gains renames, entry types without a size query, layouts, consistency
modes, resizing and per-directory classes; erasure-code objects can be
listed; errors are classified; every handle of the process can be closed in
one call. The experimental feature `eq` adds asynchronous I/O on DAOS event
queues. No signature of 0.1 changed; "Upgrading from 0.1" in the README
lists what can behave differently in an existing program.

### Added
- In-memory backend: `MemDfs::latency` (a delay for every call of one
  function), `MemDfs::capacity` (a limit on the bytes of file data, with
  `ENOSPC` beyond it), `MemDfs::bytes_read` and `MemDfs::bytes_written`,
  and `MemDfs::fail_after_partial` (a read or a write that fails after it
  handled the leading part of its data).
- `Stats::io` (`IoStats`, `IoCounts`): calls, errors, bytes requested and
  bytes of successful calls for file reads, file writes, array reads and
  array writes.
- Conditional punch: `Cond::PUNCH`, `Object::punch_dkey_with` and
  `Object::punch_akeys_with`. A punch takes `Cond::NONE` or `Cond::PUNCH`;
  a key that does not exist under `Cond::PUNCH` is the `DER_NONEXIST` of the
  library.
- `Object::query_recx`: the largest or smallest record extent of an akey
  that may be a byte akey, under an integer dkey that is found or given.
  Offered for the object types `DkeyUint64` and `MultiUint64`; which queries
  are passed on follows the rules of `query_key`.
- Error classification: `Error::class()` returns an `ErrorClass` (`NotFound`,
  `AlreadyExists`, `PermissionDenied`, `InvalidInput`, `NoSpace`, `TimedOut`,
  `Unreachable`, `Busy`, `TryAgain`, `TxRestart`, `StaleHandle`,
  `DataIntegrity`, `Unsupported`, `Interrupted`, `Closed`, `Forked`,
  `NotInitialized`, `Local`, `Other`). libdaos errors are classified by DER
  code and DFS errors by the errno libdfs returned, with separate tables: DFS
  turns several DER codes into one errno, so `EINVAL` is `InvalidInput`, `EIO`
  is `Other`, and `StaleHandle` and `DataIntegrity` are reported for libdaos
  calls only. A few DER codes are classified by their meaning where DAOS's
  errno says less or something else: `DER_CONT_NONEXIST` and
  `DER_METRIC_NOT_FOUND` are `NotFound`, `DER_SHMEM_PERMS` is
  `PermissionDenied`, and `DER_CONT_DESTROYING` is `Other` (servers return it
  before any permission check). `DER_INPROGRESS` reaches DFS callers as `EIO`
  on DAOS 2.6 (`Other`) and as `EINPROGRESS` on 2.8 (`TryAgain`).
- `Error::is_transient()` (timed out, unreachable, busy, try again,
  interrupted; a transaction restart is not transient), `is_timed_out()`,
  `is_no_space()`, and `may_be_stale_handle()` (`DER_NO_HDL`, or `EINVAL` from
  DFS, which cannot be told apart from other causes).
- `Error::scope()` returns an `ErrorScope` (`Runtime`, `Pool`, `Container`,
  `Mount`, `Entry`, `Object`, `Transaction`, `Local`): the layer of the call
  that failed. It does not show that the layers above still exist.
  `Error::missing_resource()` names the resource when the DER code itself
  does (`DER_CONT_NONEXIST`).
- `daos::init_state()` and `InitState` (`NotInitialized`, `Initializing`,
  `Ready`, `Failed`, `Forked`). The call takes no lock, loads nothing and can
  be used from any thread, also in a fork child and while another thread is
  inside `init`. In a fork child of a parent whose `init` completed, the
  state is `Forked`, `init_report()` returns the parent's report and
  `library_info()` the parent's library; of a parent whose `init` failed for
  good, the state is `Forked`, `init_report()` returns `None` and
  `library_info()` returns `Error::Forked`.
- `InitReport::mr_cache` (`MrCacheState::RequestedDisabled`,
  `RequestedEnabled`, `Unknown`): what `CRT_MRC_ENABLE` asked for before
  `daos_init`, read with the number rule of libdaos (a leading `+`, leading
  whitespace and negative numbers in range are accepted as libdaos accepts
  them). `InitReport::ucx_rcache_enable_after`.
- `InitOptions::require_mr_cache_disabled`: `init` returns
  `Error::InvalidArgument` before it loads the library and without calling
  `daos_init`, unless the observed request is `RequestedDisabled`. It checks
  the request this process observed, not what the provider ends up doing.
  The crate still never writes the environment.
- `Error::Busy::async_in_flight`: work that was admitted while the handle
  was open and finishes on another thread still holds it. 0 until such work
  exists.
- Generations and retirement: `Dfs::generation()`, `Container::generation()`
  and `Pool::generation()` give a number that each mount, container
  connection and pool connection gets when it is made, never reused in the
  process. `retire()` on each stops sharing that value: later connects of
  the key make a new one, while the retired one keeps working and is closed
  as before. `is_retired()` reads the flag up the chain (a mount of a
  retired container or pool reads retired). A retired pool or container
  gets no new container or mount (`Error::Closed`).
- `Container::probe()` and `Dfs::probe()` return a `Health` (`Ok`,
  `ContainerHandleGone`, `PoolHandleGone`): a container query and, when
  needed, a pool query tell whether the servers still know the handles; a
  handle found gone is retired. A libdaos call that returns `DER_NO_HDL`
  marks its connection, and the crate probes a marked connection once per
  request before it shares it or opens a child on it. Ordinary calls never
  probe.
- `daos::close_all(timeout)` and `daos::shutdown(timeout)`, with
  `CloseReport` and `Remaining`: close every pool and container handle of
  the process that can be closed within the timeout, children first, on a
  helper thread; handles in use or kept open for good stay open and are
  reported. While a call runs, and for good after `shutdown`, connects,
  opens and mounts return the new `Error::ShuttingDown` (class `Closed`,
  scope `Local`, not transient), also when they began before the call.
  `mock::MemDfs::close_all` and `shutdown` do the same for one in-memory
  backend.
- `daos::stats()` returns `Stats`: open pool and container handles and DFS
  mounts (`OpenCounts`, following the native results), own-flag
  retirements per level, probe rounds led and rounds that found their
  handle gone, how long the helper thread has run its job, and panics of
  `close_all` closes. It reads atomics only, takes no lock and claims
  nothing; all zero before `init`. `mock::MemDfs::stats()` for one
  in-memory backend.
- `mock::MemDfs::evict_pool_handles`, `evict_container_handles` and
  `evict_object_handles` (feature `mock`): the servers forget the open
  handles while their local records stay, as after an eviction.
- Mount consistency: `Consistency` (`Auto`, `Relaxed`, `Balanced`) as the
  field and builder `consistency` of `ConnectOptions` and `MountOptions`,
  `Dfs::requested_consistency()`, and `Dfs::effective_consistency()` with
  `EffectiveConsistency` (`Dtx`, `NoDtx`, `Unknown`): whether libdfs runs
  the namespace changes of the mount in a distributed transaction, derived
  after `dfs_mount` from the mode the container was created with, the mount
  flags and `DFS_USE_DTX` as libdfs reads it.
- libdfs functions that only some calls need are resolved one by one. The
  library loads without them, and a call that needs an absent one returns
  `Error::MissingSymbol` with its name and the libdfs path. The first is
  `dfs_query`; without it `effective_consistency()` is `Unknown`.
- Entry types without a size query: `Dfs::file_type(path)`,
  `Dfs::try_file_type(path)` (`None` for `ENOENT` and `ENOTDIR`) and
  `ReadDir::file_type_of(&entry)`, which uses the directory handle of the
  listing and the bytes of the listed name. One `dfs_lookup_rel` each; a
  symbolic link in the last component is reported as `FileType::Symlink` and
  not followed.
- `Dfs::rename(from, to)` for regular files and `Dfs::rename_dir(from, to)`
  for directories, inside one mount (`dfs_move`). Both paths are resolved by
  the crate, one component at a time and through symbolic links in their
  directories. A move onto the same entry returns `Ok` without a call; a
  file over a directory is `EISDIR`, a directory over anything but an empty
  directory `ENOTDIR` or `ENOTEMPTY`, a directory into itself `EINVAL`
  (compared by object id); a symbolic link as the source, or as the entry a
  file would replace, is `Unsupported`. A replace and every directory move
  need `effective_consistency() == Dtx`.
- `Dfs::layout(path)` and `File::layout()` return a `Layout` (object id,
  object class, chunk size, and for a directory its default classes for new
  entries) from `dfs_obj_get_info`. `Dfs::layout` follows symbolic links
  itself, also absolute ones below the root directory, which `dfs_lookup`
  refuses. `Dfs::attributes()` returns `DfsAttributes` from `dfs_query`:
  chunk size, classes, the creation mode and the hints of the container.
- `Dfs::write_with(path, data, &CreateLayout)`: `write` with an object
  class, chunk size and mode for a file the call creates. `CreateLayout` is
  built from `default()` and field assignment.
- `Dfs::create_dir_with(path, class)` for a directory whose own object has
  a given class, `Dfs::set_dir_defaults(path, &DirDefaults)` for the object
  class and chunk size of new entries of a directory, and
  `cont::ContainerCreate::hints` for creation hints. They need DAOS 2.6.4
  or newer; an erasure-code class as a directory default needs 2.8.
- `File::set_len(size)` and `File::punch(offset, len)` (`dfs_punch`): a
  hole inside the file reads as zeros, a range that reaches the end
  truncates, an empty range does nothing and makes no call, and a length of
  `u64::MAX` is `InvalidArgument`. They need DAOS 2.6.4 or newer.
- Class geometry without the library: `ObjectClass::redundancy()` returns a
  `ClassRedundancy` (`None`, `Replicated { copies }`, `ErasureCode { data,
  parity }`), `ObjectId::geometry()` a `Geometry` with the group count
  stored in the id, and `ObjectId::shards_per_group()` its projection.
- `Dfs::read_dir_plus(path)` returns a `ReadDirPlus`, an iterator of
  `(DirEntry, Metadata)` over `dfs_readdirplus` in batches of 128. A failure
  inside a batch is returned once and ends the iterator.
- `Stats::deferred_release_errors` and `Stats::deferred_pending`: failed
  releases of files whose release was deferred, and deferred work that waits
  for the helper thread.
- Feature `eq` (experimental): `daos::eq::Eq`, `EqOptions` and `Reaper`, an
  event queue that is created, closed and destroyed; the native destroy runs
  on the helper thread. With the loaded library and with the in-memory
  backend. Run against DAOS 2.6.4 and 2.8.1, also with replicated and
  erasure-code classes and while an engine was lost.
- Asynchronous file reads and writes (feature `eq`): `Eq::read_at`,
  `Eq::write_at`, `Eq::poll` and `Eq::stats`; `Op`, `Waited`, `Done`,
  `Rejected`, `Submit`, `OpId`, `IoBuf`, `IoBufMut` and `EqStats`.
- `Error::QueueFull { max_in_flight }`: a submit to a queue that holds its
  limit of operations. Class `TryAgain`, scope `Local`.
- `Stats::async_in_flight` and `Stats::async_abandoned`.
- `Op::timeout` and `Timeout` (feature `eq`): a future that resolves to
  `Waited::Pending` with the same operation when its deadline passes
  first. The deadline is fixed when `timeout` is called; the operation
  goes on.
- `EqStats::tests_beside_poll` (feature `eq`): the tests of an event at
  submit that ran beside a poll of the same queue that may wait.
- Asynchronous array reads and writes (feature `eq`): `Eq::array_read_at`
  and `Eq::array_write_at`, one range of whole cells and no transaction per
  operation, with the result and the counters of the blocking calls.
- Asynchronous key-value calls (feature `eq`): `Eq::kv_get`, `Eq::kv_put`
  and `Eq::kv_remove`, without a transaction or a condition, with the
  result of `Kv::get_into`, `Kv::put` and `Kv::remove`. An empty buffer
  given to `kv_get` asks for the size of the value.
- Asynchronous single values (feature `eq`): `Eq::fetch_single` and
  `Eq::update_single`, one dkey and one akey without a transaction or a
  condition, with the result of `Object::get_single` and
  `Object::put_single`. An empty buffer given to `fetch_single` asks for
  the size of the value.
- In-memory backend (feature `eq`): `MemDfs::hold_completions`,
  `complete_order`, `complete_inline`, `fail_completion`,
  `leave_unlaunched` and `queued_events`, `CompletionHold` and
  `CompletionOrder`.
- `Error::TimedOut { op }`: a native call that had not returned at the
  deadline goes on, and a later call returns its outcome. Class `TimedOut`.
- `Stats::queues_open`, `Stats::queues_leaked` and
  `Stats::queue_destroys_pending`, and `Remaining::queues`; they read 0
  without feature `eq`. In-memory backend: `MemDfs::open_queues`.
- Key listings of erasure-code objects: `Object::dkeys`, `akeys` and
  `Kv::keys` and their transaction forms, and `Dfs::read_dir_plus` of a
  directory of an erasure-code class, on DAOS 2.8 and on 2.6.4 and 2.6.5
  (run on 2.8.1 and 2.6.4). libdaos can return a key of such an object more
  than once. Older libraries return `Error::Unsupported` as before.
- `finish()` of `KeyIter`, `TxKeyIter`, `KvKeys` and `TxKvKeys`, and
  `Stats::enumerations_leaked`. libdaos keeps memory for a listing of an
  erasure-code object until the listing reaches its end, or the end of one
  group of an object with several. `finish` continues the listing until
  none is left. A drop before the end does the same for at most 64 calls,
  starting none after 2 seconds, and counts the listing when memory is left.
  Both make their calls outside a transaction, also for a listing in one.
- `finish()` of `ReadDir` and `ReadDirPlus`, which does the same for a
  listing of a directory whose object class is an erasure-code class.

### Changed
- The crate may start one helper thread ("daos-helper") per backend, at the
  first `close_all` or `shutdown`, or when it has deferred work for it.
- A file that is closed or dropped while an operation that outlives its call
  still uses it is released later, on the helper thread, when the last such
  operation ended; a failure of that release is counted in
  `Stats::deferred_release_errors` only. A `close_all` with time left also
  runs deferred work that has not run yet, after it tried every handle once.
- `close_all` and `shutdown` refuse new event queues and asynchronous
  submits while they run (after `shutdown`: for good) and report the queues
  that still exist; they do not poll, close or destroy them.
- The file and array counters of `Stats::io` also count asynchronous reads
  and writes, each operation once.
- An array, KV or object handle that is closed or dropped while an asynchronous
  operation uses it is closed later, after the last such operation completed: on the
  helper thread, or by a `Container::close` or `close_all` that runs first
  and reports the failure of that close itself. The helper thread also
  closes a container whose last user was such an operation.
  `Stats::deferred_release_errors` also counts a failed close of such an
  array, KV or object handle on the helper thread. `Container::close` returns `Busy` with
  `async_in_flight` while asynchronous operations on its handles run.
- The default mount (`Consistency::Auto`) calls `dfs_mount` once more with
  `DFS_BALANCED` when the first call returns `EPERM`, so a container created
  in the balanced mode mounts. A read-write request that libdfs refuses with
  `EPERM` for another reason gets the result of that second call. Every
  mount is followed by one `dfs_query`.
- `LibraryInfo::has_reinit` and `has_connect_snap` are no longer for
  information only: the crate tells the release line of the library from
  them and refuses directory classes, directory defaults and container
  hints on a library with neither (DAOS 2.6.0 to 2.6.3).
- A directory move (`rename_dir`) empties the directory handle caches of
  every mount of the process; the note on `ConnectOptions::dir_cache_capacity`
  now concerns moves by other processes only.
- The registry key of a mount includes the consistency request: a second
  request on one container is a second mount on the same container handle,
  with its own generation. `Container::close` unmounts all of them, and a
  container destroy holds off new mounts of every request.
- A container connection whose close by `close_all` panicked is kept open
  for good: later closes return `Busy` with all counts 0 at once, and
  neither a drop nor a release closes it. The last drop of a pool
  connection with such a container leaves the pool open as well.
- `Container::close` with more than one DFS mount in use: when the close
  returns `Busy`, or `Forked` from the check of a mount, this call has
  unmounted none of the mounts that have users. Once it has begun to unmount
  them and an unmount fails, the mounts unmounted before it stay unmounted,
  and this call does not try the later ones.
- `InitReport::warnings` decides with the number rule of libdaos. A
  `CRT_MRC_ENABLE` value that libdaos reads as 0, such as `00` or `+0`, no
  longer produces the warning about an enabled MR cache. A value that libdaos
  rejects, such as `0` followed by a space, now produces it. The warning texts
  are unchanged.
- Dropping a `ReadDir` early on a directory of an erasure-code class
  continues the listing for at most 64 calls of `dfs_iterate`, starting none
  after 2 seconds, so that libdaos frees the memory it keeps for it. That
  memory stayed allocated before. A listing it could not free is counted in
  `Stats::enumerations_leaked`.
- `Object::query_key`, `max_dkey_u64` and `max_recx` pass a query to the
  library only where its answer can be relied on, and are
  `Error::Unsupported` otherwise, without a call. The largest or smallest
  dkey is looked for only on an object without redundancy or a replicated
  one that has one group or at most two shards in all (`S2` is asked,
  `RP_2G2` and an `SX` object with three or more shards in its id are
  not); on one group whose id shows three or more
  shards or no number of shards, only without a transaction or in a
  snapshot transaction. An akey is not looked for under a given dkey, nor
  together with the extent. An erasure-code object answers only the
  largest extent of two given keys, and an id of a class the crate does
  not know is treated as one: it answers only that extent and is not
  searched for its dkey. In the other cases the library returns a key 0
  that does not exist, an akey it never wrote, an empty or order-dependent
  result, passes over a dkey that has the records, or leaves a transaction
  without its epoch. A query that looks for nothing (dkey given, no akey
  looked for, no extent) is passed on as before and fails with the
  `DER_INVAL` of the library. Where the dkey and the akey may be found
  together, the extent of exactly the pair found can be asked next with
  both keys given; it is `None` when that akey holds a single value, and a
  dkey further in with records under another akey is not found that way.
- The same three calls return `None` when nothing was found. With a real
  library, `max_dkey_u64` of an object without dkeys returned `Some(0)`
  before, and `max_recx` of keys without records `Some` of an empty extent.
- The in-memory backend answers a key query as the library does: nothing
  found is success with a dkey length of 0 or an empty extent, a given akey
  is looked at only when the akey or the extent is queried, and an extent
  is the whole run of consecutive records around the extreme index. That
  run joins records written by separate calls next to each other, where
  DAOS returns the extent of one write as it was stored: a start and a
  length seen on the backend are not what a real system returns for
  extents written one by one.
- In a transaction the in-memory backend reads committed data, or the
  snapshot of a snapshot transaction, as DAOS does: a fetch, a key listing,
  a KV get, an array read or size, a key query and the existence check of a
  conditional update or punch no longer see the changes staged in the same
  transaction. A write, `set_size` or punch of an array in a transaction
  changes its size at the commit, and not at all when the transaction is
  aborted.
- The in-memory backend keeps the size of an array as libdaos reads it:
  the end of the last cell that is left, so a punch of the last cells
  makes it smaller. `set_size` works as libdaos does: it shrinks only the
  chunks a read lists, which leaves a chunk that only the same
  transaction wrote, and writes a zero cell at the new end unless a read
  finds one there. A chunk is listed from its first write until a smaller
  size punches it as a whole; the first chunk and the chunk of the new
  end only lose cells and stay listed. When the zero cell cannot be
  allocated the call fails with `DER_NOMEM` and changes nothing. A punch
  does not make a chunk listed: libdaos lists a chunk whose only change
  was a punch, so a later `set_size` there also drops cells that a
  transaction wrote into it, which the backend keeps.
- In the in-memory backend a read of a byte array through a snapshot counts
  all cells as read, as libdaos does, when the highest cell of every fetch
  from the highest requested chunk holds data, and fills every hole with
  zeros then. Otherwise it counts by the latest size of the array and fills
  the holes below that size; libdaos can fill more of them.
- `Object::punch_dkeys` with several keys makes one call of the library per
  key, after it checked every key. libdaos punches one dkey per call, so the
  call failed with `DER_INVAL` on a real library before. It is not atomic
  outside a transaction.
- The in-memory backend refuses several dkeys in one native punch and the
  punch condition on an update or a fetch, as the library does.
- `Array::write_ranges`, `read_ranges` and `punch` hand the caller's range
  list to the library as it is when no entry is empty, and copy it only to
  drop empty entries.
- `Array::set_size` to a size one cell past the start of a chunk (`1`, and
  `k * chunk_size + 1` for the chunk size of the handle) returns
  `Error::Unsupported` after the handle and transaction checks, without a
  call, on every library, as `File::set_len` does. libdaos before 2.8.1
  keeps the rest of that chunk and writes a zero over the cell that was to
  stay; the call passed such a size on before. Size 0 and every other size
  are passed on as before.
- A request that joins a container probe of another thread while that
  thread is already asking the pool, and that holds a result for the same
  pool itself, concludes from that result and no longer waits for a second
  pool query.
- `Stats::probes_gone` counts a connection once, and only when a probe set
  its retired flag: two threads that conclude the same about one container
  count one, and a probe of a connection the caller retired before counts
  none.

### Fixed
- `Object::dkeys` and `Kv::keys` of an object spread over many groups (`SX`,
  for example) failed with `DER_IO` when 64 groups in a row held no key.
- A key listing whose buffer was too small ended with `BufferTooSmall` when
  twice the size was over `max_key_buffer`, also for a key that fits the
  limit. It now goes up to the limit.

### Unchanged on purpose
- `is_not_found`, `is_already_exists`, `is_permission_denied`, `is_busy`,
  `is_tx_restart` and `is_no_handle` answer exactly as in 0.1 for every DER
  code, errno and variant; a test compares them with a table recorded from
  0.1.0. `is_busy()` is true exactly when the class is `Busy`; `EAGAIN` and
  `EINPROGRESS` are `TryAgain`. Where a predicate and the class differ:
  `is_not_found()` is false for `DER_CONT_NONEXIST` and
  `DER_METRIC_NOT_FOUND`, `is_permission_denied()` is false for
  `DER_SHMEM_PERMS` and true for `DER_CONT_DESTROYING`, and `is_tx_restart()`
  is false for a DFS `ERESTART`.

### Known limitations
- Asynchronous I/O (feature `eq`) covers DFS file reads and writes, array
  reads and writes, KV gets, puts and removes, and fetches and updates of
  one single value, and cannot be cancelled. An array operation covers one
  range, a single-value operation one dkey and one akey; object operations
  take no transaction and no condition.
- The checks of `rename` and `rename_dir` are not atomic with the move: the
  caller keeps other writers away from the entries and directories involved.
  Without DTX a failed file move can leave two names for one object; the
  documentation of `rename` gives the recovery. Symbolic links are not
  moved, and nothing moves between mounts.
- A `rename` or `rename_dir` whose destination directory (or a directory
  above it) is removed or replaced by another client while the call runs
  can return `Ok` and leave the entry unreachable: a file moved by `rename`
  with and without DTX, and a directory moved by `rename_dir`, which needs
  DTX, with everything below it. The caller keeps other writers from
  removing those directories until the call returns.
- On DAOS 2.8.1 the name that a replace leaves (`rename` over a file,
  `rename_dir` over an empty directory) can be removed or moved only through
  a mount with DTX; a mount without it gets `ENOENT` although the entry
  exists.
- Calls that leave their path to libdfs return `EINVAL` when the path uses
  a symbolic link with an absolute value that is located in a subdirectory,
  and `ENOTSUP` when it follows a link whose value ends in `..`, at the
  end of a `read_dir` path or as a directory inside any such path (see
  "Paths and symbolic links" in the README). `layout`, `rename`,
  `rename_dir`, `read_dir_plus` and `set_dir_defaults` resolve their paths
  in the crate and are not affected.
- The defaults of the container root cannot be changed after the container
  was created (`set_dir_defaults` returns `Unsupported`), and
  `create_dir_with` refuses an erasure-code class; with `UNKNOWN` the
  directory inherits its class, as with `create_dir`.
- `File::set_len` to a size that is one byte past the start of a chunk
  (`1`, `k * chunk_size + 1`), and `File::punch` of a non-empty range that
  starts at such an offset, return `Unsupported` on every library: libdaos
  before 2.8.1 keeps the rest of that chunk and zeroes the byte that was to
  stay, and the crate cannot tell a corrected library from the others.
  `Array::set_size` refuses `k * chunk_size + 1` cells (and 1) for the same
  reason.
- On objects of an erasure-code class lexical keys, and akeys where only one
  of dkeys and akeys are integers, cannot be listed (`Unsupported`): libdaos
  would return many lexical keys, and integer akeys under other dkeys, more
  than once, and can end the process on other akeys under integer dkeys.
- Memory that libdaos keeps for an unfinished listing of an erasure-code
  object is freed only by continuing the listing. What a drop does not reach
  in 64 calls or 2 seconds, or after the container or mount was closed, stays
  allocated until the process exits.
- The MR cache state describes the request this process saw before its own
  `daos_init`. When another component initialised libdaos first, or the
  servers supply `CRT_MRC_ENABLE`, the value applied by the library can
  differ.

### Tests
- `real_daos_obj` gains eight `multi_engine_*` cases for listings of
  erasure-code objects and directories, run on DAOS 2.8.1 and 2.6.4.
- The JavaScript actions of the workflows run on Node 24, and all actions
  are pinned by commit.
- `manual_evicted_pool_handles` takes the size arguments of its pool from
  `RUST_DAOS_MANUAL_POOL_ARGS`, checks the retired and open counts and that
  a file written before the eviction is read through the new connection,
  and fails when its pool cannot be destroyed.
- `balanced_container_mounts` puts the UUID that `daos container create`
  printed under its cleanup before it checks the exit status, so a create
  that reports success and then fails leaves no container behind;
  `container_left_by_a_failed_create_is_removed` checks that with a wrapper
  around the tool.
- `real_daos_obj` destroys each of its containers by the UUID recorded at
  its creation. `RUST_DAOS_NAMED_FIXTURES=1` keeps the suite to those
  containers in a pool that others use: nothing is removed by label prefix,
  and `container_lifecycle` makes no unlabelled container.
- `multi_engine_eq_file_classes` writes and reads files of replicated and
  erasure-code classes through a queue, and `multi_engine_eq_object_classes`
  also runs `S1` and `SX` and more lengths. `RUST_DAOS_REQUIRE_CLASSES=1`
  makes a class that the pool cannot hold a failure.
- `eq_alloc` counts the allocations of a write over the in-memory backend,
  with and without a queue, and has a limit for both.
- The examples of the README are compiled as doc tests, and the one with an
  event queue is run.
- `examples/bench` (not in the package) measures calls, queues and listings
  against a DAOS system; `tools/bench` makes the same blocking calls from C.
- The real-DAOS job installs its Rust toolchain beside the build. Updating
  the one inside the image could fail on OverlayFS.
- All `multi_engine_*` and `eq_*` cases passed on DAOS 2.6.4 and 2.8.1
  systems of five engines with two targets each; `tests/README.md` describes
  them.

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

[Unreleased]: https://github.com/potatogim/rust-daos/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/potatogim/rust-daos/compare/v0.1.2...v0.2.0
[0.1.2]: https://github.com/potatogim/rust-daos/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/potatogim/rust-daos/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/potatogim/rust-daos/releases/tag/v0.1.0
