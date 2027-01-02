# Tests

| Binary | Needs | What |
|---|---|---|
| unit tests (`cargo test --lib`) | nothing | Error mapping, error classes (`abi/error-classes.txt`), 0.1 predicate answers (`abi/predicates-v0.1.0.txt`), ABI comparison with `abi/`, key encoding, builders, oid decoding |
| `mem_backend` | feature `mock` | DFS API over the in-memory backend |
| `mem_daos` | feature `mock` | Pool, container, object, KV, array and transaction API over the in-memory backend |
| `mem_eq` | features `mock` and `eq` | Asynchronous file, array, KV and single-value operations over the in-memory backend; no DAOS needed |
| `eq_alloc` | features `mock` and `eq` | Limits on the allocations of a write over the in-memory backend, with and without a queue |
| `process` | feature `mock` | Fork rules, each case in a subprocess |
| `fork_single` | feature `mock` | A backend made in a fork child of a process with one thread closes through a helper thread of its own |
| `dlopen_mock` | a C compiler | The dlopen path against the C mock pair in `tests/mock`, including the init state, the MR cache request, the strict option and, with feature `eq`, event queues through the loaded library |
| `real_daos` | `DAOS_POOL`, `DAOS_CONT` (POSIX); a C compiler for one case | DFS against a real DAOS system; with feature `eq`, file reads and writes through event queues |
| `real_daos_obj` | `DAOS_POOL` | libdaos layer against a real DAOS system; creates and destroys `rust-daos-test-*` containers |

## What was run

| Line | DFS | Pool, container, object, KV, array, transaction |
|---|---|---|
| 2.8.1 | Tested: full integration suite against a DAOS 2.8.1 system. | Tested on DAOS 2.8.1 (five engines in three fault domains) with non-redundant, replicated (`RP_2*`, `RP_3*`) and erasure-code (`EC_2P1G1`, `EC_2P1G2`, `EC_4P1G1`) classes, with redundancy factor 1 at rank level and 2 at node level. |
| 2.6.4 | Tested: full integration suite against a DAOS 2.6.4 system (2.6.4 client and server). | Tested on DAOS 2.6.4 (five engines in three fault domains) with the same classes and redundancy factors. |
| 2.6.5 and 2.8.0 | Tested: full integration suite against a system of the release with one engine. | The same; classes without redundancy only. |
| 2.6.0, 2.6.1, 2.6.2 and 2.6.3 | Tested in the same way. The calls that need 2.6.4 are checked to be refused. Layout verified by the ABI probe against the 2.6.0 headers. | The same. |

One engine holds no replicated or erasure-code object, so what is said below
about such classes was seen on 2.6.4 and 2.8.1 only.

The crate tells the lines apart by two functions it looks for at load
(`daos_reinit`, from 2.6.4, and `dfs_connect_snap`, from 2.8); two releases of
one line cannot be told apart. The calls added after 0.1:

| Calls | 2.8 | 2.6.4 and 2.6.5 | 2.6.0 to 2.6.3 |
|---|---|---|---|
| Consistency modes, `rename`, `rename_dir`, `file_type`, `read_dir_plus`, `layout`, `attributes`, `write_with` | Run against DAOS 2.8.1 (one, three and five engines) and 2.8.0 (one). | Run against DAOS 2.6.4 (one and five engines) and 2.6.5 (one). | Run against each release (one engine). |
| `create_dir_with`, `set_dir_defaults`, `ContainerCreate::hints` | Run against DAOS 2.8.0 and 2.8.1; an erasure-code class is accepted as the default of a directory. | Run against DAOS 2.6.4 and 2.6.5; an erasure-code default is refused. | Refused with `Unsupported`; run against each release. |
| `File::set_len`, `File::punch` | Run against DAOS 2.8.0 and 2.8.1. Sizes one byte past the start of a chunk are refused on every line. | Run against DAOS 2.6.4 and 2.6.5, with the same refusal. | Refused with `Unsupported`; run against each release. |
| Key listings of erasure-code objects (`Object::dkeys`, `akeys`, `Kv::keys`) | Run against DAOS 2.8.1 (five engines): `dkeys` with `EC_2P1G1`, `EC_2P1G2` and `EC_4P1G1`, `akeys` with `EC_2P1G1`, `Kv::keys` with `EC_2P1G1` and `EC_4P1G1`. | Run against DAOS 2.6.4 (five engines) with the same classes for each; not run on 2.6.5. | Refused with `Unsupported`. |
| `read_dir_plus` of erasure-code directories | Run against DAOS 2.8.1 (five engines) with `EC_2P1G1`. | Run against DAOS 2.6.4 (five engines) with `EC_2P1G1`; not run on 2.6.5. | Refused with `Unsupported`. |
| Conditions of updates and punches (`Cond`), `Kv::put_if_absent`, `Container::array_create` | Run against DAOS 2.8.1 (one, three and five engines) and 2.8.0 (one); on objects of `EC_2P1G1` with five engines, and with three of which one was excluded. | Run against DAOS 2.6.4 (one and five engines) and 2.6.5 (one); on objects of `EC_2P1G1` on 2.6.4 with five engines. | Run against DAOS 2.6.0 (one engine). |
| Event queues (feature `eq`): file, array, key-value and single-value operations | Run against DAOS 2.8.1 (one, three and five engines) and 2.8.0 (one). | Run against DAOS 2.6.4 (one and five engines) and 2.6.5 (one). | Run against each release (one engine). |

The object calls were run with replication (`RP_2*`, `RP_3*`), the
erasure-code classes `EC_2P1G1`, `EC_2P1G2` and `EC_4P1G1`, and redundancy at
rank and at node level, on DAOS 2.6.4 and 2.8.1 systems with five engines in
three fault domains. I/O through event queues was run there on files and
objects of `RP_2G1`, `RP_2GX`, `RP_3G1`, `EC_2P1G1`, `EC_2P1GX` and
`EC_4P1G1`.

One of the five engines was also killed while queues wrote to files. On
`RP_2G1` and `EC_2P1G1` no write failed and all data read back correctly; the
slowest of the writes in flight at that moment took 60 to 120 seconds. On
`SX` writes failed, the first of them with `EIO`; every submitted write
ended, `Eq::close` succeeded and `daos::shutdown` found nothing left open.

Other erasure-code classes are untested. The cases that need several engines
run only with `--ignored` (see below); the CI system has one engine and does
not run them.

Differences seen between the 2.6.4 and 2.8.1 runs, none of which needed a
change in the crate: `LibraryInfo::has_connect_snap` is false on 2.6;
with `CRT_MRC_ENABLE` unset, 2.6.4 sets `FI_MR_CACHE_MAX_COUNT=0` during
`daos_init` (client MR cache off for `ofi+tcp`) while 2.8.1 leaves it unset
(cache on), so `InitReport` warns only on 2.8 and on 2.6.5, which has the
default of 2.8; and libdfs maps
`DER_INPROGRESS` to `EIO` in 2.6 (`EINPROGRESS` in 2.8) and
`DER_NOTSUPPORTED` to `EIO` in 2.6.0 (`ENOTSUP` from 2.6.4), so callers
should not tell those cases apart by errno (from `daos_der2errno` in the
headers; not triggered by the suite).

## Running the suites against DAOS

The suites are part of `cargo test` and run where `DAOS_POOL` (for `real_daos`
also `DAOS_CONT`) is set. They need:

- DAOS 2.6.0 or newer, with `libdfs.so` on the loader path under that name,
  and the default system name `daos_server`;
- a pool for tests, with rank 0 in it, whose containers get redundancy factor
  0 by default. The first case of `real_daos_obj` destroys every container
  whose label starts with `rust-daos-test-`, also those of another run. In a
  pool shared with others set `RUST_DAOS_NAMED_FIXTURES=1` (see "A pool shared
  with others");
- for `real_daos` a POSIX container made for the run in the relaxed mode, the
  default (`daos container create tank posix --type POSIX`). The suite removes
  `/daos-crate-test` with everything in it, and makes a few entries beside it
  for a while.

`real_daos_obj` looks for `DAOS_CONT`, where it is set, in the list of the
pool: give the label, not the UUID. Each case runs in its own subprocess:

```sh
CRT_MRC_ENABLE=0 DAOS_POOL=tank DAOS_CONT=posix \
    cargo test --features eq --test real_daos
CRT_MRC_ENABLE=0 DAOS_POOL=tank \
    cargo test --features eq --test real_daos_obj
```

`real_daos_obj` creates containers labelled `rust-daos-test-<pid>-<case>` and
destroys each by the UUID its creation returned, also when a case fails, if
the system still answers. Cases that need the `daos` tool are skipped where it
cannot be run, or fail with `RUST_DAOS_REQUIRE_REAL=1`.

`CRT_MRC_ENABLE=0` is what the cases are started with. Three of them remove it
on purpose: `mr_stress_default_env`, `eq_mr_stress_default_env` and
`mr_stress_objects_default_env`. Where the memory-registration cache makes
trouble (see the README), leave them out by naming the cases to run.

Without `--features eq` the cases with event queues are not built.

| Variable | Meaning |
|---|---|
| `DAOS_SYS` | DAOS system name, for the cases that pass one; the full suites need the default system |
| `RUST_DAOS_EXPECT_DAOS` | Also check the behaviour of a version: `2.6` or `2.8`. On 2.6 give the exact release, such as `2.6.4`, for the MR cache variables, which differ between 2.6.4 and 2.6.5, and an exact release on both lines for `array_set_size_one_past_chunk_start` |
| `RUST_DAOS_SERVER_CLIENT_ENV` | The servers' `client_env_vars` as space-separated `NAME=VALUE` items, empty for none; needed with 2.6.0 to 2.6.4 |
| `RUST_DAOS_REQUIRE_REAL=1` | Fail when `DAOS_POOL` or, for `real_daos`, `DAOS_CONT` is missing, or when the `daos` tool cannot be run |
| `RUST_DAOS_NAMED_FIXTURES=1` | `real_daos_obj` only: remove nothing by label prefix and make no unlabelled container |
| `RUST_DAOS_TOOL` | The `daos` tool, default `daos` |
| `RUST_DAOS_SHOW_OUTPUT=1` | Print the output of every case |

`RUST_DAOS_REQUIRE_MOCK=1` makes the `dlopen_mock` cases fail instead of being
skipped when there is no C compiler.

`examples/bench` measures calls, queues and listings against a DAOS system,
and `tools/bench` makes the same blocking calls from C. Before its write parts
the program waits up to 300 seconds until every target has half its space
free, and fails when that does not come. The output file of the script must
not exist:

```sh
cargo run --release --features eq --example bench -- compare pool=tank
tools/bench/run.sh tank results.jsonl
```

## Error classes and the init state against real DAOS

`real_daos` and `real_daos_obj` check, next to the older predicates, the class
and scope of the errors a real system returns: an existing and a missing entry
(`Entry`), an unknown pool (`Pool`) and container (`Container`), the system
conflict (`Local`, `Runtime`), a write and a `create_dir` on a read-only mount
(`PermissionDenied`, `Entry`), conditional object updates and fetches
(`Object`) and the restarts of concurrent transactions (`TxRestart`, not
transient). `init_state_and_mr_cache` walks the init state around a real
`init` and checks the MR cache request launched with `CRT_MRC_ENABLE=0`:
`FI_MR_CACHE_MAX_COUNT` is `0` afterwards, and `UCX_RCACHE_ENABLE` is `n` on
DAOS 2.6.5 and 2.8 (also over a launcher value `y`). DAOS 2.6.0 to 2.6.4
do not write it: the launcher value `y` stays, and an unset variable stays
unset unless the servers' client variables fill it. The check of
`UCX_RCACHE_ENABLE` needs `RUST_DAOS_EXPECT_DAOS`: `2.8`, or the exact release
on 2.6 (`2.6` alone does not tell 2.6.4 and 2.6.5 apart, and the check is
skipped), and for 2.6.0 to 2.6.4 `RUST_DAOS_SERVER_CLIENT_ENV` with the
servers' `client_env_vars` (empty for none).

`stale_handle` verifies the DER value that libdaos returns for a closed
object cookie (`-1002`) with a raw C call; no `daos::Error` exists there.
`Error::class()` for that value is verified by the injected cases of the mock
tests. The crate cannot produce the error itself: closing an object handle
closes it only when the last clone goes.

## Real-DAOS tests on CI

The `real-daos` job in `.github/workflows/ci.yml` runs `real_daos` and
`real_daos_obj` for DAOS 2.6.4, 2.6.5, 2.8.0 and 2.8.1 on every push and pull
request (and, through `release.yml`, before a release). `old-daos.yml` does the
same for 2.6.0 to 2.6.3 once a month, or when started by hand. Both use the
steps of `real-daos.yml`, which start a single-engine DAOS system in a Rocky
Linux 9 container on the runner for each release:

- `ci/daos/Dockerfile`: DAOS server, agent, `dmg` and client packages from
  packages.daos.io (`gpgcheck=1` with the key published there, which must be a
  single key with a pinned fingerprint; the repo file is written in the
  Dockerfile, not downloaded) and a stable Rust toolchain; the base image is
  pinned by digest.
- `ci/daos/up.sh <image>`: on the host, checks for 1536 free 2 MiB hugepages
  and transparent hugepages `never` (DAOS 2.8 refuses to start otherwise) and
  stops with a message when either is missing, unless `DAOS_CT_HOST_PREP=1`
  lets it change them (CI sets it); then it starts the container
  (`--privileged`, on the default bridge network of Docker, with 2,000 ports for
  outgoing connections instead of the usual 28,000, see "The end of a process")
  and runs `ci/daos/start.sh` in it.
  `start.sh` writes the configuration (one engine, 2 targets, provider
  `ofi+tcp`, MD-on-SSD with a 4 GiB RAM tier and a 6 GiB file bdev, insecure
  transport, VMD off), formats, waits for the rank to join, starts the agent
  and creates pool `tank` (400 MB metadata, 3 GB data) and POSIX container
  `posix`. Settings a runner needs: `DAOS_TARGET_OVERSUBSCRIBE=1` (the runner
  shows 2 cores), `DAOS_MD_CAP=256` (the default 1 GiB pool service blob does
  not fit the file bdev), 1536 hugepages (DAOS 2.8 fails to allocate its DMA
  buffers with 1024), a network of the container's own (on some runners DAOS
  refuses the interface of the host) and `bdev_exclude` for the host's NVMe
  controllers (the runner's root disk is NVMe).
- `ci/daos/test.sh build|fork|real_daos|real_daos_obj`: builds and runs the
  suites with feature `eq` in the container with `RUST_DAOS_REQUIRE_REAL=1`,
  `RUST_DAOS_REQUIRE_EQ=1`, `RUST_DAOS_REQUIRE_OVERLAP=1`,
  `RUST_DAOS_EQ_LOG_DIR=/build/eq-logs`, `RUST_DAOS_EXPECT_DAOS` set to the
  DAOS release and `RUST_DAOS_SERVER_CLIENT_ENV` empty (`start.sh` gives the
  servers no client variables). `build` installs `gcc` in the container when
  it has no C compiler, for the probe library of `real_daos`. `fork` runs the
  fork detection unit tests (`cargo test --lib fork::tests::`) with
  `RUST_DAOS_REQUIRE_WIPE=1`. The output of every case is printed
  (`RUST_DAOS_SHOW_OUTPUT=1`), and after `real_daos_obj` the symbols the
  library exports are compared with `abi/symbols-installed.txt`. When a suite
  fails, the stacks of every process that crashed are printed from its core
  file, which `up.sh` makes the kernel write to `/var/cores` of the container
  (CI only: `DAOS_CT_HOST_PREP=1` changes `kernel.core_pattern` of the host).
- `ci/daos/down.sh`: stops DAOS, removes the container and puts back the host
  settings `up.sh` changed (see below). On failure the job uploads the server,
  engine, agent and client logs, and the core files with their programs, as
  `daos-logs-<version>`.

What this CI does not cover: one engine with one rank, so no replication,
erasure code or rebuild; the `ofi+tcp` provider only; insecure transport; the
tests run as root and as the pool owner, so nothing is refused by ownership or
an ACL, only writes on read-only mounts; `CRT_MRC_ENABLE=0` but for the three
cases that remove it; and MD-on-SSD on a file bdev only (no PMem, no real
NVMe).

The image is tagged `ghcr.io/potatogim/rust-daos-ci:<DAOS version>-<hash>`,
the hash covering `ci/daos/Dockerfile`, the only input of the image
(`ci/daos/image-tag.sh`; the scripts are mounted at run time). The tag does
not pin the DAOS and EPEL packages or the Rust toolchain, which are the
current ones when the image is built; `test.sh` updates the stable toolchain
before building. Only `.github/workflows/daos-image.yml` pushes the image,
from `main`. Other runs, a release too, pull that exact tag when it exists
and build the image themselves otherwise. The job runs a privileged container
and changes host hugepage settings, so it is meant for GitHub-hosted runners
only, never a self-hosted one.

### The same container locally

Needs Docker, root (or sudo) and about 8 GB of free memory. The container is
privileged and its DAOS server runs SPDK setup, which
skips the NVMe controllers `up.sh` puts in `bdev_exclude`; even so, do not
run it on a machine whose NVMe devices are in use (LVM, md, ZFS or other
mounted or claimed devices), and prefer a VM or a spare machine.

```sh
docker build --build-arg DAOS_VERSION=2.8.1 -t rust-daos-ci:2.8.1 ci/daos
# DAOS_CT_HOST_PREP=1 lets up.sh raise vm.nr_hugepages, set transparent
# hugepages to never and change kernel.core_pattern; without it the script
# only checks.
DAOS_CT_HOST_PREP=1 ci/daos/up.sh rust-daos-ci:2.8.1
docker exec rust-daos-ci /src/ci/daos/test.sh        # build and both suites
ci/daos/down.sh
```

Run `ci/daos/down.sh` also when `up.sh` failed: it removes a half-started
container, the file bdev and the changed host settings.

With `DAOS_CT_HOST_PREP=1`, `up.sh` writes each host setting it changes
(`vm.nr_hugepages`, transparent hugepages, `kernel.core_pattern`) with its
previous value to `target/daos-ct/host-state`, and `down.sh` writes those
values back and says so in its output. A second `up.sh` before `down.sh`
keeps the first saved values.

The file bdev and the logs go to `target/daos-ct` (`DAOS_CT_WORK`). The
container mounts its own hugetlbfs and has its own IPC namespace, so it
leaves no hugepage files or SysV shared memory on the host.

## The end of a process

The servers try to deliver the replies to a process that has ended for up to
two minutes, and a new process that gets its port takes them for its own. The
cases of `dlopen_mock` whose names begin with `exit_` or `later_functions_`
check that `exit` and a return from `main` wait for calls and queue operations
in progress, for five seconds at most, that other threads begin no call
meanwhile, that a function registered before `init` can still use DAOS and close
handles and queues, and that a fork child does not wait.

`exit_while_threads_read` (`real_daos`) starts 20 processes that each call
`exit` while six of their threads read, and wants exit status 0 from all. A
reply they leave behind would make a later case fail; the few ports of the
CI container make that likely. Such processes also crashed themselves when
mercury closed its network plugin at the end. `network_plugins_stay_loaded`
(`dlopen_mock`) checks without DAOS that a library with the name of such a plugin
stays loaded when the one who opened it closes it.

## Mount consistency

`mount_consistency_on_a_relaxed_container` (`real_daos`) mounts the test
container with each request and, in helper processes, with `DFS_USE_DTX`
set to `0`, `1`, `00` and `0` followed by a space. `balanced_container_mounts`
(`real_daos_obj`) makes a container with `daos container create --type POSIX
--mode balanced`: the default request mounts it with DTX and a relaxed
request gets `EPERM`. It needs the `daos` tool (`RUST_DAOS_TOOL`) and is
skipped without it, or fails with `RUST_DAOS_REQUIRE_REAL=1`.
`mount_flags_reach_libdfs` (`dlopen_mock`) reads the flags that the C mock
received at the last successful `dfs_mount` for the default, balanced and
read-only balanced requests, and for the default request on a container
created balanced, which takes two `dfs_mount` calls.

## Event queues through the C mock

With feature `eq`, the `eq_` cases of `dlopen_mock` and
`fork_child_refuses_queues` run the queue through the seven event queue
functions of `libdaos_mock`. A call of `dfs_read`, `dfs_write`,
`daos_array_read`, `daos_array_write`, `daos_kv_get`, `daos_kv_put`,
`daos_kv_remove`, `daos_obj_fetch` or `daos_obj_update` with an event is
checked when it is made and runs when the event completes: the mock reads and
writes the buffer, the scatter list, the array descriptor, the keys, the size,
the I/O descriptor and the event then, so memory that the crate freed too
early is touched after its free. The mock completes a running event when a
thread makes progress for its queue (inside `daos_eq_poll`, or inside
`daos_event_test` of any of its events), inside the submitting call, or on a
thread of its own after a delay; the cases use each. It aborts with a line on
stderr where the library would assert or corrupt memory, for example a second
thread inside one poll or a destroy while an event of the queue is
initialised. It counts the tests of an event by a thread other than the one
that made the last poll of its queue, apart from the one test by the thread
that launched it; failed tests count too, so only the poller may repeat a test
that failed. A waiting poll can be held inside the mock, so that a case makes
a test beside it for sure whatever the scheduling, also when the threads run
one at a time. `RUST_DAOS_EQ_OPS` sets the number of operations of the stress
parts (2,000 by default, at least 4; rounded down to a multiple of 4). The
variant built with `-DNO_EQ` lacks the seven functions;
`queue_functions_are_optional_at_load` loads it.

The CI job `valgrind` runs these cases under memcheck:

```sh
RUST_DAOS_REQUIRE_MOCK=1 RUST_DAOS_EQ_OPS=200 RUST_DAOS_CASE_TIMEOUT=1200 \
RUST_DAOS_CASE_WRAPPER_STATUS=99 \
RUST_DAOS_CASE_WRAPPER_CONTROL=eq_checker_reports_a_read_after_free \
RUST_DAOS_CASE_WRAPPER="valgrind -q --error-exitcode=99 --leak-check=full --errors-for-leak-kinds=definite --show-leak-kinds=definite --track-origins=yes --num-callers=40" \
    cargo test --features eq --test dlopen_mock -- eq_
```

`RUST_DAOS_CASE_WRAPPER` is split at white space and put in front of the
test binary for every case child; the helper processes a case starts
itself are not wrapped. A case fails when the checker reports an invalid
read or write, a use of uninitialised memory or memory definitely lost;
memory still reachable at the exit is not an error. The case named by
`RUST_DAOS_CASE_WRAPPER_CONTROL` reads freed memory on purpose and is
counted as passed only when its child ended with
`RUST_DAOS_CASE_WRAPPER_STATUS`, a number from 1 to 255 other than 77,
the status of a skipped case (any other value stops the run before the
first case); without the wrapper
(unset, empty or only blanks, for the runner and the case alike) it is
skipped. With
the wrapper set, the run fails unless that case ran and passed, so a
wrapper that is not applied cannot pass. `fork_child_refuses_queues` is
left out of the run by its name: its child ends with `_exit` and cannot
free what it holds.

## Event queues against a real system

With feature `eq`, `real_daos` has the `eq_*` cases: file reads and writes
through queues in both reaper modes (`eq_file_io`), refused submits
(`eq_file_refusals`), caller mode without polls for a while
(`eq_caller_mode_progress`), many queues (`eq_many_queues`), dropped
operations (`eq_abandon`), a close while writes run (`eq_close_while_busy`),
the MR cases through a queue (`eq_mr_stress_launcher_disabled`,
`eq_mr_stress_default_env`), `shutdown` with an open queue, a fork child,
and `eq_submit_beside_a_blocking_poll`. Each prints the statistics of each
queue, `claimed_at_submit` and `tests_beside_poll`, and checks that every
accepted operation was reaped and that no poll, test or finalisation
failed. `eq_cases_are_built` exists in every build: it fails without the
feature when `RUST_DAOS_REQUIRE_EQ=1` and is skipped otherwise.

With feature `eq`, `real_daos_obj` has `eq_array_io`: byte arrays and arrays
of 8-byte cells of class `S1` and `SX` through queues in both reaper modes, in
batches of 1, 64 and 256 operations submitted before the first wait
(operations may complete while a batch is submitted, so these are not verified
counts of operations in flight). Each write must succeed; each read of a batch
is compared in result and buffer with the blocking read of the same range, and
the bytes read must be the pattern written. A read past the end is compared in
result and buffer with the blocking read of the same range, and its counters
are checked: for a byte array the cells read and the short cells add up to the
length, an array of 8-byte cells has none. A length that is no multiple of the
cell is refused, and a write through a read-only handle is compared with the
blocking write on that handle, whose error the case prints. Like the cases of
`real_daos`, it checks that no symbol is missing, prints the context and the
`EqStats` of each queue, asserts the counters of each queue at its end
(`submitted` equal to the operations given an event, `completed + failed`
equal to it, `failed` 1 for the read-only write and 0 otherwise, no poll, test
or finalisation error, nothing stuck, in flight or abandoned) and checks
`queues_open` and `queues_leaked` after the last close.

It also has `eq_kv_io`: KV calls through queues in both reaper modes on
one object. Gets into a buffer that fits, one that is too small and an
empty one, on a present and on a missing key, are each compared with the
blocking `get_into` in result and buffer. The small put is checked by
comparing its stored value with that of the same value put by the
blocking call under another key; the 1 MiB put by a later get through the
queue and a blocking get. Each put must give its buffer back unchanged. A
remove of a present and of a missing key is compared with the blocking
remove in result only. The queue checks are those of `eq_array_io`, with
13 operations given an event per queue. The gets of the present key into
10 bytes and into an empty buffer must give `BufferTooSmall`, the other
gets their value or `None`; `failed` must be those 2, plus 1 when the
blocking remove of the missing key fails.

It also has `eq_single_value_io`: single values through queues in both
reaper modes on a `MultiHashed` and a `DkeyUint64` object. Each reaper
mode writes values of its own seeds, so data the other mode stored cannot
pass for its own. On each object the update is checked by comparing its
stored value with that mode's value and with the same value put by the
blocking call under another akey, and the 1 MiB update by a later fetch
through the queue and a blocking read. Fetches into a buffer
that fits, one that is too small and an empty one, on a present and on a
missing akey, are each compared with the blocking `get_single` in result
and buffer. Each update must give its buffer back unchanged. A dkey of 7
bytes on the integer-dkey object must be refused before the queue is
asked, with its buffer. The queue checks are those of `eq_array_io`, with
22 operations given an event per queue. The fetches of the present akey
into 10 bytes and into an empty buffer must give `BufferTooSmall` with the
size of the value, the other fetches their value or `None`; `failed` must
be those 4.

`eq_object_handles_close_late` submits 32 array writes and 32 KV puts
through a caller-mode queue, drops the other clones of both handles and
closes them, with no poll in between. Before each close it counts the
operations of that handle whose result is not there yet; when a handle has
none, the late close was not observed, and after its checks and its
cleanup the case is skipped with that reason instead of passed. Every
operation must complete with its result and give its buffer back, the
values are read back through new handles, the deferred work must be done
within 60 s with no new `deferred_release_errors`, and the close of the
case's container must be `Ok`. That close does not show that the helper
closed the handles, since `Container::close` closes the handles that are
left itself; the mock cases show that. `eq_container_close_while_busy`
submits 64 array writes of 1 MiB through a caller-mode queue and, with no
poll in between, closes the container with a zero timeout: `Ok`, or `Busy`
with `async_in_flight` above 0. After `Busy` a blocking read of 16 bytes
wholly past the end must read no cell (16 short cells, the buffer
unchanged), and once the write of the first MiB has completed and its bytes
were read back, another pattern is written over it through the queue, so
the case stores at most 64 MiB; a later close must be `Ok`, and the bytes
are read back through a new open. `eq_mixed_kinds_stress` runs four
threads, one per group of kinds (file, array, KV, single value), each
`max(2, RUST_DAOS_EQ_OPS / 4)` operations on one thread-mode queue, then
the same on one caller-mode queue with a fifth thread polling; the file
and the objects are in one POSIX container. A thread writes half its
operations, at most 8,192 (256 MiB written by the case at most), and the
rest are reads. It stores at most 1,024 ranges of 4 KiB (32 MiB for the case
at most) and writes in passes of one write per range; after each pass every
range is read back and compared with the value of that pass before the next
pass writes over it, so a write that stored nothing is seen. The reads left
over expect the last value written to their range, and an array read must
have no short cells. These cases make the queue checks of `eq_array_io`,
with no failed operation.

Variables: `RUST_DAOS_EQ_OPS`, the operations of the stress parts (2,000
by default). `RUST_DAOS_EQ_LOG_DIR`, a directory where each case writes a
client log of its own at level WARN (it sets `D_LOG_FILE` and
`D_LOG_MASK` itself); around every `Eq::new` the case reads what the log
gained and prints `context: own`, `context: shared` (DAOS logged that it
fell back to the global network context) or `context: unknown` (no log to
read). Nothing is asserted about it. `RUST_DAOS_REQUIRE_OVERLAP=1` makes
an undetermined result of `eq_submit_beside_a_blocking_poll` a failure
instead of a skip.

`eq_submit_beside_a_blocking_poll` asks whether a `daos_event_test` at
submit and a waiting `daos_eq_poll` of another thread on the same queue
work side by side. The suite builds `tests/mock/progress_probe.c` with the
C compiler (`CC`, default `cc`) into a probe library, and the case starts
two helper processes of the test binary. The measured one has the probe in
`LD_PRELOAD`, removes the variable from its own environment, binds the
probe after the library is loaded and before `daos::init`, and runs rounds
of 8 submitting threads on one thread-mode queue that polls with a slice
of 200 ms. The probe stands in front of `crt_progress_cond`, through which
both calls make progress, forwards every call unchanged to the function of
the loaded libcart, and counts the calls of two threads that were inside it
on one context at once, one a test and one a waiting poll. Each round
prints

```text
overlap: native <m>, spans <n> of <tests>, callbacks <c>, contexts <k>, queue context <own|shared|unknown>
```

`native` is that count; `spans` is `tests_beside_poll`, a sign of the load;
`callbacks` the callbacks seen on the context of the poll; the queue
context is `own` when the context of the poll differs from the global one
that DAOS reports. A round answers the question with `native` at least 10,
`spans` at least 100, two callbacks and an own context; otherwise up to two
more rounds run with larger operations. A round of operations of `s`
bytes makes `N` submits, `max(RUST_DAOS_EQ_OPS, 256)` for 64 KiB and at
most 512 for 1 MiB and 4 MiB: `min(N / 2, 32 MiB / s)` writes, each to a
region of its own, and reads that go over the written regions again and
again, each compared with the pattern. So every round can reach 100
spans, writes at most 32 MiB, and its file is removed before the next
one; `<tests>` is `N`. The plain process runs the same input without the
probe, and once more beside two threads that make blocking reads, each
of which must have read at least once by the time the last operation of
the queue completed, and prints `plain: spans <n> of <tests>` for each. Both
processes must pass. Without a C compiler, or when the probe cannot be
loaded or bound, or when no round answered, the case prints
`overlap: undetermined (<reason>)` and is skipped. The probe is loaded by
that one helper process only.

## Longer runs

The `enumeration` case of `real_daos_obj` inserts 2,000 keys per class on 8
threads sharing one object and times each listing pass;
`RUST_DAOS_ENUM_KEYS=20000` gives the long variant. The cases on the
memory-registration cache read into large buffers that are freed after each
read. `RUST_DAOS_MR_STRESS_ITERS` sets the rounds per thread: 12 by default in
`real_daos`, one file read each, and 8 in `real_daos_obj`, one read of an object
and one of an array each. `RUST_DAOS_MR_STRESS_THREADS` sets the threads in
`real_daos` (8).

## Containers made by the tool, and the ledger

`real_daos_obj` makes three containers with the `daos` tool, one in
`balanced_container_mounts` and two in
`container_left_by_a_failed_create_is_removed`. The tool's
standard output and error go to a file, not to a pipe, so the UUID it
prints is on disk as soon as the container exists; the tool gets the path
in `RUST_DAOS_TOOL_OUTPUT`. The UUID of a container is taken from what its
creation returned or printed, never from a list of the pool: a create that
printed no UUID fails the case and nothing is removed for it. With
`RUST_DAOS_FIXTURE_LEDGER` naming a file, the suite appends a line for each
step, each written in one call: `intent <label>` before a create through
the crate and `intent <label> <file>` before one by the tool, `made <uuid>
<label>` when the UUID is known, `gone <uuid>` after a destroy, and `never
<label>` when `container_left_by_a_failed_create_is_removed` saw that the
tool was refused before the real tool ran. The output files lie beside the
ledger; without it, in the directory of the test binary. A script that runs
the suite can destroy what a killed case left by these UUIDs. The two unlabelled
containers of `container_lifecycle` are not in the ledger; with
`RUST_DAOS_NAMED_FIXTURES=1` they are not made.

## Symbolic links

The crate creates no symbolic links. `links_types_and_layout` (`real_daos`)
builds a small tree with relative, absolute and dangling links in the local
temporary directory and copies it into the test container with `daos
filesystem copy`, which stores link values as they are. It needs the `daos`
tool like the case above. `links_to_the_parent_are_followed`,
`links_that_lead_up_twice`, `a_link_to_a_file_is_no_directory` and
`a_replaced_link_leads_to_the_new_directory` copy trees in the same way. The
second one has links by which `dfs_lookup` comes to a wrong directory. In the third
one a path goes on after a link to a file, where `dfs_lookup` can corrupt the memory.
The last one replaces a link of a live mount. The in-memory backend makes links
through its `dfs_open`, which the unit tests call directly.

## Moves

`rename_files_and_directories` (`real_daos`) moves files and directories on
a mount without a distributed transaction and on one that asks for it, and
prints what the system does where the documentation states a fact about
libdfs: what a reader opened on a replaced destination reads (nothing), what
`File::metadata()` returns through a handle opened before a move (`ENOENT`),
and whether a mount without a transaction can move and remove an entry that a
replace left (DAOS 2.6.4 and 2.8.1: `Error::Unsupported`, with the content
kept; the case then removes it through the other mount). On both mounts it
checks that the calls that create an entry leave such an entry alone.
`links_types_and_layout` adds moves through symbolic links.

`remove_dir_all_empties_every_file` (`real_daos`) removes a tree on both kinds
of mount and looks for data that is left in the objects of its files, which the
recursion of libdfs before DAOS 2.6.5 leaves.

## Other clients

In `clients_that_share_a_name` (`real_daos`) four threads and then four processes
create and remove files under one name again and again without a distributed
transaction. A removal can return `Ok`, `ENOENT` or `EAGAIN`, and the case prints
how often each came.
`a_moved_directory_is_left_alone` puts another directory in the place of one that
the mount has in its cache, and checks that changes go to the new one only.

## Resizing

`file_resize_and_punch` (`real_daos`) runs `set_len` and `punch` on a file
with chunks of 4 bytes and on one with the chunk size of the container. Before
DAOS 2.6.4 it checks on the first file that both are refused and change
nothing.
`array_set_size_one_past_chunk_start` (`real_daos_obj`) records what
`daos_array_set_size` does for a size one cell past the start of a chunk,
the reason for the sizes `File::set_len` refuses: with
`RUST_DAOS_EXPECT_DAOS=2.8.1` the result must be correct, with an older
release it must not be (the case prints size and bytes), and
without an exact release it is only printed.

## A pool shared with others

With `RUST_DAOS_NAMED_FIXTURES=1`, `real_daos_obj` touches only containers
it made in this run: `sweep_leftovers` removes nothing, and
`container_lifecycle` leaves out its two unlabelled containers. Every
container of the suite is destroyed by the UUID its creation returned.
`DAOS_CONT` of `real_daos` should then be a container made for the run.

## Fork detection

The unit tests in `src/fork.rs` and the `process` and `dlopen_mock` cases
check how a child is told apart from its parent. Children are made with
`fork` and, on Linux x86_64 and aarch64, with a raw `clone` system call (no
atfork handler runs there). Among them:

- `process`: `raw_clone_child_is_refused_on_every_call`,
  `fork_child_iterator_refuses_buffered_names` (more than one batch of
  names), `fork_child_iterator_refuses_the_final_batch`,
  `fork_child_of_a_failed_iterator_gets_none`.
- `dlopen_mock`: `raw_clone_child_is_refused_after_init`, and
  `fork_child_with_equal_pid_is_refused`, which runs a child with the same
  process id as its parent (PID 1 of a new nested PID namespace, inside a
  new user namespace). Where namespaces cannot be made it is skipped with
  the exit code and errno of the failed step (76: `unshare`, 78: `clone`).

The crate prefers a page the kernel clears in children (`MADV_WIPEONFORK`,
Linux 4.14 and newer) and falls back to comparing process ids. Cases that
need the page print a note and return where it is not available;
`RUST_DAOS_REQUIRE_WIPE=1` (set on CI) makes them fail instead. It does not
affect the namespace skip. Unit tests that change process-wide state (plain
mode, a failed pid read) run again alone in a child process of the test
binary.
`RUST_DAOS_TEST_PLAIN_PID=1` puts the unit tests in plain mode from the
start, with the process id read through `getpid`, for runs that can map
no page and have no raw system call for the process id.

## Cases that run only with `--ignored`

`real_daos_obj` cases named `multi_engine_*` need a DAOS system with more
engines than the single-engine CI system has; only `S1`, `SX`, `S2` and `S6`
of `multi_engine_eq_object_classes` need targets instead (1, 1, 2 and 6 in
use), which one engine can have. They are skipped unless the binary gets
`--ignored` (or `--include-ignored`):

```sh
CRT_MRC_ENABLE=0 DAOS_POOL=tank RUST_DAOS_SHOW_OUTPUT=1 \
    cargo test --features eq --test real_daos_obj -- multi_engine_ --ignored
```

Without the name `multi_engine_` the other cases run as well.

Without feature `eq`, `multi_engine_eq_object_classes` and
`multi_engine_eq_file_classes` are not built. Both leave out a class that the
pool is too narrow for, with a printed line that only
`RUST_DAOS_SHOW_OUTPUT=1` shows when the case passes;
`RUST_DAOS_REQUIRE_CLASSES=1` makes that a failure.
`multi_engine_ec_listing_complete` leaves classes out in the same way, and
there only the output tells.

Containers of these cases use `rd_fac` 1 at rank level (the default level,
node, has a single fault domain on one host). Each case reads the engine count
of the pool (`PoolInfo::nodes`) and is skipped, with the reason, when the pool
spans fewer engines than its class needs. `S1`, `SX`, `S2` and `S6` are the
exception: they need 1, 1, 2 and 6 targets in use
(`targets - disabled_targets`), also on one engine, and run in a container
with the default redundancy factor. The runner lists skipped cases by reason
at the end; a class left out inside a case that passed is not among them.

| Case | Needs |
|---|---|
| `multi_engine_rp2_objects` | 2 engines (`RP_2G1`, `RP_2GX`) |
| `multi_engine_rp3_objects` | 3 engines (`RP_3G1`, `RP_3GX`) |
| `multi_engine_ec_objects_ec_2p1` | 3 engines (`EC_2P1G1`); the object and a KV list their key, or return `Unsupported` where the crate does not offer that on the DAOS release |
| `multi_engine_ec_objects_ec_4p1` | 5 engines (`EC_4P1G1`); as above |
| `multi_engine_ec_listing_complete` | 3 engines; the group class `EC_2P1G2` in it 6 targets, `EC_4P1G1` 5 engines, each left out with a printed line otherwise |
| `multi_engine_ec_listing_attaches_memory` | 3 engines |
| `multi_engine_ec_listing_drop_drains` | 3 engines |
| `multi_engine_ec_listing_budget` | 3 engines |
| `multi_engine_ec_listing_groups` | 3 engines and 6 targets in use (`EC_2P1G2`) |
| `multi_engine_ec_listing_exact_fit` | 3 engines |
| `multi_engine_ec_listing_in_transaction` | 3 engines |
| `multi_engine_ec_directory_listing` | 3 engines, a C compiler and the DAOS headers |
| `multi_engine_largest_dkey_of_one_replicated_group` | 3 engines (`RP_3G1`) |
| `multi_engine_record_extent_on_erasure_code` | 3 engines (`EC_2P1G1`) |
| `multi_engine_key_query_merge_of_the_library` | 3 engines (`EC_2P1G1`) |
| `multi_engine_update_conditions_on_erasure_code` | 3 engines (`EC_2P1G1`); conditional updates, also in a transaction, and `array_create` |
| `multi_engine_directory_ec_defaults` | 3 engines (`EC_2P1G1` as the default of a directory on DAOS 2.8; refused on 2.6) |
| `multi_engine_container_redundancy_rank` | 2 engines, `rd_fac` 1 at rank level |
| `multi_engine_container_redundancy_node` | `rd_fac` 2 at node level: 3 engines on 3 nodes; runs only with `RUST_DAOS_TEST_NODES=3` (or more) |
| `multi_engine_eq_object_classes` (feature `eq`) | Array, KV and single-value round trips through a queue on `S1`, `SX`, `S2` and `S6` (1, 1, 2 and 6 targets, in a container with the default redundancy factor), `RP_2G1`, `RP_2GX` (2 engines), `RP_3G1`, `EC_2P1G1`, `EC_2P1GX` (3 engines) and `EC_4P1G1` (5 engines); prints the classes that ran. Arrays of 0 bytes to 16 MiB plus 1, and for each EC class of one cell minus 1, one cell and one stripe plus 1 (cells of 64 KiB); KV and single values of 1 byte, 4 KiB and 1 MiB |
| `multi_engine_eq_file_classes` (feature `eq`) | Files of `RP_2G1`, `RP_2GX` (2 engines), `RP_3G1`, `EC_2P1G1`, `EC_2P1GX` (3 engines) and `EC_4P1G1` (5 engines) written and read through a queue at depth 16, 0 bytes to 1 MiB plus 1 per operation, and once 16 MiB plus 1; the class of each file is compared with the one asked for |

The `multi_engine_ec_listing_*` cases and `multi_engine_ec_directory_listing`
list erasure-code objects and look at `Stats::enumerations_leaked`: every key
comes back at several batch sizes, lexical keys and akeys that are not
integers under integer dkeys are refused, a listing dropped after one batch
leaves nothing (also with two groups, and in a transaction), one with 9,000
keys is counted when dropped and freed by `finish`, and one that outlives its
container or mount is counted. A drop starts no call after 2 seconds, so on a
busy system one can be counted that would have ended a little later. The cases
accept a counted drop only when it took 2 seconds or longer, for at most 15 of
300 drops, and elsewhere try up to three times; they cannot tell a call that
failed that late from the time limit. The directory case builds
`tests/real/ec_dir.c` with the C compiler (`CC`, default `cc`) against the
installed client to make a directory of class `EC_2P1G1`, which the crate does
not do. Each case stores less than 2 MiB. Where the crate does not offer these
listings on the DAOS release, a case checks for `Unsupported` and is skipped
with `not offered on this line`; `RUST_DAOS_REQUIRE_EC_LISTING=1` makes that a
failure, as it does a C program that cannot be built. The two
`multi_engine_ec_objects_*` cases fail with the variable too when a listing is
refused; without it their object and KV must both be listed or both be
refused. The single-engine CI system skips them all.

For 0.2.2 all 21 `multi_engine_*` cases and all cases of both suites that run
without `--ignored`, the 18 `eq_*` cases among them, were run, and passed, on a
DAOS 2.6.4 and a DAOS 2.8.1 system; none was skipped. Each system had five
engines in three fault domains (two, two and one engine), with two targets per
engine, which `EC_2P1G2` needs, and a pool that spans all five. The 2.8.1
system kept its metadata on a file bdev (MD-on-SSD), the 2.6.4 system in memory
only. The runs had `RUST_DAOS_TEST_NODES=3`, `RUST_DAOS_REQUIRE_EC_LISTING=1`,
`RUST_DAOS_REQUIRE_CLASSES=1` and `RUST_DAOS_REQUIRE_EQ=1`. The pool had the
property `rd_fac:0`: the cases that name a class without redundancy need
containers whose default redundancy factor is 0.

0.2.3 changes the calls of the file system, `Container::array_create`, updates
with an insert condition, `Kv::put_if_absent` and transactions that start again. All
cases of `real_daos` and `real_daos_obj` that run without `--ignored` passed on DAOS
2.6.0, 2.6.4, 2.6.5, 2.8.0 and 2.8.1 with one engine each. Those of `real_daos` also
passed on DAOS 2.8.1 with three engines.

## Manual cases

Cases named `manual_*` change the DAOS system. They run only when the case is
named exactly and `RUST_DAOS_MANUAL=1` is set. `--ignored` alone does not select
them, and CI does not run them:

```sh
RUST_DAOS_MANUAL=1 DAOS_POOL=tank \
    cargo test --test real_daos -- manual_evicted_pool_handles --exact
```

`manual_evicted_pool_handles` needs a DAOS system of its own, on which a
temporary pool can be created, its handles evicted and the pool destroyed.
It is never run against a system that others use. It needs `dmg`
(`RUST_DAOS_DMG`, default `dmg`). The runner queries `DAOS_POOL` first, then
creates a pool with `dmg pool create`, stops when the new UUID is that of
`DAOS_POOL`, gives the new UUID to the case in `RUST_DAOS_MANUAL_POOL`, and
destroys that UUID after the case ended, failed or was killed at its time
limit. A pool that cannot be destroyed fails the case. No other pool is
evicted or destroyed.

The size arguments of the create come from `RUST_DAOS_MANUAL_POOL_ARGS`
(split at white space; default `--size=1G`). DAOS 2.8 refuses a pool whose
data tier is smaller than 1 GiB per target, so a system with a data tier
needs explicit sizes there. They are per engine: for two targets per engine
`RUST_DAOS_MANUAL_POOL_ARGS="--scm-size=200M --nvme-size=2GiB"` (`2G` is
2,000,000,000 bytes, which is too little).

The case keeps a pool view, a container view, a DFS mount and a key-value
object of the new pool, runs `dmg pool evict` on it, and checks: an object
call fails with `DER_NO_HDL`; `probe()` reports `PoolHandleGone` and the
three views read retired; a new connect has a higher generation, answers a
query and reads the file written before the eviction; children first, the
first explicit `Container::close` and `Pool::close` on the kept views
succeed; one pool was counted as retired and nothing is counted as open at
the end. The probe counters and the open counts in between are printed.
