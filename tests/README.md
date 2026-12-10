# Tests

| Binary | Needs | What |
|---|---|---|
| unit tests (`cargo test --lib`) | nothing | Error mapping, error classes (`abi/error-classes.txt`), 0.1 predicate answers (`abi/predicates-v0.1.0.txt`), ABI comparison with `abi/`, key encoding, builders, oid decoding |
| `mem_backend` | feature `mock` | DFS API over the in-memory backend |
| `mem_daos` | feature `mock` | Pool, container, object, KV, array and transaction API over the in-memory backend |
| `mem_eq` | features `mock` and `eq` | Asynchronous file reads and writes over the in-memory backend; no DAOS needed |
| `process` | feature `mock` | Fork rules, each case in a subprocess |
| `dlopen_mock` | a C compiler | The dlopen path against the C mock pair in `tests/mock`, including the init state, the MR cache request, the strict option and, with feature `eq`, event queues through the loaded library |
| `real_daos` | `DAOS_POOL`, `DAOS_CONT` (POSIX) | DFS against a real DAOS system |
| `real_daos_obj` | `DAOS_POOL` | libdaos layer against a real DAOS system; creates and destroys `rust-daos-test-*` containers |

## Error classes and the init state against real DAOS

`real_daos` and `real_daos_obj` check, next to the older predicates, the
class and scope of the errors a real system returns: an existing and a
missing entry (`Entry`), an unknown pool (`Pool`) and container
(`Container`), the system conflict (`Local`, `Runtime`), a write and a
`create_dir` on a read-only mount (`PermissionDenied`, `Entry`), conditional
object updates and fetches (`Object`) and the restarts of concurrent
transactions (`TxRestart`, not transient). `init_state_and_mr_cache` walks
the init state around a real `init` and checks the MR cache request launched
with `CRT_MRC_ENABLE=0`: `FI_MR_CACHE_MAX_COUNT` is `0` afterwards, and
`UCX_RCACHE_ENABLE` is `n` on DAOS 2.6.5 and 2.8 (also over a launcher value
`y`). DAOS 2.6.4 does not write it: the launcher value `y` stays, and an
unset variable stays unset unless the servers' client variables fill it.
That check needs the exact release in `RUST_DAOS_EXPECT_DAOS` (`2.6` alone
does not tell 2.6.4 and 2.6.5 apart, and the check is skipped) and, for
2.6.4, `RUST_DAOS_SERVER_CLIENT_ENV` with the servers' `client_env_vars`
(empty for none).

`stale_handle` verifies the DER value that libdaos returns for a closed
object cookie (`-1002`) with a raw C call; no `daos::Error` exists there.
`Error::class()` for that value is verified by the injected cases of the mock
tests. The crate cannot produce the error itself: closing an object handle
closes it only when the last clone goes.

## Real-DAOS tests on CI

The `real-daos` job in `.github/workflows/ci.yml` runs `real_daos` and
`real_daos_obj` for DAOS 2.6.4 and 2.8.1 on every push and pull request (and,
through `release.yml`, before a release). Each matrix entry starts a
single-engine DAOS system in a Rocky Linux 9 container on the runner:

- `ci/daos/Dockerfile`: DAOS server, agent, `dmg` and client packages from
  packages.daos.io (`gpgcheck=1` with the key published there, which must be
  a single key with a pinned fingerprint; the repo file is written in the
  Dockerfile, not downloaded) and a stable Rust toolchain; the base image is
  pinned by digest.
- `ci/daos/up.sh <image>`: on the host, checks for 1536 free 2 MiB hugepages
  and transparent hugepages `never` (DAOS 2.8 refuses to start otherwise) and
  stops with a message when either is missing, unless `DAOS_CT_HOST_PREP=1`
  lets it change them (CI sets it); then it starts the container (`--privileged --network host`) and runs
  `ci/daos/start.sh` in it. `start.sh` writes the configuration (one engine,
  2 targets, provider `ofi+tcp`, MD-on-SSD with a 4 GiB RAM tier and a 6 GB
  file bdev, insecure transport, VMD off), formats, waits for the rank to
  join, starts the agent and creates pool `tank` (400 MB metadata, 3 GB data)
  and POSIX container `posix`. Settings a runner needs:
  `DAOS_TARGET_OVERSUBSCRIBE=1` (the runner shows 2 cores), `DAOS_MD_CAP=256`
  (the default 1 GiB pool service blob does not fit the file bdev), 1536
  hugepages (DAOS 2.8 fails to allocate its DMA buffers with 1024), the agent
  pinned to the engine's interface (it offered `docker0` otherwise) and
  `bdev_exclude` for the host's NVMe controllers (the runner's root disk is
  NVMe).
- `ci/daos/test.sh build|fork|real_daos|real_daos_obj`: builds and runs the
  suites in the container with `RUST_DAOS_REQUIRE_REAL=1`,
  `RUST_DAOS_EXPECT_DAOS` set to the DAOS release and
  `RUST_DAOS_SERVER_CLIENT_ENV` empty (`start.sh` gives the servers no
  client variables); `fork` runs the fork detection unit tests
  (`cargo test --lib fork::tests::`) with `RUST_DAOS_REQUIRE_WIPE=1`.
  The output of every case is printed (`RUST_DAOS_SHOW_OUTPUT=1`), and
  after `real_daos_obj` the symbols the library exports are compared with
  `abi/symbols-installed-<release>.txt`.
- `ci/daos/down.sh`: stops DAOS, removes the container and puts back the
  host settings `up.sh` changed (see below). On failure the job uploads the
  server, engine, agent and client logs as `daos-logs-<version>`.

What this CI does not cover: one engine with one rank, so no replication,
erasure code or rebuild; the `ofi+tcp` provider only; insecure transport;
the tests run as root and as the pool owner, so no permission-denied paths;
`CRT_MRC_ENABLE=0`; and MD-on-SSD on a file bdev only (no PMem, no real NVMe).

The image is tagged `ghcr.io/potatogim/rust-daos-ci:<DAOS version>-<hash>`,
the hash covering `ci/daos/Dockerfile`, the only input of the image
(`ci/daos/image-tag.sh`; the scripts are mounted at run time). The tag does
not pin the DAOS and EPEL packages or the Rust toolchain, which are the
current ones when the image is built; `test.sh` updates the stable toolchain
before building. Only `.github/workflows/daos-image.yml` pushes the image,
from `main`. Other runs pull that exact tag when it exists and build the
image themselves otherwise; a release always builds it from scratch. The job
runs a privileged container on the host network and changes host hugepage
settings, so it is meant for GitHub-hosted runners only, never a self-hosted
one.

### The same container locally

Needs Docker, root (or sudo) and about 8 GB of free memory. The container
uses the host network: on a host that runs its own DAOS, pick other ports.
The container is privileged and its DAOS server runs SPDK setup, which
skips the NVMe controllers `up.sh` puts in `bdev_exclude`; even so, do not
run it on a machine whose NVMe devices are in use (LVM, md, ZFS or other
mounted or claimed devices), and prefer a VM or a spare machine.

```sh
docker build --build-arg DAOS_VERSION=2.8.1 -t rust-daos-ci:2.8.1 ci/daos
# DAOS_CT_HOST_PREP=1 lets up.sh raise vm.nr_hugepages and set
# transparent hugepages to never; without it the script only checks.
# On a host with its own DAOS: DAOS_PORT=10101 DAOS_FABRIC_PORT=31516
# DAOS_TELEMETRY_PORT=9291
DAOS_CT_HOST_PREP=1 ci/daos/up.sh rust-daos-ci:2.8.1
docker exec rust-daos-ci /src/ci/daos/test.sh        # build and both suites
ci/daos/down.sh
```

Run `ci/daos/down.sh` also when `up.sh` failed: it removes a half-started
container, the file bdev and the changed host settings.

With `DAOS_CT_HOST_PREP=1`, `up.sh` writes each host setting it changes
(`vm.nr_hugepages`, transparent hugepages) with its previous value to
`target/daos-ct/host-state`, and `down.sh` writes those values back and
says so in its output. A second `up.sh` before `down.sh` keeps the first
saved values.

The file bdev and the logs go to `target/daos-ct` (`DAOS_CT_WORK`). The
container mounts its own hugetlbfs and has its own IPC namespace, so it
leaves no hugepage files or SysV shared memory on the host.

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
functions of `libdaos_mock`. A call of `dfs_read` or `dfs_write` with an
event is checked when it is made and runs when the event completes: the
mock reads and writes the buffer, the scatter list and the event then, so
memory that the crate freed too early is touched after its free. The mock
completes a running event when a thread makes progress for its queue
(inside `daos_eq_poll`, or inside `daos_event_test` of any of its events),
inside the submitting call, or on a thread of its own after a delay; the
cases use each. It aborts with a line on stderr where the library would
assert or corrupt memory, for example a second thread inside one poll or a
destroy while an event of the queue is initialised. It counts the tests
of an event by a thread other than the one that made the last poll of its
queue, apart from the one test by the thread that launched it; failed tests
count too, so only the poller may repeat a test that failed. A waiting poll
can be held inside the mock, so that a case makes a test beside it for sure
whatever the scheduling, also when the threads run one at a time. `RUST_DAOS_EQ_OPS`
sets the number of operations of the stress parts (2,000 by default, at least
4; rounded down to a multiple of 4). The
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

## Symbolic links

The crate creates no symbolic links. `links_types_and_layout` (`real_daos`)
builds a small tree with relative, absolute and dangling links in the local
temporary directory and copies it into the test container with `daos
filesystem copy`, which stores link values as they are. It needs the `daos`
tool like the case above. The in-memory backend makes links through its
`dfs_open`, which the unit tests call directly.

## Moves

`rename_files_and_directories` (`real_daos`) moves files and directories on
a mount without a distributed transaction and on one that asks for it, and
prints what the system does where the documentation states a fact about
libdfs: what a reader opened on a replaced destination reads (nothing), what
`File::metadata()` returns through a handle opened before a move (`ENOENT`),
and whether a mount without a transaction can remove an entry that a replace
left (DAOS 2.8.1: `ENOENT`; the case then removes it through the other
mount). `links_types_and_layout` adds moves through symbolic links.

## Resizing

`file_resize_and_punch` (`real_daos`) runs `set_len` and `punch` on a file
with chunks of 4 bytes and on one with the chunk size of the container.
`array_set_size_one_past_chunk_start` (`real_daos_obj`) records what
`daos_array_set_size` does for a size one cell past the start of a chunk,
the reason for the sizes `File::set_len` refuses: with
`RUST_DAOS_EXPECT_DAOS=2.8.1` the result must be correct, with `2.6.4`,
`2.6.5` or `2.8.0` it must not be (the case prints size and bytes), and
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
atfork handler runs there). New cases:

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
engines than the single-engine CI system has. They are skipped unless the
binary gets `--ignored` (or `--include-ignored`):

```sh
DAOS_POOL=<pool> cargo test --test real_daos_obj -- --ignored
```

Containers of these cases use `rd_fac` 1 at rank level (the default level,
node, has a single fault domain on one host). Each case reads the engine
count of the pool (`PoolInfo::nodes`) and is skipped, with the reason, when
the pool spans fewer engines than its class needs. The runner lists skips by
reason at the end, so a skipped width is not counted as a pass.

| Case | Needs |
|---|---|
| `multi_engine_rp2_objects` | 2 engines (`RP_2G1`, `RP_2GX`) |
| `multi_engine_rp3_objects` | 3 engines (`RP_3G1`, `RP_3GX`) |
| `multi_engine_ec_objects_ec_2p1` | 3 engines (`EC_2P1G1`); key enumeration of the object and of a KV returns `Unsupported` |
| `multi_engine_ec_objects_ec_4p1` | 5 engines (`EC_4P1G1`); as above |
| `multi_engine_directory_ec_defaults` | 3 engines (`EC_2P1G1` as the default of a directory on DAOS 2.8; refused on 2.6) |
| `multi_engine_container_redundancy_rank` | 2 engines, `rd_fac` 1 at rank level |
| `multi_engine_container_redundancy_node` | `rd_fac` 2 at node level: 3 engines on 3 nodes; runs only with `RUST_DAOS_TEST_NODES=3` (or more) |

All seven were run, and passed, on a DAOS 2.6.4 and a DAOS 2.8.1 system of
five engines with one target each, in three fault domains (two, two and one
engine), with a pool that spans all five and `RUST_DAOS_TEST_NODES=3`. The
30 cases of `real_daos` and the 20 other cases of `real_daos_obj` passed on
the same systems. The 2.8.1 system kept its metadata on a file bdev
(MD-on-SSD), the 2.6.4 system in memory only. The pool had the property
`rd_fac:0`: the cases that name a class without redundancy need containers
whose default redundancy factor is 0.

## Manual cases

Cases named `manual_*` change the DAOS system. They run only when the case is
named exactly and `RUST_DAOS_MANUAL=1` is set, never with `--ignored` and
never on CI:

```sh
RUST_DAOS_MANUAL=1 DAOS_POOL=<pool> DAOS_CONT=<cont> \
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
needs explicit sizes there, for example
`RUST_DAOS_MANUAL_POOL_ARGS="--scm-size=200M --nvme-size=2G"`.

The case keeps a pool view, a container view, a DFS mount and a key-value
object of the new pool, runs `dmg pool evict` on it, and checks: an object
call fails with `DER_NO_HDL`; `probe()` reports `PoolHandleGone` and the
three views read retired; a new connect has a higher generation, answers a
query and reads the file written before the eviction; children first, the
first explicit `Container::close` and `Pool::close` on the kept views
succeed; one pool was counted as retired and nothing is counted as open at
the end. The probe counters and the open counts in between are printed.

The `enumeration` case inserts 2,000 keys per class on 8 threads sharing one
object and times each listing pass; `RUST_DAOS_ENUM_KEYS=20000` gives the
long variant.

Kept as a note for the release that adds key enumeration of erasure-code
objects: an exact-fit `DER_KEY2BIG` on an erasure-code object (the mocks
cover the rule itself).
