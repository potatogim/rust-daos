# daos

A Rust client for DAOS: the DAOS File System (DFS, POSIX containers) and the
DAOS object, key-value, array and transaction APIs, with blocking calls and,
behind a feature, asynchronous I/O on DAOS event queues.

`daos` loads `libdfs.so` at run time with `dlopen` and reaches libdaos through
it. There is no build-time dependency on DAOS: the crate compiles on any Linux
(or other Unix) machine, inside manylinux wheels and on docs.rs, and reports a
clear error when the client libraries are absent.

This is an unofficial project and is not affiliated with or endorsed by the
DAOS Foundation or the daos-stack project. If the DAOS project would like to
take over the `daos` crate name, the maintainer will gladly transfer it.

Status: 0.2, early. The API may change in minor releases before 1.0.

The [API documentation][docs] has the details of every call. This page covers
installation, a first program, and what to know before using the crate.

## Installation

```sh
cargo add daos
```

| Feature | Adds |
|---|---|
| `mock` | [`daos::mock`][mock]: an in-memory backend, for tests without DAOS |
| `eq` | [`daos::eq`][eq]: asynchronous reads and writes on event queues (experimental) |

No feature is on by default; `cargo add daos --features eq` turns one on. The
crate needs Rust 1.77 or newer.

Nothing of DAOS is needed to build. To run, a program needs:

- the `daos-client` package (it ships `libdfs.so` and `libdaos.so.2`);
- a running `daos_agent` and access to a pool (and a POSIX container for DFS);
- `libdfs.so` on the loader path, or its location in `RUST_DAOS_LIBDFS` or
  `InitOptions::library_path`.

Targets: 64-bit Linux with glibc at run time. A statically linked musl binary
cannot `dlopen` a glibc library.

## Quick start

Files and directories. Replace `tank` and `data` with the names of a pool and
a POSIX container (`daos container create tank data --type POSIX` makes one).
The example makes a directory of its own and stops when the name is taken:

```rust,no_run
use std::time::Duration;

fn main() -> Result<(), daos::Error> {
    // First statement of main, before other threads exist (see "Initialisation").
    let report = unsafe { daos::init(&daos::InitOptions::default())? };
    for w in &report.warnings {
        eprintln!("daos: {w}");
    }

    let dfs = daos::Dfs::connect("tank", "data")?;
    dfs.create_dir("/daos-example")?;
    dfs.write("/daos-example/sample.bin", &[1, 2, 3, 4])?;

    // Positional read straight into the caller's buffer, no intermediate copy.
    let file = dfs.open("/daos-example/sample.bin")?;
    let mut buf = vec![0u8; file.size()? as usize];
    file.read_exact_at(&mut buf, 0)?;
    file.close()?;

    for entry in dfs.read_dir("/daos-example")? {
        println!("{}", entry?.path());
    }

    dfs.remove_file("/daos-example/sample.bin")?;
    dfs.remove_dir("/daos-example")?;
    dfs.close(Duration::from_secs(30))?;
    Ok(())
}
```

Objects, key-value and arrays, in a container that DFS does not use
(`daos container create tank objects`). Every `ids.next` gives a new object
id. To open the same object later or in another program, save its id
(`kv.id()`, `obj.id()`, `arr.id()`) and pass it to `cont.kv`, `cont.object` or
`cont.array_open`:

```rust,no_run
use daos::obj::{ClassHints, ObjectClass, ObjectType, OpenMode};

fn main() -> Result<(), daos::Error> {
    unsafe { daos::init(&daos::InitOptions::default())? };
    let cont = daos::Container::open("tank", "objects")?;
    let ids = cont.oid_allocator();
    let hints = ClassHints::default();

    let kv = cont.kv(ids.next(ObjectType::KvHashed, ObjectClass::UNKNOWN, hints)?, OpenMode::ReadWrite)?;
    kv.put(None, "model", b"resnet50")?;
    assert_eq!(kv.get(None, "model")?.as_deref(), Some(&b"resnet50"[..]));

    let obj = cont.object(ids.next(ObjectType::MultiHashed, ObjectClass::UNKNOWN, hints)?, OpenMode::ReadWrite)?;
    obj.put_single(None, b"sample-1", b"label", b"cat")?;

    let arr = cont.array_create(ids.next(ObjectType::Array, ObjectClass::UNKNOWN, hints)?, 1, 1 << 20)?;
    arr.write_at(None, 0, b"bytes")?;

    cont.transaction(daos::tx::TxMode::ReadWrite, |tx| kv.put(Some(tx), "epoch", b"2"))?;
    cont.close(std::time::Duration::from_secs(30))?;
    Ok(())
}
```

The [repository](https://github.com/potatogim/rust-daos) has more programs in
`examples/`: `ls`, `cat` and `put` for DFS, and `kv`, `object` and `array` for
the object API. Run them in a clone of it:

```sh
cargo run --example ls -- tank data /
echo hello | cargo run --example put -- tank data /dir/hello.txt
cargo run --example cat -- tank data /dir/hello.txt
cargo run --example kv -- tank objects
```

## Supported DAOS releases

One binary works with the client libraries of DAOS 2.6 and 2.8.

| DAOS | State |
|---|---|
| 2.8.0 and 2.8.1 | Tested with one engine; 2.8.1 also with five in three fault domains. |
| 2.6.4 and 2.6.5 | Tested with one engine; 2.6.4 also with five in three fault domains. |
| 2.6.0 to 2.6.3 | Tested with one engine. Resizing and punching files, directory classes and defaults, container hints, key listings of erasure-code objects and `read_dir_plus` of erasure-code directories return `Error::Unsupported`. |

The tests with five engines cover replicated classes (`RP_2*`, `RP_3*`) and
the erasure-code classes `EC_2P1G1`, `EC_2P1G2`, `EC_2P1GX` and `EC_4P1G1`.
Other erasure-code classes are offered and untested.
[tests/README.md](tests/README.md) lists which calls were run with which class
on which release.

## API overview

| Area | Items |
|---|---|
| Start | `init` (unsafe, once per process), `init_state`, `init_report`, `library_info`, `is_available` |
| Mount a POSIX container | `Dfs::connect`, `Dfs::connect_with(&ConnectOptions)`; `Container::mount_dfs`; [`Consistency`][Consistency], `Dfs::effective_consistency` |
| Files | `Dfs::open`, `create`, `open_with(&OpenOptions)`; [`File`][File]`::read_at`, `read_exact_at`, `write_all_at`, `size`, `set_len`, `punch`; `Dfs::writer` (implements `std::io::Write`) |
| Whole files | `Dfs::read`, `read_range_into`, `write`, `write_with(&CreateLayout)` |
| Directories | `Dfs::create_dir`, `create_dir_all`, `read_dir`, `read_dir_plus` (with metadata), `remove_file`, `remove_dir`, `remove_dir_all`, `remove_all` |
| Entries | `Dfs::metadata`, `try_metadata`, `exists`; `file_type`, `try_file_type` and `ReadDir::file_type_of` (no size query) |
| Moves | [`Dfs::rename`][rename], [`rename_dir`][rename_dir] |
| Placement | [`Dfs::layout`][layout], `File::layout`, `ObjectId::geometry`: object id, class and chunk size; `Dfs::create_dir_with`, `set_dir_defaults`, `ContainerCreate::hints`: classes of directories and new entries; `Dfs::attributes` |
| Pools and containers | [`Pool`][Pool]`::connect`, `query`, `list_containers`, `create_container`, `destroy_container`; [`Container`][Container]`::open`, `query`, `properties`, snapshots; `Dfs::container_handle`, `pool_handle` |
| Objects | `Container::object`; `Object::update` and `fetch` builders, `put_single`, `get_single`, `dkeys`, `akeys`, `punch`, `query_key` ([`daos::obj`][obj]) |
| Key-value | `Container::kv`; `Kv::put`, `get`, `get_into`, `remove`, `keys` ([`daos::kv`][kv]) |
| Arrays | `Container::array_create`, `array_open`; `Array::write_at`, `read_at`, `size`, `set_size`, `punch` ([`daos::array`][array]) |
| Transactions | `Container::transaction`, `tx`, `snapshot_tx`; `Tx::commit`, `abort`, `close` ([`daos::tx`][tx]) |
| Asynchronous I/O | `Eq`, `Op`, `Timeout` ([`daos::eq`][eq], feature `eq`) |
| Closing | `close` on `Dfs`, `Container`, `Pool`; [`close_all`][close_all], `shutdown`, `stats` |
| Lost handles | [`Dfs::probe`][dfs_probe], [`Container::probe`][probe]; `generation`, `is_retired`, `retire` |

## What to know before using it

### Initialisation

`daos::init` is `unsafe` because `daos_init` writes the process environment.
No other thread may read or write the environment while it runs, so call it
first in `main`. `Dfs::connect`, `Pool::connect` and `Container::open` never
initialise DAOS: without a completed `init` they return
`Error::NotInitialized`.

The crate never finalises DAOS, which stays initialised until the process
exits. The first successful connect fixes the DAOS system of the process;
another system is `Error::Conflict`.

In a Python extension, call `init` at import only when no other thread of the
process can read or write the environment meanwhile. The import alone does not
ensure that: the interpreter or another extension may have started threads.
For worker processes, see below.

### Processes and `fork`

DAOS does not survive `fork`. Start workers with spawn, or fork then exec, and
call `init` and connect in each worker, before it starts threads. A parent
that must fork workers without an exec leaves DAOS uninitialised until they
are forked.

In a fork child of an initialised process, connects and operations that call
DAOS on inherited handles return `Error::Forked`. Key iterators may still hand
out keys they had buffered. Dropping inherited handles does nothing in DAOS. A
child that shares its parent's memory (`vfork`, `CLONE_VM`) must not use the
crate before `exec`. The [crate documentation][processes] says how a child is
recognised and what is not covered.

### Multi-threaded processes and the MR cache

Multi-threaded processes that do not load MPI have hung or crashed inside the
fabric provider's memory-registration cache after freeing large buffers used
for reads. This was seen with the verbs provider and servers that pushed
`CRT_MRC_ENABLE=1` to clients. Set `CRT_MRC_ENABLE=0` in the environment that
starts the process (shell, `mpirun -x`, systemd unit, container spec) when you
use verbs or when the servers push that value. It costs a memory registration
per I/O. `InitReport::warnings` says when the cache appears to be on, and
`InitOptions::require_mr_cache_disabled(true)` makes `init` refuse unless the
value it finds before its own `daos_init` asks for the cache to be off. It
cannot tell how another component initialised libdaos earlier. The
[crate documentation][mr] has the details.

### Threads and async code

`Dfs`, `File`, `Pool`, `Container`, `Object`, `Kv` and `Array` are
`Send + Sync`; `Tx` and everything that borrows one is neither. These calls
block. From async code, call them inside `spawn_blocking`, or use an event
queue (below). Overlapping writes to the same range have no defined order.

Limit how many blocking calls run at the same time, for example to twice the
number of CPU cores the process may use. While it waits for its I/O, each call
drives the network library itself, and with many more calls than cores they
can hold each other up: in tests with 64 and 256 threads the throughput fell
to a few percent of its usual value in some runs. Plain libdfs calls slowed
down in a similar way. The blocking pool of an async runtime usually allows
far more threads than that. Operations of an event queue do not need a thread
each and did not show this.

### Connections and closing

`Dfs`, `Container` and `Pool` values share one pool and one container handle
per name and access mode. A pool or container given once by label and once by
UUID counts as two.

`close(timeout)` closes a connection for every value that shares it. It
returns `Error::Busy` when at the deadline calls still run, a transaction is
open, or a pool still has open containers. Dropping the last value closes
quietly.

At the end of a program:

1. Commit what is to stay, and close or drop every `Tx`. `commit` and `abort`
   leave the handle open, and a container does not close while one exists.
   `Container::transaction` closes its own. In rare cases after a restart it cannot,
   because libdaos could crash then, and the container does not close either
   ([`Tx::close`][tx-close]).
2. Wait for the writes of event queues and close each queue with `Eq::close`.
3. Call `daos::shutdown(timeout)`. It closes the pool and container handles
   that are left, with their DFS mounts, and refuses new connects from then
   on.

`shutdown` returns a `CloseReport`. The cleanup is complete when `timed_out`
is false, `remaining` equals `Remaining::default()` and `first_error` is
`None`. `daos::close_all(timeout)` returns the same report in a `Result` and
accepts new connects afterwards. A value in a `static` is never dropped, so
close it yourself.

Stop the threads that use DAOS, or wait for them, before the process ends. A
process that ends inside a DAOS call leaves the reply of the servers behind.
The servers try to deliver it for up to two minutes, and a new process of the
same node that gets the same port takes it for a reply to itself. In tests with
DAOS 2.6.4, 2.6.5 and 2.8.0 such processes found existing keys missing, got
errors such as `DER_CANCELED`, or crashed.

When `main` returns or `std::process::exit` is called, the crate therefore
lets no other thread begin a DAOS call, and waits for the calls and queue
operations in progress, at most five seconds. This cannot help a process that is
killed, that aborts or that calls `_exit`: start no DAOS process on its node
for two minutes afterwards if you can. Version 0.2.0 and older do not wait.

`daos::shutdown` waits as long as you allow. When it reports a complete
cleanup after a successful `init`, no call that uses a pool, container or
mount handle of the crate runs any more, and none can start later. When a call
does not end in time, for example because a server does not answer, the
cleanup stays incomplete, and the process ends beside that call. The
destructors of the C libraries then run while it goes on. The crate tries to
keep the network plugins of mercury loaded, whose code such a call can be
running, but another destructor may still free what the call uses.

The servers can forget a handle, for example after `dmg pool evict` or a long
network partition. libdaos calls then fail with `DER_NO_HDL` and DFS calls
with `EINVAL`, which has other causes too. `Error::may_be_stale_handle()` is
true for both. The crate never reopens a handle on its own: `Dfs::probe` or
`Container::probe` asks the servers. When the answer is
`Health::ContainerHandleGone` or `Health::PoolHandleGone`, connect again and
reopen the files or objects.

### Errors

`Error::Dfs` carries the errno of a libdfs call, `Error::Daos` the DER code of
a libdaos call. `Error::class()` gives the kind of failure (`NotFound`,
`NoSpace`, `TimedOut` and so on) for both, on DAOS 2.6 and 2.8. libdfs turns
several DER codes into one errno, so the class of a DFS error is the cautious
one: `EINVAL` is `InvalidInput` and `EIO` is `Other`. `Error::is_transient()`
says whether the same call may succeed later, not whether repeating a write is
safe. Match the struct-like variants with `..`: they can get new fields.

```rust,no_run
fn print_size(dfs: &daos::Dfs, path: &str) -> Result<(), daos::Error> {
    match dfs.metadata(path) {
        Ok(md) => println!("{} bytes", md.len()),
        Err(e) if e.is_not_found() => println!("absent"),
        Err(e) => return Err(e),
    }
    Ok(())
}
```

### Rules that protect data

- A move is atomic only on a mount with
  `effective_consistency() == EffectiveConsistency::Dtx`. Asking for
  `Consistency::Balanced` is not enough, because `DFS_USE_DTX=0` overrides it
  on a container created relaxed. Without DTX a failed file move can leave two
  names for one object, and removing one of them empties the file. Replacing a
  file and moving a directory are refused there.
- While a call creates, writes, removes or moves something, no other client may
  move, remove or replace the entry or the directories and links of its paths,
  put anything else under its name (for a move under both names, also when the new
  one is free), or change anything below a directory that is removed or moved. A
  call sends several requests, and DTX does not hold them together: it can return
  `Ok` for a new file that no path leads to, or remove or replace what has just got
  the name. A move with DTX can also go on for ever when another client moves
  something to the same new name or creates it (see the limitations below).
  [`Dfs`][dfs] has the rule, and [`Dfs::rename`][rename] tells what a move can do
  then.
- Before a file is removed or replaced, the last write through every open handle of
  it must have ended. A later one can return `Ok` although no path leads to the
  data.
- Replacing a file empties the old one, also for readers that have it open: they
  get no more data, and `Dfs::read` can return an empty file. The extended
  attributes of the old file are lost. [`Dfs::rename`][rename] has an example that
  publishes a file in one step, and says how to recover from a failed move.
- Do not read a file while another client removes, replaces or truncates it.
  The servers read each chunk on its own, on every mount, so a read can succeed
  with its full length and zeros in the place of what is gone already. The name
  can still be there then, and an unchanged size does not prove that the data is
  complete. When clients cannot agree on this, store a checksum with the data
  ([`File::read_at`][read_at]). The same holds for an `Array`.
- For some time after `rename` or `rename_dir` replaced an entry on DAOS 2.6 or
  2.8, another program that creates a file or directory of that name through
  libdfs can put an empty one in its place, and on a mount without DTX a
  removal empties the file and fails. This crate, from 0.2.2 on, checks the
  name first: `OpenOptions::create` opens the existing file, `create_new` and
  `create_dir` return `EEXIST`, or `ENOSPC` in a pool without free space for
  metadata, and removing or moving it without DTX is refused (see the limitations
  below). A call that empties an existing file
  still does so: `Dfs::create`, `Dfs::write`, `Dfs::write_with` and
  `Dfs::writer`, and an open with `truncate`.
- Do not empty or remove a file before its new content is stored. When the pool
  has no space for the data, both can succeed, and the write that follows fails
  with `ENOSPC`. An open that empties a file, and the methods that make one,
  first ask whether there is space for metadata, and leave the file alone when
  there is none. That cannot find every lack of space, and then such an open can
  fail after it has removed a part of the old content, see
  [`OpenOptions::truncate`][truncate]. So write the new content under another
  name first. On a mount with DTX put it in place with `rename`. Without DTX
  remove the old file then, and move the new one to the name. When either step
  returns an error, keep the new file and look at both names before you clean
  up: the old file can be empty already, the move can be done, or it can have
  left two names for one object, and then removing either empties the other.
  [`Dfs::layout`][layout] gives the same `object_id` for both in that case.
  [`Dfs::rename`][rename] has the steps and the recovery.
- A call belongs to a transaction only when it is given one, also inside the
  closure of `Container::transaction`: `Some(tx)` as the argument, `.tx(tx)`
  on an `update` or `fetch` builder, `dkeys_in`, `akeys_in` or `keys_in` for a
  listing. Without it the call takes effect on its own, and an abort does not
  undo it.
- The conditional inserts of DAOS 2.6 and 2.8 can overwrite a value that exists:
  a key counts as absent for them after one transaction has removed it and
  written it again. So the crate looks for the key itself, from 0.2.2 on. 0.2.3 uses
  such a request only after a look that did not find the key: in
  `Container::array_create` for every array, and in inserts that are given no
  transaction, except into objects of an erasure-code class and with
  `Object::update` into objects of a type that `ObjectType` does not name. It can
  still overwrite a value when, after the look, another client commits a transaction
  that removes the key, or tries to when there is none, and then writes it
  ([`Cond`][cond]). Versions before 0.2.2, and other programs that write to the same
  objects, can depend on these requests in every case.
- Transactions of several callers must not make the first write to an object, or to
  one of its shards, at the same time: an engine of DAOS 2.8.1 can end. Besides your
  own transactions this is about those that calls make for themselves: updates and
  punches with a condition on objects of an erasure-code class, inserts with
  `Object::update` into objects of a type that `ObjectType` does not name, punches of
  whole objects with several groups of shards, moves and removals with DTX, and in
  0.2.2 every other insert too. While the servers move shards, for example in a rebuild,
  it can also be a single write. [`daos::tx`][tx] tells how to keep them apart. In a
  directory of an erasure-code class or with several groups of shards this is about moves
  and removals without DTX too.
- Let only one caller at a time create an array with the same object id of an erasure-code
  class while a parity shard is missing. libdaos can make a transaction then, and two
  callers with different sizes can both succeed.
- `Container::transaction` runs its closure again when the transaction has to restart.
  Keep out of it what must not happen twice. Read first, then make the same writes in
  every run: to the same keys and the same ranges of records and cells, in the same
  order, with values of the same size. After a commit that asked for a restart, the
  crate refuses some other ones with `Error::Unconfirmed`, because libdaos of DAOS 2.6.0
  to 2.8.1 would store something else, crash or not return. The transaction can then
  only be closed. Two are refused also when every run makes the same ones:
  `Array::set_size`, and an array write or punch with several ranges that are not empty,
  or for more than one chunk, that has itself asked for a restart after a commit. In the
  place of this call and after it the next run can only punch akeys
  ([`Tx::restart`][restart]).
- The answer to a commit can be lost, in rare cases. So an error of a transaction does
  not always mean that nothing was stored: with `Error::Unconfirmed`, an error of a
  commit, most often `DER_TX_RESTART`, a timeout or one of the network, or, after a
  commit that DAOS answered with `DER_TX_RESTART`, any error of the restart or of a
  later run, this is not known. And when `Container::transaction` returns `Ok`, the
  value can be from another run of the closure than what is stored. An error with `op`
  `"daos_tx_close"` from the close that `Container::transaction` makes itself comes
  after a successful commit. With a `Tx` of your own look at the result of `commit`, not
  at the one of `close`. [`Container::transaction`][transaction] has the details.
- A read in a transaction does not see what the same transaction wrote. After a restart
  it can find what an earlier run wrote, when the answer to the commit of that run was
  lost.
- A fetch of records leaves the buffer untouched where nothing is stored, and
  so can a read of an array ([`daos::array`][array] says when). Zero the
  buffer first when that matters.
- An array opened with `array_open_with_attr` needs the cell and chunk size it
  was always used with. Other values corrupt the view of the data and cannot
  be detected.
- `Dfs::write` empties an existing file first, and a failed write can leave a
  part of the data. To keep the old content until the new one is complete,
  publish the file with `rename`.
- On DAOS 2.6.4, do not write a new version over a file of an erasure-code
  class with `Dfs::write`, `write_with`, `create` or `writer`, and do not
  shorten it. While fewer fault domains are left than one redundancy group has
  shards, the file can report a size up to the old one again, without an
  error. This can also happen to files that were shortened while every engine
  was there. Publish the new version with `rename`;
  [`File::set_len`][set_len] says more.
- `OpenMode::Exclusive` does not keep other writers out.
- Objects made through `Container` in a POSIX container are invisible to DFS,
  and a DFS consistency check may report or remove them. Use a container of
  their own.
- Listings of erasure-code objects and directories can return a key or name
  more than once.

## Asynchronous I/O (feature `eq`, experimental)

`daos::eq::Eq` is a DAOS event queue. It reads and writes files, arrays,
key-value pairs and single values. Each submit returns an `Op`, a future that
needs no runtime; `Op::wait` waits without an executor.

```rust,no_run
use std::time::Duration;

use daos::eq::{Eq, EqOptions, Waited};

fn main() -> Result<(), daos::Error> {
    unsafe { daos::init(&daos::InitOptions::default())? };
    let dfs = daos::Dfs::connect("tank", "data")?;
    let mut options = daos::OpenOptions::new();
    options.write(true).create_new(true); // fails when the name is taken
    let file = dfs.open_with("/daos-example.bin", &options)?;
    let eq = Eq::new(&EqOptions::new())?;

    // The buffer moves into the operation and comes back with the result.
    let mut op = eq.write_at(&file, vec![1u8; 4096], 0).map_err(|r| r.into_error())?;
    let written = loop {
        match op.wait(Duration::from_secs(60)) {
            Waited::Done(done) => break done.result,
            Waited::Pending(same) => op = same, // still running
            Waited::Lost(e) => break Err(e),
        }
    };
    written.and(eq.close(Duration::from_secs(60)))
}
```

In async code, `op.await?` gives a `Done`: the buffer in `buf` and the outcome
of the I/O in `result`, which is a `Result` of its own.
`op.timeout(duration).await` gives a `Waited` as above. Both need a queue that
reaps by itself, which is the default; with `Reaper::Caller` something else
has to call `Eq::poll` meanwhile:

```rust,no_run
use daos::eq::Eq;

async fn two(eq: &Eq, a: &daos::File, b: &daos::File) -> Result<usize, daos::Error> {
    let a = eq.read_at(a, vec![0u8; 4096], 0).map_err(|r| r.into_error())?;
    let b = eq.read_at(b, vec![0u8; 4096], 0).map_err(|r| r.into_error())?;
    // Both reads run now.
    let (a, b) = (a.await?, b.await?);
    Ok(a.result? + b.result?)
}
```

- Operations run in no order. Submit one that needs the result of another
  after that one has ended.
- Nothing can be cancelled. A timeout or a drop ends the wait, and the
  operation keeps its buffer and handles until DAOS completes it.
- Wait for every write whose outcome matters: nobody is told the error of an
  `Op` that was dropped.
- A queue takes 256 operations at a time by default
  (`EqOptions::max_in_flight`) and refuses more with `Error::QueueFull`.
  Opening a file is a blocking call.
- Close every queue with `Eq::close` before `daos::shutdown`, which does not
  close them.

A queue saves CPU time when several operations are in flight. Measured with
DAOS 2.8.1 on one small system, with 4 and more of them it used 2 to 67 times
less CPU time per operation than blocking threads (8 times in the median),
mostly at the same throughput. One operation at a time is no faster. The
[module documentation][eq] has the figures and the rules on buffers, wakers and
closing.

## Known limitations

DFS:

- `File::set_len` and `Array::set_size` refuse sizes one past the start of a
  chunk (`1`, `k * chunk_size + 1`) with `Unsupported`, and `File::punch`
  refuses a non-empty range that starts there: libdaos before 2.8.1 truncates
  wrongly at such a size, and the crate cannot tell which library has the
  correction.
- Symbolic links are neither created nor moved. The crate follows them in the
  directories of a path. A program that leaves this to libdfs can come to
  another file by the same path (see [paths][path]).
- With DTX, `rename` and `rename_dir` can go on for ever when another client, or
  another thread, puts an entry under the new name during the call and nothing had
  this name before. libdaos of DAOS 2.6.0 to 2.8.1 can then be unable to send the move
  (DAOS-20224), and the crate cannot end the call. Let clients that move something to
  one new name, or create it, do so one after the other.
- On DAOS 2.6 and 2.8, an entry that `rename` or `rename_dir` has put in place
  of an existing one can for some time be removed and moved only through a
  mount with DTX. On a mount without it these calls can return
  `Error::Unsupported`. The error says nothing about the content of a file. See
  the next item and [`Dfs::remove_file`][remove_file]. A recursive
  removal ends there: the entries it came to before are gone, also those of a
  directory put in place that way. On a default dfuse mount the removal of such a
  file returns `ENOENT` and leaves the name, but its content is gone.
  [`Dfs::rename`][rename] says how long this was seen to last.
  The defaults of such a directory cannot be set meanwhile, on any mount:
  `set_dir_defaults`, which needs DAOS 2.6.4 or later, returns `ENOENT`, or
  `ENOSPC` in a full pool.
- On a mount without DTX the request that checks the name of a file needs free
  space for metadata in the pool. When it fails with `ENOSPC`, a move fails with
  it, and a removal goes on without the check: if `rename` had put the file in
  place of another one a short time before, it is emptied, its name stays, and
  the call returns `Error::Unsupported`.
- The same request, also made before a move without DTX, sets the owning group
  that the file had. When another client changes the group or creates a new
  entry under the name at that moment, the entry can end up with the old group.
  Do not reuse a name for another group while its file is removed or moved, or
  use a mount with DTX.
- The balanced mode, which replacing a file and moving a directory need, is not
  tested much in DAOS and not meant for production before DAOS 3, as a DAOS
  developer writes in DAOS-20070.
- `effective_consistency` can answer `NoDtx` for a container created balanced
  on a DAOS release after 2.8.1, although the mount has DTX. Ask for
  `Consistency::Balanced` there.
- `remove_dir_all` and `remove_all` list a tree and remove its entries one by
  one on a mount without DTX and on DAOS 2.6. This takes more requests than the
  recursion of libdfs.
- Calls that only read can miss that another process has moved, removed or
  replaced a directory of their path: they find the old files under the old name
  until the handle of the old directory leaves the cache, which can take as long as
  the mount lives. Calls that are given a path to change resolve it every time, so
  they can work on another file than the one that was read. Set
  [`dir_cache_capacity`][dircache] to 0 when other processes do this to
  directories that this one reads. It is set when the mount is made: a connect
  that shares a live mount gets the cache of that one.
- The defaults of the container root cannot be changed after the container was
  created.

Objects:

- Key queries are passed on only where the answer of the library can be relied
  on; others return `Unsupported` ([`Object::query_key`][query_key] has the
  table).
- On objects of the key-value and array types a dkey has one value, whatever the name of
  the akey: another name leads to the same value. This is so for a dkey that was first
  made when the pool had the format of DAOS 2.6 or later. For an older one the name
  still counts, also after an upgrade of the pool, so use one name for the akeys. The
  servers refuse a single value in the place of records, and the reverse. An `update` or
  `fetch` takes one akey there, and `akeys_in` lists only in a snapshot transaction
  ([`daos::obj`][obj] says why).
- On erasure-code objects some key types cannot be listed (`Unsupported`):
  lexical keys, and akeys when only one of dkeys and akeys are integers.
  libdaos would return many keys more than once, or can end the process.
- libdaos keeps memory for a listing of an erasure-code object or directory
  until its end. A drop before that makes up to 64 more list calls, starting
  none after 2 seconds, and `finish` as many as it takes. What is left stays
  allocated until the process exits and is counted in
  `stats().enumerations_leaked`.
- These listings were not run while a shard of the object was lost or being
  rebuilt.

System:

- Until DAOS has excluded a lost engine from the pool, calls that need it can
  wait; in one test for up to two minutes. `Op::timeout` ends the wait for a
  queued operation, a blocking call has no limit. Only file writes through a
  queue were run while an engine was being lost, and never the loss of a
  second engine.
- libdaos 2.8.0 and 2.8.1 can end the process with a failed assertion in
  `reserve_grp_by_rf` when the pool has fewer usable targets than fault
  domains, counting the excluded ones. A pool with one target per fault domain
  gets there when it loses one. It can happen when libdaos chooses a class
  with as many groups as fit (`SX`, `*_GX`, the default of files) or one that
  needs more targets than are left: when an object id is generated, and when a
  file is created. A program that only reads can meet it in `Dfs::attributes`,
  in `Dfs::layout` of a directory, and at a mount with the balanced flag while
  `DFS_USE_DTX` turns DTX off, where neither the directory nor the container
  has a file class of its own. The crate cannot turn this into an error. The
  source of 2.6.5 has the same check in the same place, where it was not
  tried; 2.6.4 does not have it.
- Event queues have no asynchronous form of listings, metadata calls,
  transactions and connects, and an operation takes no transaction and no
  condition.
- A forced `destroy_container` can remove a POSIX container that a
  `create_container` is setting up, when the two calls run in different
  processes or do not name the pool and the container by the same strings.
- The MR cache state reflects the environment before this crate's `daos_init`.
  When another component initialised libdaos earlier, or the servers supply
  `CRT_MRC_ENABLE`, it can differ from what the library applied.

## Upgrading from 0.1

Signatures of 0.1 are unchanged. What can behave differently in a program that
is only recompiled:

- Key queries (`Object::query_key`, `max_dkey_u64`, `max_recx`) whose answer
  the library cannot be relied on for are `Error::Unsupported` and make no
  call. When nothing is found they return `None`; `max_dkey_u64` of an object
  without dkeys returned `Some(0)` before. The table at
  [`Object::query_key`][query_key] says which queries are passed on.
- `Array::set_size` refuses sizes one cell past the start of a chunk (`1` and
  `k * chunk_size + 1`) with `Unsupported`: libdaos before 2.8.1 keeps cells
  behind such a size and overwrites the last one that was to stay.
- `Object::punch_dkeys` with several keys works on a DAOS system, where 0.1
  failed with `DER_INVAL` and removed nothing. It is one call per key: when
  one fails, the keys before it are gone. Use a transaction, and abort it on
  an error, when all or none are to go.
- Key listings of erasure-code objects, which 0.1 refused, are offered on DAOS
  2.6.4 and newer. They can return a key more than once.
- Dropping a listing of an erasure-code object or directory before its end can
  make up to 64 more list calls.
- A default mount of a container created in the balanced mode works; it was
  `EPERM`.
- A libdaos call that fails with `DER_NO_HDL`, because the servers forgot a
  pool or container handle, marks the connection, and the next connect of the
  same name asks the servers and replaces it when they confirm the loss; 0.1
  kept returning the dead one. A DFS call marks nothing: a program that makes
  only DFS calls asks with `Dfs::probe`, which retires what is gone.
- `Error::Busy` has a new field, `async_in_flight`, and `Error` new variants.
  Both were declared `#[non_exhaustive]`, so matches keep compiling.
- The crate can start a helper thread, at the first `close_all` or `shutdown`
  and for the work of event queues. Without those calls and without feature
  `eq` it starts none.
- In the in-memory backend, reads in a transaction see committed data only, as
  in DAOS.

The [CHANGELOG](CHANGELOG.md) has the complete list.

Object ids saved by a program of version 0.1.0 or 0.1.1 need a look when it
made objects of type `MultiHashed` in POSIX containers, or `KvHashed` in
Python containers. One with `lo` 0 can be the superblock of DFS or the root
dictionary of PyDAOS. Versions from 0.1.2 on hand out no such id, but they
open a saved one like any other. Never punch or destroy such an object; the
entry of 0.1.2 in the CHANGELOG says how to move off it.

## Testing

A program that uses `daos` can test its code without DAOS. With feature
`mock`, `daos::mock::MemDfs` is an in-memory backend for `Dfs`, `Pool`,
`Container` and `Eq`, with faults, delays and pauses on demand:

```rust
use std::sync::Arc;

fn main() -> Result<(), daos::Error> {
    let mem = Arc::new(daos::mock::MemDfs::new());
    let dfs = daos::Dfs::connect_mock(mem.clone())?;
    dfs.write("/a/b.txt", b"hi")?;
    assert_eq!(dfs.read("/a/b.txt")?, b"hi");

    mem.fail_next("dfs_open", 5); // EIO
    assert_eq!(dfs.open("/a/b.txt").unwrap_err().raw_os_error(), Some(5));
    Ok(())
}
```

The tests of the crate itself run with `cargo test --all-features`, also
without DAOS. Unset `DAOS_POOL` and `DAOS_CONT` before: where they are set,
the suites for a DAOS system run as well, and these remove containers and
directories. [tests/README.md](tests/README.md) describes all of them.

## Scope

Not covered: unified namespace paths; ACLs, ownership, extended attributes and
symbolic links in DFS; container attributes and ACLs, renaming containers,
pool properties and named snapshots; extent maps; pool creation and other
management calls; handle sharing between processes; platforms other than Linux
at run time.

Other Rust DAOS bindings exist (`daos-rs`, `daoxide`); they wrap the object
API with link-time bindings and are licensed GPL-3.0.

## Roadmap

The plan, in this order and without dates. An item that fails its tests is
left out, and the limitation stays documented.

| Version | Content |
|---|---|
| 0.2.x | Fixes that leave the API as it is |
| 0.3 | Replacing a file in one step on every writable mount, with `rename`. Exchanging the entries of two names in one step. No name that some calls refuse afterwards, as `rename` leaves one today. Reads that notice when their file was removed meanwhile. Shortening of erasure-code files on DAOS 2.6 only on request. The cause in `Error::Unsupported` |
| 0.4 | An explicit restart of DAOS in a fork child, if it proves reliable; listings, metadata calls, opens and connects that run in the background and can be waited for with a time limit; a limit on blocking calls that run at once and a shutdown at the end of the process, both optional |
| 0.5 | Names that are not UTF-8; symbolic links, extended attributes, mode, owner and times; directory handles; several ranges in one read or write |
| 0.6 | Conditions for object and key-value operations of a queue, and transactions for these and array operations; attributes of pools and containers, container ACLs, extent maps, unified namespace paths |
| 1.0 | A stable API, `eq` included |

These need a change in DAOS first: cancelling an operation, named snapshots,
moving symbolic links on a mount with DTX, and the key types and key queries
for which libdaos can give a wrong answer or end the process. Several systems
per process and handles shared between processes wait until someone needs
them; an [issue](https://github.com/potatogim/rust-daos/issues) is the place
to say so.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

Declarations transcribed from the DAOS headers are covered by the
BSD-2-Clause-Patent license of DAOS; see
[LICENSE-THIRD-PARTY](LICENSE-THIRD-PARTY).

Contributions are accepted under the terms in
[CONTRIBUTING.md](CONTRIBUTING.md), including the Developer Certificate of
Origin sign-off.

[docs]: https://docs.rs/daos/0.2/daos/
[mock]: https://docs.rs/daos/0.2/daos/mock/
[eq]: https://docs.rs/daos/0.2/daos/eq/
[obj]: https://docs.rs/daos/0.2/daos/obj/
[kv]: https://docs.rs/daos/0.2/daos/kv/
[array]: https://docs.rs/daos/0.2/daos/array/
[tx]: https://docs.rs/daos/0.2/daos/tx/
[restart]: https://docs.rs/daos/0.2/daos/tx/struct.Tx.html#method.restart
[tx-close]: https://docs.rs/daos/0.2/daos/tx/struct.Tx.html#method.close
[transaction]: https://docs.rs/daos/0.2/daos/cont/struct.Container.html#method.transaction
[path]: https://docs.rs/daos/0.2/daos/path/#symbolic-links
[File]: https://docs.rs/daos/0.2/daos/struct.File.html
[Pool]: https://docs.rs/daos/0.2/daos/pool/struct.Pool.html
[Container]: https://docs.rs/daos/0.2/daos/cont/struct.Container.html
[Consistency]: https://docs.rs/daos/0.2/daos/enum.Consistency.html
[dfs_probe]: https://docs.rs/daos/0.2/daos/struct.Dfs.html#method.probe
[probe]: https://docs.rs/daos/0.2/daos/cont/struct.Container.html#method.probe
[close_all]: https://docs.rs/daos/0.2/daos/fn.close_all.html
[rename]: https://docs.rs/daos/0.2/daos/struct.Dfs.html#method.rename
[rename_dir]: https://docs.rs/daos/0.2/daos/struct.Dfs.html#method.rename_dir
[remove_file]: https://docs.rs/daos/0.2/daos/struct.Dfs.html#method.remove_file
[layout]: https://docs.rs/daos/0.2/daos/struct.Dfs.html#method.layout
[truncate]: https://docs.rs/daos/0.2/daos/struct.OpenOptions.html#method.truncate
[read_at]: https://docs.rs/daos/0.2/daos/struct.File.html#method.read_at
[query_key]: https://docs.rs/daos/0.2/daos/obj/struct.Object.html#method.query_key
[cond]: https://docs.rs/daos/0.2/daos/obj/struct.Cond.html
[set_len]: https://docs.rs/daos/0.2/daos/struct.File.html#method.set_len
[dircache]: https://docs.rs/daos/0.2/daos/struct.ConnectOptions.html#structfield.dir_cache_capacity
[dfs]: https://docs.rs/daos/0.2/daos/struct.Dfs.html
[processes]: https://docs.rs/daos/0.2/daos/#processes
[mr]: https://docs.rs/daos/0.2/daos/#known-issue-mr-cache-in-multi-threaded-processes
