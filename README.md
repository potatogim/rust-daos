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

Scope: DFS files and directories, and the DAOS pool, container, object,
key-value, array and transaction APIs. These calls block; feature `eq`
(experimental) adds event queues for reads and writes of files, arrays,
key-value pairs and single values. Both layers share one pool and container
connection when used together. The client
libraries are loaded at run time, so nothing of DAOS is needed to build. The
crate is licensed MIT OR Apache-2.0. Other Rust DAOS bindings exist
(`daos-rs`, `daoxide`); they wrap the object API with link-time bindings and
are licensed GPL-3.0.

Status: 0.1, early. The API may change in minor releases before 1.0.

Supported DAOS client libraries:

| Line | DFS | Pool, container, object, KV, array, transaction |
|---|---|---|
| 2.8.x | Tested: full integration suite against a DAOS 2.8.1 system. | Tested on DAOS 2.8.1 (five engines in three fault domains) with non-redundant, replicated (`RP_2*`, `RP_3*`) and erasure-code (`EC_2P1G1`, `EC_2P1G2`, `EC_4P1G1`) classes, with redundancy factor 1 at rank level and 2 at node level. |
| 2.6.4 | Tested: full integration suite against a DAOS 2.6.4 system (2.6.4 client and server). | Tested on DAOS 2.6.4 (five engines in three fault domains) with the same classes and redundancy factors. |
| 2.6.0 to 2.6.3 | Loading verified with the 2.6.0 client (all symbols resolve, `daos_init` reached; no `daos_reinit` before 2.6.4); layout verified by the ABI probe against the 2.6.0 headers; I/O not run. | Declarations and prototypes verified by the ABI probe and the header check against the 2.6.0 headers; not run. |

Tested: the calls added after 0.1, by library line. The crate tells the
lines apart by two functions it looks for at load (`daos_reinit`, from
2.6.4, and `dfs_connect_snap`, from 2.8); two releases of one line cannot be
told apart.

| Calls | 2.8 | 2.6.4 and 2.6.5 | 2.6.0 to 2.6.3 |
|---|---|---|---|
| Consistency modes, `rename`, `rename_dir`, `file_type`, `read_dir_plus`, `layout`, `attributes`, `write_with` | Run against DAOS 2.8.1 (three and five engines). | Run against DAOS 2.6.4 (five engines). | Offered; not run. |
| `create_dir_with`, `set_dir_defaults`, `ContainerCreate::hints` | Run against DAOS 2.8.1; an erasure-code class is accepted as the default of a directory. | Run against DAOS 2.6.4; an erasure-code default is refused. | Refused with `Unsupported`. |
| `File::set_len`, `File::punch` | Run against DAOS 2.8.1. Sizes one byte past the start of a chunk are refused on every line. | Run against DAOS 2.6.4, with the same refusal. | Refused with `Unsupported`. |
| Key listings of erasure-code objects (`Object::dkeys`, `akeys`, `Kv::keys`) | Run against DAOS 2.8.1 (five engines): `dkeys` with `EC_2P1G1`, `EC_2P1G2` and `EC_4P1G1`, `akeys` with `EC_2P1G1`, `Kv::keys` with `EC_2P1G1` and `EC_4P1G1`. | Run against DAOS 2.6.4 (five engines) with the same classes for each; not run on 2.6.5. | Refused with `Unsupported`. |
| `read_dir_plus` of erasure-code directories | Run against DAOS 2.8.1 (five engines) with `EC_2P1G1`. | Run against DAOS 2.6.4 (five engines) with `EC_2P1G1`; not run on 2.6.5. | Refused with `Unsupported`. |
| Event queues (feature `eq`): file, array, key-value and single-value operations | Run against DAOS 2.8.1 (three and five engines). | Run against DAOS 2.6.4 (five engines); not run on 2.6.5. | Offered; not run. |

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

The cases that need several engines are in the suite and run only with
`--ignored` (see `tests/README.md`); the CI system has one engine and does
not run them. Other erasure-code classes are untested.

Differences seen between the 2.6.4 and 2.8.1 runs, none of which needed a
change in the crate: `LibraryInfo::has_connect_snap` is false on 2.6;
with `CRT_MRC_ENABLE` unset, 2.6.4 sets `FI_MR_CACHE_MAX_COUNT=0` during
`daos_init` (client MR cache off for `ofi+tcp`) while 2.8.1 leaves it unset
(cache on), so `InitReport` warns only on 2.8 (2.6.5 has the default of 2.8
in its source; it was not tested); and libdfs maps
`DER_INPROGRESS` to `EIO` in 2.6 (`EINPROGRESS` in 2.8) and
`DER_NOTSUPPORTED` to `EIO` in 2.6.0 (`ENOTSUP` from 2.6.4), so callers
should not tell those cases apart by errno (from `daos_der2errno` in the
headers; not triggered by the suite).

## Upgrading from 0.1

Signatures of 0.1 are unchanged. What can behave differently in a program
that is only recompiled:

- Key queries (`Object::query_key`, `max_dkey_u64`, `max_recx`) whose answer
  the library cannot be relied on for are `Error::Unsupported` and make no
  call. When nothing is found they return `None`; `max_dkey_u64` of an object
  without dkeys returned `Some(0)` before. The table under "Objects" says
  which queries are passed on.
- `Array::set_size` refuses sizes one cell past the start of a chunk (`1` and
  `k * chunk_size + 1`) with `Unsupported`: libdaos before 2.8.1 keeps cells
  behind such a size and overwrites the last one that was to stay.
- `Object::punch_dkeys` with several keys works on a DAOS system, where 0.1
  failed with `DER_INVAL` and removed nothing. It is one call per key: when
  one fails, the keys before it are gone. Use a transaction, and abort it on
  an error, when all or none are to go.
- Key listings of erasure-code objects, which 0.1 refused, are offered on
  DAOS 2.6.4 and newer. They can return a key more than once.
- Dropping a listing of an erasure-code object or directory before its end
  can make up to 64 more list calls.
- A default mount of a container created in the balanced mode works; it was
  `EPERM`.
- A libdaos call that fails with `DER_NO_HDL`, because the servers forgot a
  pool or container handle, marks the connection, and the next connect of the
  same name asks the servers and replaces it when they confirm the loss; 0.1
  kept returning the dead one. A DFS call marks nothing: a program that makes
  only DFS calls asks with `Dfs::probe`, which retires what is gone.
- `Error::Busy` has a new field, `async_in_flight`, and `Error` new variants.
  Both were declared `#[non_exhaustive]`, so matches keep compiling.
- The crate can start a helper thread, at the first `close_all` or
  `shutdown` or when a file is closed while an asynchronous operation uses
  it. Without those calls and without feature `eq` it starts none.
- In the in-memory backend, reads in a transaction see committed data only,
  as in DAOS.

The CHANGELOG has the complete list.

Object ids saved by a program of version 0.1.0 or 0.1.1 need a look when it
made objects of type `MultiHashed` in POSIX containers, or `KvHashed` in
Python containers. One with `lo` 0 can be the superblock of DFS or the root
dictionary of PyDAOS. This version hands out no such id, but it opens a saved
one like any other. Never punch or destroy such an object; the entry on
`alloc_oids` under "Fixed" in the CHANGELOG says how to move off it.

## Requirements at run time

- The `daos-client` package (it ships `libdfs.so` and `libdaos.so.2`).
- A running `daos_agent` and access to a pool (and a POSIX container for
  DFS).
- `libdfs.so` on the loader path, or its location in `RUST_DAOS_LIBDFS` or
  `InitOptions::library_path`.

Nothing is needed at build time. Targets: 64-bit Linux with glibc at run time.
A statically linked musl binary cannot `dlopen` a glibc library.

## Quick start

```rust,no_run
use std::time::Duration;

fn main() -> Result<(), daos::Error> {
    // First statement of main, before other threads exist (see "Initialisation").
    let report = unsafe { daos::init(&daos::InitOptions::default())? };
    for w in &report.warnings {
        eprintln!("daos: {w}");
    }

    let dfs = daos::Dfs::connect("tank", "data")?;
    dfs.write("/train/sample-0001.bin", &[1, 2, 3, 4])?;

    // Positional read straight into the caller's buffer, no intermediate copy.
    let file = dfs.open("/train/sample-0001.bin")?;
    let mut buf = vec![0u8; file.size()? as usize];
    file.read_exact_at(&mut buf, 0)?;

    for entry in dfs.read_dir("/train")? {
        println!("{}", entry?.path());
    }

    dfs.remove_all("/train")?;
    dfs.close(Duration::from_secs(30))?;
    Ok(())
}
```

Objects, key-value and arrays:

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

The `examples/` directory has `ls`, `cat` and `put` for DFS, and `kv`,
`object` and `array` for the object API:

```sh
cargo run --example ls -- tank data /
echo hello | cargo run --example put -- tank data /dir/hello.txt
cargo run --example cat -- tank data /dir/hello.txt
cargo run --example kv -- tank objects
```

## API overview

| Item | Purpose |
|---|---|
| `unsafe fn init(&InitOptions)` | Load libdfs, `daos_init`, `dfs_init`. Once per process. |
| `init_report()`, `library_info()`, `is_available()` | What was loaded and observed. |
| `Dfs::connect`, `Dfs::connect_with(&ConnectOptions)` | Mount a container (shared per pool and container). |
| `ConnectOptions::consistency`, `Dfs::requested_consistency`, `effective_consistency` | Ask for a consistency mode and read the one in effect (see "Consistency"). |
| `Dfs::open`, `create`, `open_with(&OpenOptions)` | Open files. |
| `File::read_at`, `read_exact_at`, `write_all_at`, `size`, `metadata` | Positional I/O on `&self`. |
| `File::set_len`, `punch` | Resize a file, punch a byte range (see "Resizing"). |
| `Dfs::writer` / `Writer` | Sequential writer, implements `std::io::Write`. |
| `Dfs::read`, `read_range_into`, `write`, `write_with(&CreateLayout)` | Whole-object helpers. |
| `Dfs::metadata`, `try_metadata`, `exists` | `stat`. |
| `Dfs::file_type`, `try_file_type`, `ReadDir::file_type_of` | The type of an entry without its size (see "Listing"). |
| `Dfs::create_dir`, `create_dir_all`, `read_dir`, `read_dir_plus` | Directories. |
| `Dfs::create_dir_with`, `set_dir_defaults(&DirDefaults)`, `ContainerCreate::hints` | Object class of a directory, defaults for its new entries, creation hints (see "Layout"). |
| `Dfs::remove_file`, `remove_dir`, `remove_dir_all`, `remove_all` | Removal. |
| `Dfs::rename`, `rename_dir` | Move a file or a directory inside the mount (see "Moving entries"). |
| `Dfs::layout`, `File::layout`, `ObjectId::geometry`, `Dfs::attributes` | Object id, class and chunk size of an entry; attributes of the container (see "Layout"). |
| `Dfs::close(timeout)` | Release every handle of the mount and unmount. |
| `Dfs::container_handle`, `pool_handle` | The connection a mount uses, for the object API. |
| `Pool::connect`, `query`, `list_containers`, `create_container`, `destroy_container` | Pools and container management. |
| `Container::open`, `query`, `properties`, `mount_dfs`, snapshots, `close` | Containers. |
| `Container::object`, `Object::update`/`fetch` builders, `put_single`, `get_single`, `dkeys`, `punch`, `query_key` | Objects (`daos::obj`). |
| `Container::kv`, `Kv::put`, `get`, `get_into`, `remove`, `keys` | Key-value objects (`daos::kv`). |
| `Container::array_create`, `array_open`, `Array::write_at`, `read_at`, `size`, `punch` | Arrays (`daos::array`). |
| `Container::tx`, `transaction`, `snapshot_tx`, `Tx::commit` | Transactions (`daos::tx`). |
| `Eq::read_at`, `write_at`, `array_read_at`, `array_write_at`, `kv_get`, `kv_put`, `kv_remove`, `fetch_single`, `update_single`; `Op`, `Timeout` | Asynchronous I/O (`daos::eq`, feature `eq`, see "Asynchronous I/O"). |
| `close_all`, `shutdown`, `stats` | Close every handle, refuse new connects for good, read counters (see "Closing everything"). |
| `generation`, `is_retired`, `retire` on `Dfs`, `Container`, `Pool`; `probe` on `Dfs`, `Container` | Find a handle the servers forgot and stop sharing it (see "When the servers forget a handle"). |

Paths are absolute inside the container and are given as `&str` (UTF-8);
names that are not UTF-8 can be listed but not addressed. They are
normalised: repeated slashes collapse, `.` is dropped, `..` resolves
lexically and never climbs above `/`. See `daos::path::normalize`. File
operations refuse a path that ends with `/`, `/.` or `/..`. `DirEntry::path`
replaces bytes that are not UTF-8 (lossy); `DirEntry::file_name` keeps the
exact bytes.

### Directory handle cache

Each mount caches up to `dir_cache_capacity` (default 1024) directory handles
from `dfs_lookup`, so that operations on `/a/b/c/f` do not resolve `/a/b/c`
every time. A handle refers to a directory object, not to its path. If another
mount or process removes that directory (and perhaps creates a new one with
the same name), libdfs still accepts creates through the old handle and the
new entries become unreachable. The crate therefore checks a cached handle
with one `dfs_ostat` (which compares the object ID of the entry) before every
create (`dfs_open` with `O_CREAT`, `dfs_mkdir`) and before `read_dir`, and
when another call through a cached handle reports `ENOENT` or `ESTALE`; a
stale handle is dropped and looked up again. Removals through the same mount
drop the affected entries directly.

Measured on a single-engine DAOS 2.8.1 test system (`ofi+tcp`, client and
server on one VM), 300 files at depth 5, per operation, with the cache versus
without it:

| Server storage | Creates | Stats | Whole-file reads |
|---|---|---|---|
| RAM SCM + file bdev | 516 to 586 us vs 884 to 1027 us | 261 to 277 us vs 759 to 852 us | 363 to 412 us vs 867 to 1058 us |
| MD-on-SSD (ram + file bdev with wal, meta, data) | 5810 us vs 6332 us | 237 us vs 817 us | 368 us vs 1063 us |
| DAOS 2.6.4, RAM SCM + file bdev | 515 us vs 1019 us | 234 us vs 853 us | 377 us vs 993 us |

A directory move through any mount of this process (`Dfs::rename_dir`)
empties the caches of all its mounts, so paths below the old name stop
resolving at once.

Remaining limit: a move of an ancestor directory by another process is not
detected. The cached handle still points at the moved directory, so paths
below the old name keep resolving to its new place until the handle leaves
the cache. Set `dir_cache_capacity` to 0 when other processes move
directories that this process uses.

### Listing

`Dfs::read_dir` returns names only, 1024 per `dfs_iterate` call; DFS does
not store the type next to the name. Two calls give the type of an entry
without the size query that `metadata` makes for a file:

- `Dfs::file_type(path)` and `try_file_type(path)` (`None` for a missing
  path) look the last component up in its parent directory.
- `ReadDir::file_type_of(&entry)` does the same through the directory handle
  of the listing, with the bytes of the name as listed, so it also answers
  for names that are not UTF-8. It accepts entries of its own listing only.

Neither follows a symbolic link in the last component: a link is
`FileType::Symlink`, also when its target is missing. Both need
`dfs_lookup_rel` in the loaded library.

`Dfs::read_dir_plus` returns each entry with its `Metadata`
(`dfs_readdirplus`), 128 per call: the lookups and size queries still happen
inside libdfs, but in one call per batch. How much that saves depends on the
system: in one measurement on DAOS 2.8.1 with three engines, 300 entries took
68 ms this way and 108 ms with one `metadata` call each; in another with
20,000 entries both took about 0.3 ms per entry, `file_type_of` half of that,
and the names alone 2 microseconds. When libdfs fails inside a batch, it has
already moved past it, so the iterator returns the error once and ends; list
again to retry. A directory whose own object class is an erasure-code class
is refused with `Unsupported` on a library older than DAOS 2.6.4.

### Paths and symbolic links

The crate creates no symbolic links, but a container may hold some. Most
calls hand their path to libdfs: `dfs_lookup` resolves the directory of the
path (for calls on a directory, the whole path) and follows links there.
That lookup returns `EINVAL` when it follows a link with an absolute value
that is located in a subdirectory: only a link in the root directory may be
absolute. So a call fails with `EINVAL` when such a link is used as a
directory inside its path, and `read_dir` fails when its path ends in one.
Relative values work, with one exception: a value that is `..` or ends in
`/..`. libdfs looks the value of a followed link up as a path of its own,
before it goes on to what comes after the link, and that lookup cannot end
on `..`. It returns `ENOTSUP`; in DAOS 2.6.4 and 2.8.1 it also returns
without closing the directory object it had opened, a small leak inside
libdfs per call (the container can still be closed afterwards on DAOS
2.8.1). So with `/a/b/up` holding the value `..`, `read_dir("/a/b/up")`
fails, and so does every call that uses the link as a directory inside its
path, such as `read_dir("/a/b/up/b")` or `metadata("/a/b/up/b/f")`.

`metadata`, `open` and the remove calls give the last component to a libdfs
function that does not follow it, so a link there is seen as a link
(`metadata(link)` is `FileType::Symlink`, also for a dangling one).
`Dfs::layout`, `rename`, `rename_dir`, `read_dir_plus` and
`set_dir_defaults` resolve their paths in the crate, one component at a
time, and follow links of both kinds in any directory, also links to a
directory above; all but the two moves follow the last component as well.

### Layout

`Dfs::layout(path)` and `File::layout()` return a `Layout`: the object id of
the entry, the object class of that object, the chunk size, and for a
directory the classes that new directories and new files in it get by
default (`None` for a file). The class is the one recorded in the object id,
with the real group count, so a file of class `SX` reports the number of
groups it got. `ObjectId::geometry()` decodes the id without the library:
redundancy (`ClassRedundancy::None`, `Replicated { copies }` or
`ErasureCode { data, parity }`), groups, and shards per group.
`ObjectClass::redundancy()` does the same for a class id.

```rust,no_run
fn describe(dfs: &daos::Dfs) -> Result<(), daos::Error> {
    let layout = dfs.layout("/data/model.bin")?;
    if let Some(g) = layout.object_id.geometry() {
        println!(
            "{:?}: {} groups of {} shards, chunks of {} bytes",
            g.redundancy, g.groups, g.shards_per_group, layout.chunk_size
        );
    }
    Ok(())
}
```

A new file gets its object class and chunk size from its directory or, when
the directory has none, from the container. `Dfs::write_with` (and
`OpenOptions::object_class` and `chunk_size` for an open) choose them for
one file:

```rust,no_run
fn replicated(dfs: &daos::Dfs, data: &[u8]) -> Result<(), daos::Error> {
    let mut layout = daos::CreateLayout::default();
    layout.object_class = Some(daos::ObjectClass::RP_2G1);
    layout.chunk_size = Some(4 << 20);
    dfs.write_with("/data/index.bin", data, &layout)?;
    assert_eq!(dfs.layout("/data/index.bin")?.chunk_size, 4 << 20);
    Ok(())
}
```

The layout applies only when the call creates the file; an existing file
keeps its class, chunk size and mode and gets new content. libdfs prepares
the object id for the requested class before it looks for the file, so a
class the pool cannot place fails the call also for an existing file, which
then keeps its content.

`Dfs::set_dir_defaults(path, &DirDefaults)` changes what new entries of one
directory get: the object class of new files and sub-directories, and the
chunk size of new files. Entries that exist keep what they have.

- A directory records one class. A create below it uses that class for a
  file and for a sub-directory before it looks at the container, and a new
  sub-directory starts with the defaults of its parent.
- libdfs sets class and chunk size with two calls. When the second fails,
  the first stays applied; the error names the failing call.
- `object_class: Some(ObjectClass::UNKNOWN)` records the directory class of
  the container. When the container has a directory class and a different
  file class, new files below the directory then get the directory class:
  the reset does not bring back separate defaults per kind. When the
  container has no directory class of its own, nothing is recorded and both
  kinds fall back to the container. `chunk_size: Some(0)` records the chunk
  size of the container.
- An erasure-code class is accepted on DAOS 2.8: new files get it, new
  sub-directories get the directory class of the container. On DAOS 2.6 it
  is refused with `Unsupported`, because 2.6.4 would use it for
  sub-directories as well.
- The defaults of the container root cannot be changed (`Unsupported`).
  Every mount keeps its own copy of them, and libdfs updates only the copy
  of the mount the change was made on, without a lock. They are what the
  container was created with: its classes, chunk size and hints
  (`ContainerCreate::object_class`, `chunk_size`, `hints`).
- Afterwards every mount of this process looks its directories up again;
  other processes use the old defaults until they do.

`Dfs::create_dir_with(path, class)` makes a directory whose own object has
the given class. That is the object that holds the entries, not a default
for them, and an erasure-code class is refused. `ContainerCreate::hints`
passes creation hints such as `"file:single,dir:max"` for the classes DFS
picks by itself. These three need DAOS 2.6.4 or newer (see the table under
"Tested").

`Dfs::attributes()` returns the attributes of the container as the loaded
library reports them (`dfs_query`): default chunk size and object classes,
the consistency mode it was created with, and its creation hints. DAOS 2.6
returns `ObjectClass::UNKNOWN` for a class that was not set; 2.8 fills an
unset directory or file class with the class the container would choose,
without regard to the hints. What an entry really got is in its `layout()`.

### Resizing

`File::set_len(size)` sets the size of an open file: a smaller size drops
the bytes behind it, a larger one extends the file with bytes that read as
zeros. `File::punch(offset, len)` removes a byte range:

| Range | Result |
|---|---|
| Inside the file | A hole that reads as zeros; the size stays. |
| Reaches or passes the end | The file is truncated to `offset`. |
| Starts at or after the end | Nothing. |
| Empty (`len == 0`) | Nothing, and nothing is sent to libdfs. |
| `len == u64::MAX` | `InvalidArgument`: libdfs reads that length as "set the size"; use `set_len`. |

Refused sizes. libdaos before 2.8.1 (2.6.4, 2.6.5 and 2.8.0) does not
truncate correctly to a size that is one byte past the start of a chunk
(`1`, and `k * chunk_size + 1`): it keeps the rest of that chunk and writes
a zero over the byte that was to stay. No function or version number tells
a corrected library from the others, so `set_len` refuses these sizes with
`Unsupported` on every library, and `punch` refuses a non-empty range whose
`offset` is such a size, because libdfs decides inside the call whether the
range truncates. Every other size, and size 0, is offered. The chunk size
of a file is in its `layout()`; with the default of 1 MiB the refused sizes
are 1, 1048577, 2097153 and so on. `Array::set_size` refuses
`k * chunk_size + 1` cells (and 1) in the same way, for the chunk size of
its handle.

An empty range is not sent because libdaos 2.8.1 does not return from a
punch of zero bytes inside a file.

### Moving entries

`Dfs::rename(from, to)` moves a regular file and `Dfs::rename_dir(from, to)`
a directory, inside one mount, with one `dfs_move`. libdfs checks little
before it moves (in DAOS 2.6.4 and 2.8.0 a move of an entry onto itself
removes it; a directory can replace a file or be moved below itself), so the
crate resolves both paths itself, one component at a time, and refuses what
would damage the tree:

| Case | Result |
|---|---|
| The same entry (also through different links in the directories) | `Ok`, nothing is sent |
| File to an absent name | moved, on any mount |
| File over a file | replaced; needs `effective_consistency() == Dtx`, else `Unsupported` |
| Directory to an absent name or over an empty directory | moved; needs `Dtx`, else `Unsupported` |
| File over a directory, directory over anything else | `EISDIR`, `ENOTDIR` |
| Directory into itself (compared by object id after links) | `EINVAL` |
| A symbolic link as source, or as the entry that a file would replace | `Unsupported` |

What to know:

- The checks and the move are separate requests. The caller keeps other
  writers from changing the two entries and the directories of both paths
  until the call returns; atomic replacement is promised only with `Dtx` and
  under that condition.
- This includes the destination's parent directory and the directories
  above it. If another client removes or replaces one of them while a move
  runs, the move can return `Ok` and leave the entry unreachable: a file
  moved by `rename` with and without DTX, and a directory moved by
  `rename_dir`, which needs DTX, with everything below it. Do not remove a
  directory that another client may be moving entries into.
- Without DTX libdfs enters the new name and then removes the old one. A
  failure in between leaves two names that share one object. Reads and
  writes work through either; `remove_file` on one empties the object, so
  the other then reads as an empty file. To recover, read the content
  through either name, write it to a third name and remove both. Extended
  attributes are copied to the new name after it is entered; when they
  matter, take them from the original name. `rename` between the two names
  is refused. This is why a directory never moves without DTX: two names for
  one directory could later be moved into each other.
- `effective_consistency() == Dtx` is the test for an atomic move. A
  `Consistency::Balanced` request is not enough: `DFS_USE_DTX=0` overrides it
  on a container created relaxed.
- A replace empties the object of the old destination. A `File` opened on
  the destination before keeps its handle to that object: it reads no data
  afterwards and never sees the new content. Finish such readers first.
- A `File` opened on the source before the move keeps its object: `read_at`,
  `read_exact_at`, `write_all_at` and `size` work. `File::metadata()`
  returns `ENOENT`, because libdfs looks the entry up by the directory and
  name the handle was opened with; open the new name instead.
- On DAOS 2.8.1 the name that a replace leaves can be removed or moved only
  through a mount with DTX. A mount without it gets `ENOENT` from
  `remove_file`, `remove_dir` and `remove_all` (also for a directory above
  it) while the entry exists and reads normally, and a `rename` of it
  leaves both names. Clients that mount relaxed, such as a default dfuse
  mount, are affected in the same way.
- Symbolic links are not moved. Links in the directories of the two paths
  are followed by the crate, with absolute values in any directory.
- `rename_dir` empties the directory handle caches of every mount of this
  process. Other processes keep theirs until they notice (see "Directory
  handle cache"). Handles a caller holds follow their object.

#### Publishing a file with rename

To publish a file under its final name in one step, write it under a
staging name in the same container, close it, and move it over the final
name on a mount that runs with DTX. Lookups of the final name then see the
old file or the new one.

```rust,no_run
use daos::{ConnectOptions, Consistency, Dfs, EffectiveConsistency, Error, OpenOptions};

fn publish(staging: &str, data: &[u8]) -> daos::Result<()> {
    let options = ConnectOptions::new("tank", "data").consistency(Consistency::Balanced);
    let dfs = Dfs::connect_with(&options)?;
    // The request alone is not enough: DFS_USE_DTX=0 overrides it on a
    // container created relaxed.
    if dfs.effective_consistency() != EffectiveConsistency::Dtx {
        return Err(Error::InvalidArgument("this mount does not run with DTX"));
    }
    dfs.create_dir_all("/checkpoints")?;
    let file = dfs.open_with(staging, OpenOptions::new().write(true).create_new(true))?;
    file.write_all_at(data, 0)?;
    file.close()?;
    dfs.rename(staging, "/checkpoints/latest")
}
```

Use a staging name that no other writer uses, for example
`/checkpoints/.worker-17-step-42.tmp`. Three things to know:

- A reader that opened the final name before the move keeps the old
  object, which the move empties: its later `read_at` calls return no data
  and no error, and `read_exact_at` returns `Error::ShortRead`. A reader
  that needs the old content has to finish before the move. A reader that
  can take the new content instead drops what it has read, opens the name
  again and reads from the start.
- On DAOS 2.8.1, when the move replaced an existing final name, that name
  can afterwards be removed or moved only through a mount with DTX. A mount
  without it, such as a default dfuse mount, gets `ENOENT` for the removal
  while the entry exists. A first publish, which only enters the name, is
  not affected.
- Nothing may remove or replace the destination directory, or swap the
  staging name for a directory or a symbolic link, while the move runs
  (see the list above).

### Consistency

libdfs changes several objects for one namespace change. In its balanced
mode it runs them in one distributed transaction (DTX); in its relaxed mode,
the default of a new POSIX container, it issues them one after the other.
`ConnectOptions::consistency` and `MountOptions::consistency` take a
`Consistency` request:

| Request | `dfs_mount` flags |
|---|---|
| `Auto` (default) | The access mode; when libdfs answers `EPERM`, one more call with `DFS_BALANCED` added. |
| `Relaxed` | The access mode. The error of libdfs is returned. |
| `Balanced` | The access mode and `DFS_BALANCED`. |

A container created in the balanced mode (`daos container create --mode
balanced`) refuses a mount without the flag with `EPERM`; with `Auto` it
mounts, which version 0.1 could not do. Two requests on one container are
two mounts on the same container handle; a container close unmounts both.

`Dfs::requested_consistency()` returns the request and
`Dfs::effective_consistency()` what libdfs does: `Dtx`, `NoDtx`, or
`Unknown` when the library could not be asked (`dfs_query` missing or
failing; the mount works all the same). The crate derives the value once,
right after `dfs_mount`, the way libdfs does: a container created balanced
always uses DTX; on a container created relaxed the flag decides, and the
environment variable `DFS_USE_DTX`, when set, replaces that answer. libdfs
reads the variable with `strtoll`: a value that is read completely as the
number 0 (`0`, `+0`, `00`, leading white space) turns DTX off, and every
other value, also an empty one, `false` or `0` followed by a space, turns it
on. So a `Balanced` request does not guarantee `Dtx`; code that needs
atomic changes checks `effective_consistency()`.

## Pools and containers

`Pool::connect` and `Container::open` share connections through a registry
keyed by the pool and container strings and the access mode, together with
`Dfs::connect`: a `Dfs`, a `Container` and the objects opened through it use
one pool handle and one container handle. Read-only and read-write requests
get separate handles. `Dfs::container_handle()` and `pool_handle()` return
the connection a mount uses; `Container::mount_dfs()` mounts DFS on an open
POSIX container.

`Pool::create_container` creates POSIX containers through libdfs (which
writes the superblock a mount needs) and other layouts through libdaos;
creation does not open the container. Unset properties are left to the
library and the pool, and their defaults differ between DAOS 2.6 and 2.8
(chunk size, default object class, checksums). `Pool::destroy_container`
refuses with `Error::Busy`, without a DAOS call, while this process has the
container open under the same strings; close your handles first.

`close(timeout)` on a `Pool`, `Container` or `Dfs` closes the connection for
every view. A pool closes only when none of its containers is open. Dropping
the last view closes quietly.

Closing a container unmounts its DFS mount, closes its objects, closes the
container and then gives up its pool connection. The timeout bounds the
waiting only; cleanup that has begun runs to its end. It returns
`Error::Busy` when at the deadline transactions of the container are open
(`transactions`), a DFS mount of it is still being unmounted by another
thread, by a dropped `Dfs` or a `Dfs::close` there (`open_connections`
counts these mounts), or calls on the container or on its DFS mount still
run (`in_flight`). While a close waits, new calls on the container get
`Error::Closed`. The close refuses new calls on the DFS mount from when it
installs its hold, after its first successful process check of the mount,
until it drops that hold on return; calls already running and releases of
handles go on. After a `Busy`, the container and the mount each accept new
calls again as soon as it is still open and its last waiting close (for the
mount, a `Dfs::close` counts too) has returned. A mount whose last `Dfs` was
already gone may have been unmounted by the call all the same. If the mounts
cannot be examined by the deadline because other threads are mounting,
unmounting or examining them, the `Busy` may carry only `in_flight` or no
count.

With more than one DFS mount in use: when the close returns `Busy`, or
`Forked` from the check of a mount, this call has unmounted none of the
mounts that have users. Once it has begun to unmount them and an unmount
fails, the mounts unmounted before it stay unmounted, and this call does not
try the later ones.

A container connection is kept open for the rest of the process when a DFS
mount of it could not be unmounted (`dfs_umount` failed), when a mount or a
transaction of it was dropped while the process could not be confirmed as
its owner, or when a `daos_tx_close` failed. `close` then returns that error
at once and before any `Busy`. A DFS mount of the connection that is still
live keeps working and is still shared, but no new mount is made on it: a
`mount_dfs` or `Dfs::connect` that would need one returns the same error.
The connection and its pool connection stay open, so `Pool::close` and
`destroy_container` for it stay `Error::Busy`.

A connection is bound to the container that was opened, not to its label:
if another process renames the container, or destroys it and creates a new
one under the same label, a live connection keeps referring to the one it
opened. Label and UUID strings of one container are separate registry keys.

## Objects

An object holds dkeys; each dkey holds akeys; each akey holds a single value
or an array of fixed-size records. Opening any object id succeeds and a
missing key reads as size 0, so the getters return `Option`. Keys are
`&[u8]`; object types with integer keys take 8-byte keys built with
`daos::obj::u64_key` (the crate copies them into aligned storage). The update
and fetch builders take one dkey and up to 64 akeys per call; buffers are
borrowed and passed to libdaos without a copy, which is sound because every
call blocks and the crate never uses `DAOS_TF_ZERO_COPY`.

Things to know:

- Absent records of a record fetch leave the buffer untouched; zero it first
  when that matters.
- An empty destination buffer makes a fetch a size probe; a too small one is
  `Error::BufferTooSmall` with the needed size.
- Key enumeration order is unspecified; collect and sort when order matters.
  `query_key` finds the largest or smallest integer key. It takes integer
  keys only; `query_recx` finds the largest or smallest record extent of an
  akey that may be a byte akey, under a dkey that is found or given. It is
  offered for the object types `DkeyUint64` and `MultiUint64`: on the array
  types and on `KvUint64` the servers do not look at the akey of such a
  query (`Array::size` answers for arrays). A query in a transaction does
  not see the writes of that transaction.
- `punch_dkey_with` and `punch_akeys_with` punch with a condition:
  `Cond::NONE`, or `Cond::PUNCH` (punch only if the key exists; a missing
  key is the `DER_NONEXIST` of the library, `is_not_found()`). Any other
  condition is `Error::InvalidArgument`, because libdaos would ignore it. In
  a transaction the existence is read from committed data: a key first
  written in the same transaction is not found.
- `punch_dkeys` makes one call of the library per dkey (libdaos punches one
  dkey per call), after it checked every key of the list. It is not atomic
  outside a transaction: when a call fails, the keys before it stay
  punched. Inside a transaction the punches before the failure are part of
  the transaction, so drop or abort it when all or nothing is wanted.
- `query_key`, `max_dkey_u64`, `max_recx` and `query_recx` pass a query to
  the library only where its answer can be relied on; any other query is
  `Error::Unsupported` and makes no call:

  | dkey | akey | extent | which objects |
  |---|---|---|---|
  | found | not asked, or given | no | replicated or without redundancy, with one group or at most two shards |
  | found | given | yes | the same |
  | found | found | no | the same |
  | given | given | largest | every object |
  | given | given | smallest | replicated or without redundancy |

  "Replicated or without redundancy" means a class the crate knows from the
  object id; an id it cannot classify is refused where the table names these
  objects. The largest or smallest dkey is not found on an object that is
  spread over several groups and has more than two shards (`SX`, `RP_2G2`,
  ...; `S2` has two and is asked) or of an erasure-code class: such an object
  can be asked through a path of the library that reports a key 0 that does
  not exist. List the dkeys instead (`dkeys()`; for erasure-code classes from
  DAOS 2.6.4), or keep the highest key yourself. On an object of one group
  whose id shows three or more shards or no number of shards (`RP_3G1`,
  `RP_XSF`), the dkey is found only without a transaction or in a snapshot
  transaction. An akey is not found under a given dkey, nor together with the
  extent. A given akey without the extent does not narrow the search for the
  dkey. On an erasure-code object only the end of the largest extent (`index
  + count`) is exact. `None` means that nothing was found; the key 0 is a
  key. A query that looks for nothing (dkey given, no akey looked for, no
  extent) is passed on and fails with the `DER_INVAL` of the library.

  The refused search for both keys with the extent has no replacement by
  two calls. Where the dkey and akey may be found together (the third row),
  the extent of exactly the pair that call returned can be asked next (the
  fourth or fifth row); it is `None` when that akey holds a single value. A
  dkey further in whose records sit under another akey is not found that
  way.
- Keys of a `Kv` that are not UTF-8 come back from its iterators as
  `Error::NotUtf8` with the bytes; use `next_batch` or the object API for
  them.
- `ObjectClass::from_name` and `name` use the library loaded by `init`;
  `Container::class_from_name` and `class_name` use the container's own
  library or in-memory backend.
- `batch_size` sets how many keys and bytes one list call may return (128 keys
  and 64 KiB by default). On an object of class `SX` with 100,000 keys, 512
  keys and 256 KiB listed 1.6 times as many keys per second as the default;
  1,024 keys and 1 MiB were no faster than that.
- Key iterators of an erasure-code object can return a key more than once.
  A drop before the end makes up to 64 more list calls, and `finish` as many
  as it takes, so that libdaos frees the memory it keeps for the listing;
  `stats().enumerations_leaked` counts the listings whose memory was left.
  Some key types are refused on such objects (see "Known limitations").
- Object ids come from `Container::oid_allocator()` (`daos_cont_alloc_oids`
  plus `daos_obj_generate_oid`). Objects created through `Container` in a
  POSIX container are invisible to DFS, and a DFS consistency check may report
  or remove them.

## Key-value objects and arrays

`daos::kv::Kv` wraps `daos_kv_*` for `KvHashed` and `KvLexical` objects: keys
are strings without NUL. An absent key and an empty value both read as
`None`, so empty values are refused. Integer-keyed KV objects (`KvUint64`)
are used through the object API with `u64_key` and `daos::kv::KV_AKEY`.

`daos::array::Array` works in cells. A request of zero cells makes no DAOS
call. Byte arrays (`ArrayByte`) report how many cells were read and zero-fill
holes; other arrays report no counters (`ArrayRead::counts()` is `None`) and
leave holes untouched. Through a snapshot the counters of a byte array can
follow its latest size, and a hole can be left untouched (see the
documentation of `daos::array`). `array_open_with_attr` needs the cell and chunk size
the array was always used with; other values corrupt the view of the data
and cannot be detected.

## Transactions

`Container::transaction(mode, |tx| ...)` opens a transaction, runs the
closure, commits, and restarts on `DER_TX_RESTART` (without a limit unless
`transaction_with` sets one). The blocking object, key-value and array calls
take `tx: Option<&Tx>`; DFS calls and operations of an event queue take no
transaction. A `Tx` is neither `Send` nor `Sync`: DAOS does not support the
operations of one transaction from several threads.
`Container::snapshot_tx(epoch)` reads a snapshot made with `create_snapshot`;
named snapshots are not offered (the DAOS client returns `DER_NOSYS` for
them).

A read in a transaction does not see what the same transaction wrote, and
`Array::set_size` looks at the array in the same way. After a write in the
same transaction it can return `Ok` and still leave cells of that write
behind the new end, so that the array is larger than asked for after the
commit, or put a zero over the new last cell. Set the size first and write
after it, or commit the writes before.

## Asynchronous I/O (feature `eq`, experimental)

With feature `eq`, `daos::eq::Eq` is a DAOS event queue (`daos_eq_create`).
`Eq::read_at` and `Eq::write_at` submit a file read or write to it, and
`Eq::array_read_at` and `Eq::array_write_at` an array read or write of one
range, `Eq::kv_get`, `Eq::kv_put` and `Eq::kv_remove` a KV call, and
`Eq::fetch_single` and `Eq::update_single` a read or write of one single
value of an object; each returns an `Op` at once. An `Op` is a future that
needs no runtime; `Op::wait` waits for it without an executor. An operation
takes no transaction and no condition and returns the value and the error
of its blocking call (`File::read_at`, `File::write_all_at`,
`Array::read_at`, `Array::write_at`, `Kv::get_into`, `Kv::put`,
`Kv::remove`, `Object::get_single` and `Object::put_single` with no
transaction). An empty buffer given to `kv_get` or `fetch_single` asks for
the size of the value, and a buffer that is too small comes back with
`Error::BufferTooSmall`. A `kv_remove` has no buffer. A queue works with the
in-memory backend and with a loaded DAOS library.

```rust
use std::sync::Arc;
use std::time::Duration;

use daos::eq::{Done, Eq, EqOptions, Op, Waited};
use daos::mock::MemDfs;
use daos::Dfs;

/// Waits until the operation has ended. One `wait` can end before that; it
/// gives the operation back then.
fn ended<T, B>(mut op: Op<T, B>) -> Result<Done<T, B>, daos::Error> {
    loop {
        match op.wait(Duration::from_secs(5)) {
            Waited::Done(done) => return Ok(done),
            Waited::Pending(same) => op = same,
            Waited::Lost(e) => return Err(e),
        }
    }
}

fn main() -> Result<(), daos::Error> {
    // The in-memory backend. With DAOS: `daos::init`, `Dfs::connect`, `Eq::new`.
    let mem = Arc::new(MemDfs::new());
    let dfs = Dfs::connect_mock(mem.clone())?;
    let file = dfs.create("/sample")?;
    let eq = Eq::new_mock(mem, &EqOptions::new())?;

    // Two writes at once; `.await` works as well as `wait`.
    let first = eq.write_at(&file, vec![1u8; 4096], 0).map_err(|r| r.error)?;
    let second = eq.write_at(&file, vec![2u8; 4096], 4096).map_err(|r| r.error)?;
    // The read needs both of them, so it starts when they have succeeded.
    ended(first)?.result?;
    ended(second)?.result?;

    let read = eq.read_at(&file, vec![0u8; 8192], 0).map_err(|r| r.error)?;
    let done = ended(read)?;
    assert_eq!(done.result?, 8192); // the bytes read, as File::read_at
    assert_eq!(done.buf[4096], 2); // the buffer, handed back
    eq.close(Duration::from_secs(5))
}
```

Operations of a queue run side by side and in no order: one that needs the
result of another is submitted after that one has ended. Wait for every write
whose outcome matters. An `Op` that is dropped goes on, but nobody is told
its error, and `Eq::close` waits for the operations without returning their
errors (`EqStats::failed` counts them).

`Eq::new_mock(backend, &EqOptions::new())` makes a queue. `EqOptions` sets
who reaps (`Reaper::Thread`, the default: one thread per queue, named
"daos-eq" unless `thread_name` says otherwise; or `Reaper::Caller`: no
thread, the program calls `Eq::poll`, `Op::wait` or `Eq::close`, which reap
on the calling thread), the most operations in flight (`max_in_flight`,
256; more submits are refused with `Error::QueueFull`), the operations one
poll takes (`reap_batch`, 64) and the longest wait of one native poll
(`poll_slice`, 1 ms). The library waits in whole milliseconds, so a slice
below one millisecond makes the queue's thread poll without sleeping while
anything is in flight. A poll with a zero wait still reaps what is ready.
Values out of range are `Error::InvalidArgument` before any call. A library
without the queue functions gives `Error::MissingSymbol`, and DFS keeps
working.

Buffers are owned: a submit moves the buffer into the operation, and the
buffer comes back in `Done` with the result, or in `Rejected` with the
error when the submit was refused (nothing was started then). `Vec<u8>` and
`Box<[u8]>` can be read into and written from; `Arc<[u8]>` and
`&'static [u8]` can be written from. Another type implements the unsafe
traits `IoBuf` (writes) and `IoBufMut` (reads): from the one call of `len`
until the buffer comes back or is dropped, the length and the address of
the bytes must not change, also when the value itself is moved, and only
the library may write the bytes of a read. `len` and the pointer method run
once each on the submitting thread; a refused submit may not call the
pointer method at all.

`Op::timeout(after)` makes a `Timeout`, a future that resolves to
`Waited::Done`, or to `Waited::Pending` with the same operation when the
deadline (fixed by that call) passes first. In thread mode the queue's
thread sees the deadline within one `poll_slice`; in caller mode it is seen
when someone polls the queue (a zero wait is enough) or polls the future
again, so it depends on progress.

A timeout or a drop ends the wait, not the I/O: nothing can be cancelled.
An operation keeps its buffer, its file and mount (or its object handle and
container), and one slot of `max_in_flight` until the library completes it,
also when its `Op` was dropped (`Op::abandon` says so in the code);
`Eq::abandoned()`, `Eq::in_flight()` and `EqStats::oldest_in_flight` show such
operations.

Wakers run on the thread that reaps: the queue's thread, or in caller mode
the caller of `Eq::poll`, `Op::wait` or `Eq::close`. A buffer is dropped by
whoever lets go of it last: the caller that receives it in `Done` or
`Rejected`; the reaping thread for an operation that was dropped before it
completed; for an `Op` dropped with its result already there, the thread
that drops it, or the reaping thread when that one still looks at the
operation. Keep wakers and buffer destructors short. They may use the
queue, but in thread mode a waker must not wait for another operation of
the same queue: the queue's thread is the only one that reaps it.

Clones share the queue. `Eq::close(timeout)` stops taking submits, waits for
the operations in flight (in caller mode it reaps them itself) and then
closes the queue for good and waits for its native destroy, which always
runs on the helper thread; dropping the last clone does the same without
waiting. Operations still in flight at the deadline give `Error::Busy` with
`async_in_flight`, and the queue takes submits again. A destroy that has not
ended at the deadline is `Error::TimedOut`, and a later `close` returns its
outcome; a failed destroy is not tried again and is counted in
`stats().queues_leaked`. `Dfs::close` and `Container::close` are `Busy` while
operations of the mount run; `File::close` returns `Ok` and the file is
released when its last operation completed. In the same way an array, KV
or object handle can be closed or dropped while its operations run:
`Array::close`, `Kv::close` and `Object::close` return `Ok`, the handle is
closed after the last of them
completed, and `Container::close` is `Busy` meanwhile. Normally the helper
thread closes it after the last operation, and a failure of that close is
counted in `stats().deferred_release_errors`. A close of its container can
come first: `Container::close` closes the remaining handles of the
container on its own thread and returns a failure of such a close, and
`close_all` hands the close of each container to the helper thread, waits
for it and reports such a failure in its `CloseReport`. Neither of these
counts in `deferred_release_errors`. A queue dropped in caller mode
with operations in flight and no `Op` left can never be reaped and stays
open (`stats().queues_open`, `remaining.queues`). When `daos_event_fini`
fails, the library still owns the event: the operation resolves to that
error (`Waited::Lost` from `wait`), and its buffer, its mount and its queue
(for an array, KV or single-value operation: its buffer, the object
handle, the lease on its container and its queue) are kept for the life of
the process (`EqStats::stuck`).

`close_all` and `shutdown` refuse new queues and new submits while they run
(after `shutdown`: for good), also a creation that began before the call,
and count the queues that still exist in `remaining.queues`. They do not
wait for, poll, close or destroy a queue, and run no waker or buffer
destructor: close every queue with `Eq::close` (or drop it) before
`shutdown`. A mount with operations in flight stays mounted and is reported
as busy.

Threads: one per queue in thread mode; the helper thread also runs deferred
releases and queue destroys, and closes the object handles and containers
that an operation was the last user of, unless a close of their container
came first. Processes: in a fork child every queue call and
every submit returns `Error::Forked` (with the buffer, in `Rejected`), and
clones and drops touch nothing. Contexts: DAOS tries to give each queue a
network context of its own; when it cannot, it writes a warning to its log
and uses the shared context, and no call of the Rust API reports which
happened. The real-DAOS tests print which kind of context each queue got
when the client log has warnings. One queue is enough for most programs.

What a queue changes, measured with `examples/bench` and DAOS 2.8.1 on one
virtual machine (18 cores for the client and three or five engines,
`ofi+tcp`) with the file classes `S1`, `SX`, `RP_2GX` and `EC_2P1GX`; medians
of five runs, with as many operations in flight from blocking threads as from
one, two or four queues:

- CPU time: a blocking call polls the network until its operation is done, a
  queue's thread sleeps in between. From 4 operations in flight on, a queue
  used 2 to 67 times less CPU time per operation, 8 times in the median: most
  for writes to files without redundancy (20 to 30 times), least for reads of
  replicated and erasure-code files (about 4 times).
- Throughput: mostly the same within the spread of the runs. Of 168
  comparisons with 4 to 256 operations in flight, none showed the queue slower
  beyond the spread and 22 showed it faster, by 1.4 to 3.4 times, nearly all
  of them with 64 or 256 in flight.
- One operation at a time is no faster through a queue: the medians were
  between 0.8 and 1.15 of the blocking rate.
- One large `read_exact_at` or `write_all_at` is already spread over the
  targets by the library. Splitting it at the chunk size through a queue
  gained nothing beyond the spread of the runs, and for files of 256 MiB with
  chunks of 1 MiB it was slower in about half of the cases.

On DAOS 2.6.4 (five engines with their data in memory, `RP_2GX` and
`EC_2P1GX`) the same comparison gave 1.4 to 13 times less CPU time, 3.6 times
in the median; of 84 comparisons the queue was faster in 50, by 1.1 to 3.9
times, and slower in one (0.7, 4 writes of 4 KiB in flight). One operation at
a time reached 0.6 to 0.9 of the blocking rate.

A `poll_slice` below one millisecond keeps a core busy: 98 % of one core at
100 microseconds, against 2 % at the default of 1 ms. It lowered the median
latency of a one-byte `kv_get` from 0.21 to 0.18 ms and left that of a 4 KiB
file read as it was. These are comparisons on one small system; measure on
yours.

Statistics: `Eq::stats()` (`EqStats`, atomic reads) counts the operations
of one queue; `stats().async_in_flight` and `stats().async_abandoned` count
those of the process, and the file and array counters of `stats().io` count
each asynchronous read and write once. `submitted` counts the operations that
used an event of the queue and were accepted. `tests_beside_poll` counts the
tests of an event at submit whose span overlapped the span of a poll that
may wait on the same queue; the spans are marked by the crate around the two
calls, so the number is a sign of the load of a run, not a count of moments
at which both threads were inside the library. The in-memory backend decides
when an operation completes: at the next poll of its queue by default, in
the order set with `MemDfs::complete_order`, inside the submit with
`MemDfs::complete_inline`, or when a `MemDfs::hold_completions` lets it go;
`fail_completion` and `leave_unlaunched` inject results.

## Initialisation

`daos::init` is `unsafe` because `daos_init` writes the process environment
(it applies client variables pushed by the servers and provider settings).
The caller must make sure no other thread reads or writes the environment
while it runs; the simplest way is to call it first in `main`. Hosts that
already run threads (for example a Python process) can call it at import time
of their extension module, before starting worker threads, or do DAOS I/O in a
dedicated process started with spawn.

`Dfs::connect`, `Pool::connect` and `Container::open` never initialise DAOS;
without a completed `init` they return `Error::NotInitialized`.

`daos::init_state()` tells where the process stands: `NotInitialized`,
`Initializing` (another thread is inside `init`), `Ready(report)`, `Failed(e)`
(`dfs_init` failed for good) or `Forked` (a fork child of a process that had
initialised, failed for good, or was inside `init` or the library load). It
takes no lock, loads nothing and stores nothing, so it can be called from any
thread, also in a fork child and while another thread is inside `init`. The
mock backends do not go through `init`; a process that only uses them stays
`NotInitialized`.

The crate never calls `daos_fini` or `dfs_fini`. libdaos keeps a per-thread
event for blocking calls whose "initialised" flag is thread local, and
finalisation clears it only on the calling thread; a finalised and
re-initialised library would let other threads use stale events. DAOS stays
initialised until the process exits. Closing a mount, container or pool only
returns its handles. Close them before exit; a value stored in a `static` is
never dropped, so call `close` on it yourself.

## Errors

`daos::Error` keeps the two DAOS conventions apart:

- `Error::Dfs { op, errno, path }`: a `dfs_*` call failed with an errno (DFS
  converts its internal DER codes to errno values itself).
- `Error::Daos { op, code, target }`: a libdaos call failed with a DER code,
  printed with its name and the pool or container it was about, for example
  `daos_pool_connect("tank") failed: DER_NONEXIST(-1005): The specified entity
  does not exist`. `Dfs::connect` reports pool and container errors this way
  (`op` is `daos_pool_connect` or `daos_cont_open`) and mount errors as
  `Error::Dfs { op: "dfs_mount", .. }`.
- `Error::BufferTooSmall`, `Error::Unsupported` and `Error::Busy` for the
  object API cases described above.

The struct-like variants are `#[non_exhaustive]`: match them with `..`.

`Error::class()` says what kind of failure an error is (`NotFound`,
`PermissionDenied`, `TimedOut`, `Unreachable`, `TryAgain`, `TxRestart`,
`StaleHandle` and so on, see `ErrorClass`), the same way on DAOS 2.6 and 2.8.
`Error::is_transient()` is true when the same call may succeed later without
any change by the caller (timed out, unreachable, busy, try again,
interrupted); it says nothing about whether repeating a write is safe. A
transaction restart is not transient: `Container::transaction` restarts and
reruns its closure itself. Two cautions:

- DFS turns several DER codes into one errno, so the class of an
  `Error::Dfs` is the cautious one. `EINVAL` is `InvalidInput` although it may
  stand for a stale handle (`may_be_stale_handle()`), and `EIO` is `Other`.
  `StaleHandle` and `DataIntegrity` come only from libdaos calls.
- `DER_INPROGRESS` reaches DFS callers as `EIO` on DAOS 2.6 (`Other`) and as
  `EINPROGRESS` on 2.8 (`TryAgain`).

`Error::scope()` gives the layer of the call that failed (`Pool`,
`Container`, `Mount`, `Entry`, `Object`, `Transaction`, `Runtime`, `Local`),
taken from the C function name. It is where the error was reported, nothing
more: a call on a key of a destroyed container fails in the `Object` layer,
so a "not found" from a key, object or file call does not prove that only
that item is missing. `Error::missing_resource()` names the resource when the
DER code itself names one (`DER_CONT_NONEXIST` gives `Container`).

The older predicates (`is_not_found()` and the others below) answer as they
did in 0.1. A few DER codes are classified by their meaning where DAOS's
errno says less: `DER_CONT_NONEXIST` is `NotFound` although `is_not_found()`
is false for it.

`Error::raw_os_error()`, `kind()`, `is_not_found()`, `is_already_exists()` and
`is_permission_denied()` work on both. DFS reports permission problems as
`EPERM`. `From<Error> for std::io::Error` builds the `io::Error` with
`from_raw_os_error`, so `raw_os_error()` works on it; the operation name, path
and DER code stay only on `daos::Error`, so convert at the last moment.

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

## Closing everything

`daos::close_all(timeout)` closes every pool and container handle of the
process that can be closed and reports what it did (`CloseReport`);
`daos::shutdown(timeout)` does the same and then refuses new connects for
the rest of the process. While `close_all` runs, `Dfs::connect`,
`Pool::connect`, `Container::open`, `Pool::open_container` and
`Container::mount_dfs` return `Error::ShuttingDown`, also when they began
before it: a connection such a call had made is closed again first.

Containers are closed before pools, and DFS mounts before their container.
A handle stays open when it is in use at the deadline (a running call, an
open transaction, a DFS mount with a call) or when it is kept open for good
(see `Container::close`); `CloseReport::remaining` counts what stayed open
and `first_error` gives the reason. Retired connections are closed as well.

The timeout bounds the wait for creations in progress, the wait for the
helper thread, and inside each close the waits for gates, calls,
transactions and unmounts of other threads. A native call that has begun is
not cut short: a close that started goes on after the call returned
(`teardown_unfinished`). Every handle is tried once before any waiting
starts, which keeps one busy handle from using the whole timeout; it does
not help against a native call that hangs. A started close of a container
includes the disconnect of its pool when it held the pool's last reference.
`Duration::ZERO` closes nothing and only reports. With feature `eq`,
`remaining.queues` counts the event queues that are not destroyed; the
calls do not touch them.

`daos::stats()` reads counters without a lock: open handles and mounts,
retirements, probe rounds, and the helper thread (how long its job runs,
panics of its closes). The fields are separate atomic reads, not one
snapshot. `probes_gone` counts the connections a probe retired: each
at most once, and none that the caller retired before the probe.

`stats().io` counts the read and write calls of files and arrays
(`file_read`, `file_write`, `array_read`, `array_write`): calls made, calls
that failed, bytes of the buffers, and bytes of the calls that succeeded. For
a file read the successful bytes are what the library reported, for the
other three the bytes of the buffer. A failed call adds no bytes, and a
request that makes no call counts nothing. These are calls of the crate into
the library, not RPCs.

The same thread runs work that may not run where it arises: the release
of a file that was closed while an operation that outlives its call still
used it, and the unmount of a mount whose last handle went away on such a
thread. A `close_all` with time left runs such work that has not run yet,
after it tried every handle once; `stats().deferred_pending` counts what
waits, and `stats().deferred_release_errors` the failed deferred releases,
which are reported to no caller.

The closes run on one helper thread per backend ("daos-helper"), started at
the first call. When it cannot be started, the call returns at once with
`first_error` set to `Error::Unsupported { what: "the helper thread" }`,
printed as "could not start the helper thread"; nothing was closed, and the
next call tries again. Neither call is for signal handlers, and nothing is
forced. Before `init` `close_all` returns `Error::NotInitialized` and
`shutdown` an empty report; in a refused fork child `Error::Forked` and an
empty report.

## When the servers forget a handle

The servers can forget a pool or container handle that this process still
holds, for example after `dmg pool evict` or a long network partition. Calls
with it then fail with `DER_NO_HDL` (`Error::may_be_stale_handle()` is true;
a DFS call says `EINVAL`, which has other causes too). The crate never
reopens a handle behind the caller's back.

A libdaos call that returns `DER_NO_HDL` marks the pool or container
connection it was made with as suspect; a DFS call marks nothing.
`Container::probe()` and `Dfs::probe()` ask the servers: `daos_cont_query`
on the container handle and, when that says `DER_NO_HDL` or the pool is
marked too, `daos_pool_query` on the pool handle. The answer is a `Health`:
`Ok` (the marks made before the query are cleared), `ContainerHandleGone`
(the container connection is retired) or `PoolHandleGone` (the pool
connection is retired, and with it its containers and mounts). Any other
failure of a query is returned as it is and retires nothing. Threads that
probe one connection at the same time share one query.

The crate probes by itself only right before it shares a marked connection
with a new user, or opens a container or mount on a marked parent, and at
most once per connection for one connect, open or mount request. Ordinary
calls never probe. A connection found gone is retired, so the request makes
a new one.

`retire()` on a `Dfs`, `Container` or `Pool` stops sharing that value: the
next connect or open of the same key makes a new one, with a higher
`generation()`. The retired value keeps working as long as its native handle
does, and it is closed as before, by `close` or by the drop of its last
reference. `is_retired()` reads the flag up the chain: the mounts of a
retired container, and the containers and mounts of a retired pool, read
retired too, and a retired pool or container makes no new container or
mount (`Error::Closed`). Retiring is never undone.

Retiring is also the way out of a container connection that can never be
closed (a mount that could not be unmounted, a transaction that was not
closed): the old connection stays open with its error, and a new open of the
key gets a fresh connection.

## Threads

`Dfs`, `File`, `Pool`, `Container`, `Object`, `Kv` and `Array` are
`Send + Sync`; `Writer`, `ReadDir`, `KeyIter` and `KvKeys` are `Send`; `Tx`
and everything that borrows one is neither. These calls block. From async
code, call them inside `spawn_blocking` (or `block_in_place` when a borrowed
buffer is involved), or use an event queue (feature `eq`), whose operations
are futures; `Eq` is `Send + Sync`, an `Op` is `Send`.
libdfs protects mount state with its own lock and runs blocking calls on
per-thread events. Concurrent positional I/O on one `File` is fine;
overlapping writes to the same range have no defined order.

`Dfs::close(timeout)` refuses new operations from the moment it starts (they
return `Error::Closed`), waits for running operations, then releases every
open handle of the mount, including those held by `File`, `Writer` and
`ReadDir` values elsewhere; their later use returns `Error::Closed` (a
`ReadDir` may first return names it had already read). If operations are
still running after the timeout, `close` returns `Error::Busy`, leaves the
mount connected, and the mount accepts operations again once it is still
open and no other close of it waits. If a `dfs_release` fails during
close, libdfs keeps that object allocated; the crate reports the first such
error and forgets the object, which then leaks.

## Processes

libdaos and DFS mount state do not survive `fork`: a read-write mount keeps
its object ID allocator in process memory, so a parent and a child would hand
out the same IDs. The crate refuses to work in a fork child of a process
that had stored the result of `init` (a report or a `dfs_init` failure), or
in which a thread was inside `init` or inside the library load of
`library_info` at the moment of the fork. In such a child these return
`Error::Forked` before they take a lock of the crate or call DAOS: `init`;
`connect` of a pool, container or mount; a connect to a `MemDfs` that was
made before the fork; and every operation that calls DAOS on an inherited
pool, container, mount, file, object, key-value object or array. `ReadDir`
returns `Error::Forked` from `next`, also when names were buffered (an
iterator that had already ended with an error before the fork returns
`None`). Dropping inherited handles calls nothing in DAOS and takes no lock
of the crate.

Not covered: a call that fails on its arguments or on a missing library
symbol may report that instead. Key listings of objects and key-value
objects may still hand out keys they had buffered before the fork (a
`KeyBatch` has no way to report an error); the next request to DAOS returns
`Error::Forked`. A `MemDfs` created in the child is a backend of its own and
works there.

`init_state()`, `init_report()`, `library_info()` and `is_available()` do
not call DAOS. In a refused child they and the entry points answer:

| In a refused child | Parent's `init` had stored its report | Parent's `init` failed for good |
|---|---|---|
| `init_state()` | `InitState::Forked` | `InitState::Forked` |
| `init_report()` | `Some` (the parent's report) | `None` |
| `library_info()` | `Ok` (the parent's library) | `Err(Error::Forked)` |
| `is_available()` | `true` | `false` |
| `init(..)`, `connect` of a pool, container or mount | `Err(Error::Forked)` | `Err(Error::Forked)` |

A child refused because a thread of the parent was inside `init` or the
library load answers as in the last column only when the parent had not
stored its report yet at the fork. A parent whose `init` had stored its
report but had not returned yet gives the answers of the middle column,
`init_state()` being `Forked` all the same. The parent's stored `dfs_init`
error is not reported in the child. When they answer from the report,
`library_info()` and `is_available()` copy that data: in a child made with a
raw `clone` of a multithreaded process the copy may wait on an allocator lock
that another thread of the parent held. `init_state()` and `init_report()`
only borrow the report, and the refusal without a report copies nothing.

How a child is recognised: handles and the process state record the process
that made them. The crate keeps a token in a private page and asks the
kernel to clear that page in every child (`MADV_WIPEONFORK`, Linux 4.14 and
newer). Where this works, any other process with its own copy of the address
space is recognised on each call that checks the process (those listed
above), however it was created (`fork`, `clone`, `clone3`) and whatever its
process id. Where the page cannot be set up, the crate compares the
kernel's process id with the recorded one on those calls and installs a
`pthread_atfork` handler. A descendant with another process id is then
still recognised on each of them. A descendant with the recorded
process id (possible with PID namespaces) is recognised only if it or one of
its ancestors since the record was made came from the C library's `fork`
after the handler was installed. In this mode a process whose `getpid`
system call is denied gets `Error::Forked`, and the first use of the crate
in a child made with a raw `clone` from a multithreaded process may wait on
a lock of the C library.

A child that shares its parent's memory (`vfork`, `clone` with `CLONE_VM`,
which `posix_spawn` uses) must not use the crate before `exec`.

Supported models: start workers with spawn (or fork then exec), and call
`init` and `connect` in each process. Forking before `init` is fine, also
after a `library_info` probe in the parent.

## One system per process

The crate opens pool and container handles itself (`daos_pool_connect`,
`daos_cont_open`, then `dfs_mount`) and does not use libdfs's handle caches.
The first successful connect fixes the DAOS system for the process (no name
and `daos_server`, the DAOS default, are the same system); a request for
another system returns `Error::Conflict`. Read-only and read-write requests
for the same pool or container get separate handles. A pool or container
given once by label and once by UUID counts as two names. Two copies of this
crate in one process (two different versions in one dependency graph) each
have their own registry.

## Known limitations

- A forced `destroy_container` can race with a `create_container` of a
  POSIX container under the same label in the same process: while the
  create is still setting the container up, the destroy is not refused and
  can remove it.
- In a child made with a raw `clone` of a multithreaded process,
  `Dfs::connect`, `Pool::connect`, `Container::open` and
  `Dfs::connect_mock` build their option values, which allocates memory,
  before they check the process. Such a call can wait on an allocator lock
  that another thread of the parent held instead of returning
  `Error::Forked`. `Dfs::connect_with`, `Pool::connect_with`,
  `Container::open_with` and `Dfs::connect_mock_with` with options made
  before the clone do not have this step.
- On objects of an erasure-code class some key types cannot be listed and
  return `Error::Unsupported`. Of lexical dkeys (`DkeyLexical`,
  `MultiLexical`, and `Kv::keys` of a `KvLexical` object) libdaos would
  return many more than once. When a group has lost a shard it would do the
  same with lexical akeys (`AkeyLexical`, `MultiLexical`) and with integer
  akeys under other dkeys (`AkeyUint64`), and it can end the process on
  other akeys under integer dkeys (`DkeyUint64`, `KvUint64` and the array
  types).
- libdaos keeps memory for a listing of an erasure-code object or directory
  until its end, or the end of one group of the object, and no public call
  frees it. A drop before that continues the listing for at most 64 calls,
  starting none after 2 seconds; the call it is in is not interrupted. The
  `finish` method of the iterators does so without a limit. Memory that is
  left, also because the container or mount was closed first, stays
  allocated until the process exits, and the listing is counted in
  `stats().enumerations_leaked`.
- Listings of erasure-code objects were not run while a shard of the object
  was lost or being rebuilt.
- Until DAOS has excluded a lost engine from the pool, calls and queued
  operations that need it can wait, in the test above for up to two minutes.
  `Op::timeout` ends the wait for a queued operation, not the operation; a
  blocking call has no such limit. Only file writes through a queue were run
  while an engine was being lost, not object, key-value, array or metadata
  calls, and never the loss of a second engine.
- Event queues (feature `eq`) are experimental: their API may change in a
  minor release. Nothing that was submitted can be cancelled. An operation
  takes no transaction and no condition, an array operation covers one range,
  and a single-value operation one dkey and one akey. Listings, metadata
  calls, transactions and connects have no asynchronous form.
- Not offered: container attributes, ACLs, pool properties, renaming
  containers (`set_label`), named snapshots, extent maps (`daos_iom_t`),
  handle sharing between processes, management calls (pool create and
  destroy).
- The MR cache state reflects the environment before this crate's
  `daos_init`. When another component initialised libdaos earlier, or the
  servers supply `CRT_MRC_ENABLE`, the state, and the strict option that
  reads it, can differ from what the library applied.

## Known issue: MR cache in multi-threaded processes

Multi-threaded processes that do not load MPI have hung or crashed inside the
fabric provider's memory-registration cache (`ofi_mr_cache_search`,
`ofi_insert_rebalance`) after freeing large buffers used for reads. This was
seen with the verbs provider and a server configuration that pushed
`CRT_MRC_ENABLE=1` to clients. Setting `CRT_MRC_ENABLE=0` avoids it, at the
cost of a memory registration per I/O.

The object and array read paths register their buffers the same way; the
real-DAOS suite repeats the stress test on `Object::read_records` and
`Array::read_at`.

The variable must be in the environment before `daos_init`, so set it in the
launcher: the shell, `mpirun -x`, a systemd unit, a container spec, or the
parent that spawns the worker. A value the launcher sets wins over a value
pushed by the servers. The crate never writes the environment;
`InitReport` shows `CRT_MRC_ENABLE` before and after `daos_init` and
`FI_MR_CACHE_MAX_COUNT` and `UCX_RCACHE_ENABLE` after it, and
`InitReport::warnings` explains when the cache appears enabled.

`InitReport::mr_cache` is the request this process observed before its own
`daos_init`, read with the number rule of libdaos: `RequestedDisabled` (a
value libdaos reads as 0, such as `0`, `00` or `+0`), `RequestedEnabled` (a
non-zero value, also a negative one in range) or `Unknown` (unset, or a value
libdaos rejects, such as `0x0`, `-0` or `0` followed by a space). It describes
the request, not the provider. `InitOptions::require_mr_cache_disabled(true)`
makes `init` return `Error::InvalidArgument`, before it loads the library and
without calling `daos_init`, unless that request is `RequestedDisabled`.

What libdaos does with a zero request depends on the release. Every release
sets `FI_MR_CACHE_MAX_COUNT=0`; DAOS 2.6.5 and 2.8 also set
`UCX_RCACHE_ENABLE=n`, while 2.6.0 to 2.6.4 leave that variable as the
launcher set it or, when it was unset, as the servers' client variables
fill it.

DAOS 2.6.5 and later and 2.8 enable the client MR cache by default for every
provider except verbs. The crate's stress test did not reproduce the problem
under these conditions: DAOS 2.8.1 client and single-engine server on one VM
(16 cores, 15 GiB), provider `ofi+tcp`, servers pushing no client variables,
one process with 16 threads each reading one 64 MiB file 40 times into a
freshly allocated 64 MiB buffer that is freed after each read (640 reads,
about 0.7 to 0.8 GiB/s), run once with `CRT_MRC_ENABLE=0` and once with the
variable unset (`FI_MR_CACHE_MAX_COUNT` was then unset after `daos_init`). Setting `CRT_MRC_ENABLE=0`
is recommended for multi-threaded processes on verbs and wherever the servers
push `CRT_MRC_ENABLE=1`.

## Testing

Without DAOS:

```sh
cargo test --all-features
```

This runs the unit tests (including the ABI comparison with `abi/`), the
in-memory backend tests (`--features mock`: `mem_backend` for DFS and
`mem_daos` for the libdaos layer), the dlopen tests against a C mock pair
built at test time with `cc` (`tests/mock`), and the fork and process-state
tests, each in its own subprocess. Set `RUST_DAOS_REQUIRE_MOCK=1` to fail
instead of skip when no C compiler is present.

The `mock` feature exposes `daos::mock::MemDfs` (also named `MemDaos`),
`Dfs::connect_mock`, `Pool::connect_mock` and `Container::open_mock` so that
dependent crates can test their DAOS code paths without DAOS.

In a transaction the backend reads committed data (or the snapshot of a
snapshot transaction), as DAOS does: a fetch, a listing, a KV get, an array
read or size and a key query do not see the changes staged in the same
transaction, and the size of an array changes at the commit. The size of
an array ends with its last cell, as libdaos reads it, and `set_size`
shrinks only the chunks a read lists.

A commit of the backend stores each object the transaction wrote as a whole.
What another thread or an event queue wrote into the same object after the
first write of the transaction is lost then, also under other keys, which
DAOS would keep. In tests, keep such writes in objects of their own or make
them before or after the transaction.

Controls of the backend for such tests, besides fault injection
(`fail_next`, `fail_nth`) and pauses (`pause_next`):

- `latency(op, delay)`: every later call of the named function sleeps that
  long.
- `capacity(Some(bytes))`: a limit on the bytes of file data. It is one
  figure for the backend, because every mount of a `MemDfs` shows the same
  tree whatever container it names. A write or a resize that would grow the
  data beyond it stores nothing and fails with `ENOSPC`. Object, key-value
  and array data are not counted; inject `DER_NOSPACE` for those calls with
  `fail_next(op, -1007)`.
- `bytes_read()` and `bytes_written()`: the bytes the backend copied into
  and stored from callers' buffers, for file, array, object and key-value
  calls.
- `fail_after_partial(op, bytes, rc)`: the next `dfs_read`, `dfs_write`,
  `daos_array_read` or `daos_array_write` handles only the leading bytes of
  its request and then fails with `rc`. A read fills the leading part of the
  destination with what a read would have put there; a write stores the
  leading bytes, inside a cell too.

Against a real DAOS system (each case in its own subprocess, working below
`/daos-crate-test` in the container, removed at the end):

```sh
CRT_MRC_ENABLE=0 DAOS_POOL=tank DAOS_CONT=posix \
    cargo test --features eq --test real_daos
```

Optional: `DAOS_SYS`, `RUST_DAOS_EXPECT_DAOS` (also check the
version-specific behaviour: `2.6` or `2.8` for the capabilities, the exact
release such as `2.6.4` or `2.8.1` also for the MR cache variables, which
differ between 2.6.4 and 2.6.5), `RUST_DAOS_SERVER_CLIENT_ENV` (the
servers' `client_env_vars` as space-separated `NAME=VALUE` items, empty for
none; needed with 2.6.0 to 2.6.4), `RUST_DAOS_REQUIRE_REAL=1` (fail when the
variables are missing), `RUST_DAOS_SHOW_OUTPUT=1`.

The libdaos layer has its own suite. It creates containers labelled
`rust-daos-test-<pid>-<case>` in `DAOS_POOL` and destroys each by the UUID
its creation returned, also when a case fails; its first case removes
leftovers with that prefix. In a pool shared with other users set
`RUST_DAOS_NAMED_FIXTURES=1`: the first case then removes nothing and no
unlabelled container is made. Cases that need a container made by the `daos`
tool (`RUST_DAOS_TOOL`, default `daos`) are skipped where it cannot be run:

```sh
export CRT_MRC_ENABLE=0 DAOS_POOL=tank
cargo test --features eq --test real_daos_obj
cargo test --features eq --test real_daos_obj -- --ignored    # plus the multi-engine cases
```

Without `--features eq` the cases with event queues are not built.

`examples/bench` measures calls, queues and listings against a DAOS system,
and `tools/bench` makes the same blocking calls from C:

```sh
cargo run --release --features eq --example bench -- compare pool=tank
tools/bench/run.sh tank results.jsonl
```

Header checks against a DAOS checkout:

```sh
tools/check-headers.sh ~/src/daos v2.6.4 v2.8.1      # prototype and macro snapshot
tools/abi-probe/run.sh ~/src/daos v2.6.4 v2.8.1      # sizes, offsets, constants, DER codes
```

## Scope

The crate covers DFS files and directories and the DAOS pool, container,
object, key-value, array and transaction APIs with blocking calls, and reads
and writes of files, arrays, key-value pairs and single values on event
queues (feature `eq`). Not covered: unified namespace paths; ACLs, ownership,
xattrs, symlink creation and moves of symbolic links in DFS; pool creation
and other management calls; handle sharing between processes; non-Linux
platforms at run time; the items under "Known limitations".

Roadmap: vectored I/O and directory handles; extent maps; container and pool
attributes; symlinks and xattrs; unified namespace paths; transactions and
more kinds of calls on event queues; fork support that reconnects in the
child; several systems per process.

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
