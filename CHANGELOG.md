# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
Versions before 1.0 may change the API in minor releases. MSRV bumps are a
minor-version change and are listed here.

## [Unreleased]

## [0.2.3] - 2027-01-02

Fixes only. The public API has two additions since 0.2.0: the error
`Error::Unconfirmed`, and `Error::is_unconfirmed`. Some calls take longer. See
"Changed" below.

### Fixed

- A path could lead to the wrong directory when several symbolic links lead up one
  after the other, also when no other client changed anything. An example: `/a/b/p`
  leads to `../q`, `/a/q` to `r`, and `/a/r` to `../z`, so `/a/b/p/f` is `/z/f`.
  `read`, `write`, `remove_file` and the other calls took `/a/z/f` when `/a` had a
  directory `z`. `dfs_lookup` of DAOS 2.6.0 to 2.8.1 does this (DAOS-20291), and all
  versions since 0.1.0 left the links to it, except in `rename`, `rename_dir`,
  `layout`, `read_dir_plus` and `set_dir_defaults`. The crate now follows the links
  itself in every call. No setting of an older version avoids this.
- A path that goes on after a symbolic link to a file could corrupt the memory of
  the process and crash it. An example: `/link` leads to `/file`, and a call gets
  `/link/x/y`. `dfs_lookup` of DAOS 2.6.0 to 2.8.1 then uses the file handle as a
  directory handle (DAOS-20292). The same calls as above were affected, in all
  versions since 0.1.0. The result is now the same as for `/file/x/y`. Until you
  update, use only paths without symbolic links, the last component included, and
  let no other client put one there.
- `Container::array_create` could succeed for two callers that created the same
  array at the same time. When they had asked for different sizes, the `Array` of
  one of them did not agree with the stored cell and chunk size. With another chunk
  size it could write where others do not look. Of the released versions only 0.2.2
  has this: the call made a transaction there, and the servers can commit two such
  transactions. In a test on DAOS 2.8.1 with four threads it happened once in about
  1,000 rounds, and the engine ended in the same test. The crate makes no
  transaction for this call any more. It looks for the sizes of an array first, and
  when it finds none, it asks DAOS to store the new ones on the condition that there
  are none. Until you update, let only one caller at a time create an array with a
  given object id. Threads of one process count as callers too. By the source of DAOS
  this is still necessary for an object of an erasure-code class while a parity shard is
  missing, because libdaos can then make a transaction itself.
- Updates with `Cond::DKEY_INSERT` or `AKEY_INSERT` could end the engine when several
  callers made the first write to an object at the same time. In a test on DAOS 2.8.1
  with metadata on a block device and four threads this took 94 seconds.
  `Kv::put_if_absent` worked in the same way, and did not end it in 450 seconds. A
  commit could use the record of an object from a transaction that the servers had
  refused. Of the released versions only 0.2.2 has this, because it makes a
  transaction for each of these calls. 0.2.1 and earlier versions left the conditions
  to DAOS. Now a call that is given no transaction and does not find the dkey sends
  its update without one. These still make a transaction: inserts into objects of an
  erasure-code class, and those with `Object::update` into objects of a type that
  `ObjectType` does not name. For them, and for your own transactions in every version,
  let only one write at a time go to shards that have none yet; `daos::tx` tells how.
  With 0.2.2 this is necessary for every insert, also when you give it no transaction.
  Threads of one process count as callers too.
- A transaction that DAOS had asked to restart could store wrong data, go on for ever
  or crash the process. `daos_tx_restart` of DAOS 2.6.0 to 2.8.1 leaves parts of the old
  requests in the new ones (DAOS-20224). In tests on DAOS 2.6.4 and 2.8.1, after a
  commit that DAOS had answered with `DER_TX_RESTART`:
  - Wrong data, without an error: the first run queued an `Array::punch`, or an
    `Array::set_size` to a smaller size, and the next one a value or cells of 16 bytes
    in its place. 16 other bytes were stored.
  - The commit did not end: the first run queued a value, a punch of akeys or an
    `Array::punch`, and the next one a punch of a dkey or of the object.
  - The process crashed: the first run queued a large value, and the next one a small one
    (1 MiB and then 4 KiB, 8 KiB and then 16 bytes) or an `Array::punch`.
  - The process crashed, also with the same writes in both runs: each queued 1 MiB, and
    the second one was closed without a commit, or a read in it asked for a restart.

  By the source of DAOS this is so for other sizes as well, and for records and cells.

  This is about `Container::transaction`, `Container::transaction_with` and
  `Tx::restart` in all versions since 0.1.0. As long as no commit was answered with
  `DER_TX_RESTART`, the crate now opens a new transaction of DAOS for a restart. After
  that it still restarts the old one, because the servers may have applied it, and would
  apply a new one a second time. It then refuses the writes that would do harm, with the
  new `Error::Unconfirmed`, and the transaction can only be closed after that. Runs that
  make the same writes in the same order, with the same ranges and values of the same
  size, go on as before, with two exceptions. `Array::set_size` is refused in the place
  of any earlier write. And when an array write or punch with several ranges that are
  not empty, or for more than one chunk, has itself asked for a restart after a commit,
  the next run can only punch akeys in the place of this call and after it, and is
  refused any other write there. When the crate finds that libdaos could crash while it
  frees such a transaction, it does not restart or close it, and the container
  connection stays open. This can happen when a run after a commit makes a large write
  and then ends without a commit, and in rare cases when the pool loses or gets a target
  at the same time. So use the same handle for each write in every run, or read with it
  in the transaction in the same run. When removed akeys have come in the place of such
  an array call or of `Array::set_size`, read with every handle that removes akeys after
  that, also with one that was used there before. Otherwise the crate cannot tell
  whether libdaos would crash. In two more rare cases while the pool changes the crate
  does not see this, and a crash is still possible. `Tx::restart` has the lists.

  Until you update, never restart a transaction, also when every run makes the same
  writes: close the `Tx` and open a new one for each attempt, or set
  `TxOptions::max_restarts` to 0 for `Container::transaction_with` and call it again. In
  rare cases a commit that returned `DER_TX_RESTART` has been applied all the same, and
  the next attempt applies the writes again. So after such a commit try again only when
  this does no harm, or when each attempt, the first one included, looks in its
  transaction for an id of the operation before it writes. When the id is there, let it
  write nothing, and otherwise store the id with the other writes, under a key of its own
  that no other operation overwrites. In 0.2.2 `Kv::put_if_absent`, and updates and
  punches with a condition, make a transaction of their own and restart it in the same
  way. Give them one of yours, with `Some(tx)` or `.tx(tx)`, that you do not restart.
  `Container::array_create` of 0.2.2 restarts its own transaction too, and you cannot turn
  this off. It makes the same small write each time, which libdaos stores as it is.
- A transaction could restart for ever after the pool had lost or got a target.
  `Container::transaction` did not return then. This was so when it wrote through a
  handle that had been opened before the change and had not been used for anything else
  since, unless this was the first write of a transaction without reads. In tests on
  DAOS 2.6.4 and 2.8.1 it went on until the limit of its restarts. Nothing wrong is
  stored. After a commit that asked for a restart the crate now makes a small read
  through each handle that was open by then, before it writes in a transaction next. It
  leaves this out when the handle has read in a transaction since, and repeats it at
  intervals while commits ask for restarts. A transaction with a limit of restarts can
  still reach it before all handles are up to date. `daos::tx` tells more. All versions
  since 0.1.0 have this. Until you update, read through each handle in the transaction
  before you write with it. The size of a value or of an array is enough. A read of no
  cells of an array makes no call and does not help.
- In a transaction, a part of an array write could be committed. When a write or a punch
  of an `Array` with several ranges that are not empty, or for more than one chunk, or
  `Array::set_size`, failed in DAOS, other parts of it could be in the transaction, and a
  commit after that stored them. After such an error, and after `DER_NOMEM` from any write,
  the transaction can now only be closed. An error of a read that a call makes before it
  writes does not do this. `DER_TX_RESTART` still asks for `Tx::restart`, which can return
  `Error::Unconfirmed` when a commit has asked for a restart before. All versions since
  0.1.0 have this. Until you update, do not commit after such an error.
- An update of about 2 GiB or more in a transaction is now refused with
  `Error::InvalidArgument`. By the source of DAOS, libdaos cannot count its bytes there,
  and the commit can fail with an error that has nothing to do with it. An array call
  counts with its largest part in one chunk; `Tx` tells how the bytes are counted. On an
  object of an erasure-code class the commit can still fail in this way with less. An
  update with a condition, and `Kv::put_if_absent`, are now refused too when they are given
  no transaction, because libdaos can make one for them. This comes before they look for
  the key. Other updates without a transaction do not have this limit.
- A punch of 2^31 or more akeys, and a fetch or an update with as many extents for one
  akey, are now refused with `Error::InvalidArgument`, with and without a transaction.
  libdaos counts them in 32 bits with a sign.
- Links in the directories of a path now work in every call when they have an
  absolute value in a subdirectory, which was `EINVAL`, or end with `..`, which was
  `ENOTSUP`.
- `rename`, `rename_dir`, `layout`, `read_dir_plus` and `set_dir_defaults` no longer
  return `ENAMETOOLONG` for a path that has more than 4095 bytes only when its links
  are followed.
- A call through a symbolic link could go to the directory that the link led to
  before, on every supported release of DAOS and since 0.1.0. An example: a
  mount had read `/current/x` while `/current` led to `/v1`, and kept the handle
  of `/v1` in its cache. After another client had replaced the link by one to
  `/v2`, `remove_file("/current/x")` removed `/v1/x` and returned `Ok`. The same
  happened to every call that removes a file or a directory, opens, reads, writes
  or creates a file, creates or lists a directory, or asks for metadata, the type
  or the existence of an entry. `rename`, `rename_dir`, `layout`, `read_dir_plus`
  and `set_dir_defaults` do not use the cache and were not affected. A directory
  that was reached through a link is no longer kept there.
- After another process had moved a directory and put another one, or a link, in
  its place, the same calls could go on in the old directory: `remove_file`
  removed the old file and returned `Ok`. A call that creates an entry looked at
  the directory just above it first, so `write` and `create_dir` missed only a
  change further up the path: `write("/a/b/f")` replaced the old file when `/a`
  had been moved. All versions since 0.1.0 have this. A call that creates or
  removes an entry or opens a file for writing now looks up every directory of
  its path each time. Read-only calls still use the cache. See
  `dir_cache_capacity`.
- `write`, `create`, `create_dir` and other calls that create an entry could do
  so in a directory that another client had removed before the call began, and
  return `Ok`. The new entry could not be found anywhere. It took two threads of
  this process: one had looked the directory up before, and put it back into the
  cache after the other had found it outdated and dropped it. In the same way
  `read_dir` could return an empty list, and other calls `ENOENT`, for a directory
  that had been made again. All versions since 0.1.0 have this.
- Calls that only read could go on with an old directory although a lookup of this
  mount had already found that the path leads elsewhere. What the lookup of a
  directory finds changed now leaves the cache, with everything below it, and an
  earlier lookup that ends later does not put it back. Until then these calls can
  still find the old directory. See `dir_cache_capacity`.
- A removal could check an entry in one directory and remove one in another. When
  another client replaced a link or a directory on the path during the call, the
  entry of the same name in the other directory was removed, with everything below
  it by `remove_dir_all` and `remove_all`. It could be of another kind, a file for
  `remove_dir` or an empty directory for `remove_file`. All versions since 0.1.0
  have this, 0.2.2 in fewer cases. A recursive removal in 0.2.2 could also empty
  the first directory and then fail with `ENOENT`. The check and the removal now
  use the same directory.
- `remove_dir_all` and `remove_all` could remove new files from a directory that
  another client had moved out of the tree. The call went on in the directory at its
  new place. All versions since 0.1.0 have this without DTX, and 0.2.2 also with DTX
  on DAOS 2.6. The call reads up to 1024 names at a time. Before it uses them, it now
  checks that the directories are still in place. It can miss a later move, and the
  move of a directory above the tree.
- The same two calls in 0.2.2 did not end when they came to a directory that is
  below itself. A failed `rename` without DTX can leave one, when another client has
  put a directory in the place of the file. Where the crate removes the entries one
  by one, the calls now fail with `ELOOP`. With DTX on DAOS 2.8 this is left to
  libdfs, which does not notice such a directory and can run out of stack.
- `rename` and `rename_dir` could take the two paths from different states of the
  container when another client replaced a link or moved a directory during the
  call. The entry went from the directory behind the old link into the one behind
  the new, and replaced a file there, even when both arguments were the same.
  `rename_dir("/p", "/p/new")` could move a new `/p` into itself, where no path leads
  to it. Versions 0.2.0 to 0.2.2 have this: without DTX for a file that gets a new
  name, with DTX for every move. Both paths are now resolved twice, and again when
  the results differ. When they still differ at the fourth attempt, the call fails
  with `EAGAIN`.
- `set_dir_defaults` could set the defaults of a directory that its path never led
  to: the path went through one link twice, and another client replaced the link
  during the call. Versions 0.2.0 to 0.2.2 have this on every writable mount with
  DAOS 2.6.4 or later. The call resolves its path twice as well.
- `write`, `create` and other calls that create a file could fail with `ENOENT` when
  another client removed the file of this name during the call, and `write` also
  with `EEXIST` when the parent is a link. They now try once more in the same
  directory.
- `create_dir_all` failed with `ENOSPC` when another client had made the
  directory with the last space of the pool. All versions since 0.1.0 have this.
- Without DTX, removals and `rename` in 0.2.2 returned `ENOENT` when another client
  had put a new entry of the same kind under the name at each of four attempts,
  although there was one. This is `EAGAIN` now.
- Without DTX, `remove_file`, `remove_all` and `rename` in 0.2.2 could return
  `Error::Unsupported` for a file that another client had moved away and back
  during the call. This can still happen, but only when the file was away just
  when its name was checked.
- Some calls returned the error of a handle that could not be released in place
  of the one that had made them fail.

With an older version, set `dir_cache_capacity` to 0 when the mount is made, if
other processes replace links, or move, remove or replace directories. Calls then
do not begin in an outdated directory. A connection that shares an existing mount
also shares its cache. This does not help against changes during a call. So do not
replace a link or a directory while another client removes or moves entries through
it. If that has happened during a removal that failed, look at both directories
before you repeat it.

This version still keeps directories for calls that only read. When another process
has moved, removed or replaced a directory, a read can return a file of the old one,
and a write or a removal with the same path then changes the file in the new one.
Set `dir_cache_capacity` to 0 in this version too when other processes do this to
directories that you read. Reads take longer then.

A failed `rename` without DTX can leave two names for one file, also when no other
client does anything. Removing one of them empties the file under the other. See
`rename` for how to check this and recover before you remove either.

No version can notice every change during a call, with or without DTX:

- What is created or moved can end up where no path leads to it, when its new
  directory is removed or replaced. For `rename_dir` this is a directory with
  everything in it.
- A write through an open file can succeed after the file was removed or replaced,
  and no path leads to the data. Finish all writes before you remove or replace a
  file.
- An entry that has just got the name can be removed or replaced instead of the one
  that was checked, a file by `remove_dir` for example.
- A recursive removal can remove files from a directory that another client has
  moved out of the tree, also files that were created there after the move.
- A file that one client moves while another one removes it can be empty under its
  new name when one of the two calls runs without DTX, also when a call fails. Look
  at both names and at the content then.
- A file that takes the place of the directory during `set_dir_defaults` can become
  unreadable.

With DTX, `rename` and `rename_dir` can go on for ever when another client or another
thread puts an entry under the new name during the call and nothing had this name
before. This is so since 0.2.0, on DAOS 2.6.0 to 2.8.1. The cause is the defect that
"Fixed" names for restarted transactions (DAOS-20224). Here libdfs makes the
transaction, and the crate cannot avoid it. In a test on DAOS 2.8.1 in which several
processes moved files to one new name at the same time, it happened within seconds. Let
clients that move something to one new name, or create it, do so one after the other.
By the source of DAOS the same defect can crash the process when the entry that moves
has extended attributes that are large, or that another client changes during the call.
Also by the source, moves with DTX into a new directory can end an engine when they run
at the same time, with different names too. `rename` tells more about all of these.

See `Dfs` for the rules for other clients, and `rename` for the steps to recover.

### Added

- `Error::Unconfirmed` and `Error::is_unconfirmed`: a transaction cannot go on, and it
  is not known whether it was committed.

### Changed

- `Kv::put_if_absent`, and an update with `DKEY_INSERT`, `AKEY_INSERT` or these two and
  no other condition, look for the dkey first when they are given no transaction.
  When it is not there, they send the value without a transaction, and ask DAOS to
  store it only if there is no such dkey. This can overwrite a value when, after the
  look, another client commits a transaction that removes the dkey and then writes it,
  also when there was none to remove (DAOS-20232). When the answer of the servers was
  lost, which is rare, an insert of more than about 19,000 bytes can find its own
  value and tell that the key exists. While the servers move shards of the object, one of
  any size can. An update goes on in a transaction, as before, when the dkey is there, and
  in some cases when another client makes it after the look; see `Cond`.
  The look takes one or two requests, and there can be a second look after DAOS has
  refused the value. Nothing changes for objects of an erasure-code class and of a type
  that `ObjectType` does not name.
- A call that creates or removes an entry or opens a file for writing looks up
  each directory of its path. Before, it used the directory in the cache, and
  checked it when it created an entry. `rename`, `rename_dir` and
  `set_dir_defaults` resolve their paths twice. In a test on one server with DAOS
  2.6.4 and 2.8.0 and files four directories deep, creating or overwriting a file
  took 0.1 to 0.4 ms longer, removing it 0.5 to 0.7 ms, and moving it 1.1 to
  1.7 ms. With a `dir_cache_capacity` of 0 only moves took longer.
- `remove_dir_all` and `remove_all` make some more lookups for each directory where
  they remove the entries one by one.
- A call that creates an entry uses the defaults that the lookup of the directory
  finds, unless it is given others. Before, a mount could go on with the ones it had
  found when it cached the directory, after another process had changed them with
  `set_dir_defaults`.
- A directory stays in the cache only when its lookup met no symbolic link. With a
  cache a path through a link can take two walks on every call, the second one to
  follow the links. Paths without links are cached for calls that only read, as
  before.
- Since 0.2.0 a move over an existing entry drops the extended attributes of the old
  one. The documentation of `rename` and `rename_dir` says so now, and `rename`
  tells how to keep those of a file.
- `daos::mock` is closer to DAOS, and a test that relies on the old results can fail.
  `Container::query` does not count a handle that the servers forgot, and they do not
  refuse a destroy without force because of it. The crate itself still refuses to
  destroy a container when this process has it open under the same pool and container
  strings. After a destroy with force by the UUID, reads and writes of objects return
  `DER_NO_HDL`, calls about the container `DER_NONEXIST`, a new mount `ENOENT`, and
  calls on an older mount `EINVAL` when they need the servers. Objects and transactions
  still open, and a commit fails also when the transaction has only read. A mount
  follows `DFS_USE_DTX` of the process. Before, `Dfs::effective_consistency` did so,
  but a move did not.

## [0.2.2] - 2026-12-31

Fixes only; the API is the one of 0.2.0.

### Fixed

- Creating a file or directory could replace an existing one with an empty one
  and lose its content. On DAOS 2.6 and 2.8 the requests by which libdfs
  creates an entry do not see a name that a replacing `Dfs::rename` or
  `Dfs::rename_dir` has just left (DAOS-20232), for a time that no setting
  limits. In tests on DAOS 2.6.4 and 2.8.1, `OpenOptions::create` and
  `create_new` and `Dfs::create_dir`, called right after a replace, lost the
  entry in all of 40 tries. `Dfs::write`, `Dfs::create`, `Dfs::writer` and
  `create_dir_all` were affected as well, on every mount. The crate now looks
  for the name first: an existing file is opened, and emptied only by the calls
  that do so with every file, and `create_new` and `create_dir` return `EEXIST`.
- `remove_file`, `remove_all` and `remove_dir_all` on a mount without a
  distributed transaction (DTX) emptied a file with such a name and then
  returned `ENOENT`, and `Dfs::rename` left it under two names. They now return
  `Error::Unsupported`, and the file keeps its content and its one name, except
  for a removal in a full pool (see below). The entry can be removed or moved
  through a mount with DTX. A recursive removal ends at such an entry: what it
  removed before stays removed, also the entries of a directory with such a
  name.
- `remove_dir_all` and `remove_all` on DAOS 2.6.0 to 2.6.4 left data in the
  pool that no name leads to: the recursion of libdfs passes over entries. In a
  test, 20 of 40 files kept their data. The crate now removes the entries of a
  tree itself on DAOS 2.6, and on every mount without DTX. What earlier
  removals left is not cleaned up.
- `Kv::put_if_absent` and an object update with `Cond::DKEY_INSERT` or
  `AKEY_INSERT` could overwrite a value that exists. The servers of DAOS 2.6.0
  to 2.8.1 take a key for absent after one transaction has removed it and
  written it again (DAOS-20232): in a test on DAOS 2.6.4 and 2.8.0 each of the
  three overwrote 20 of 20 such values. A punch with `Cond::PUNCH` and an
  update with `DKEY_UPDATE` or `AKEY_UPDATE` did not find such a key.
- `Container::array_create` could replace the cell and chunk size of an array
  that exists, and so make its data unreadable, for the same reason: when one
  transaction had removed and written again the value that holds them. Only a
  program that writes to an array through `Object` or another library does that.
- An object update with `Cond::AKEY_INSERT` or `AKEY_UPDATE` could overwrite
  akeys that exist, or write ones that do not, in more cases. DAOS before 2.8.1
  ignores these conditions beside one on the dkey, for an object of an
  erasure-code class and for larger updates in a container with deduplication
  (DAOS-19258). On objects of the key-value and array types the servers of every
  release ignore `AKEY_INSERT`. In a transaction libdaos takes all akeys of an
  update for absent when one of them is.
- An object fetch with several akeys answered for the first one only on an
  object of a key-value or array type, and reported success: in pools made with
  DAOS 2.6 and later a dkey has one value there, whatever the name of the akey.
  `Fetch` now returns `Error::InvalidArgument` for more than one akey on such an
  object, and so does `Update`, which the servers refused. `daos::obj` describes
  these objects.
- Three calls ended the engine that holds the key (DAOS-20014, in every release
  so far; seen in tests on DAOS 2.6.4 and 2.8.0): `Kv::put_if_absent` in a
  transaction and, on an object of the types of key-value objects and arrays,
  `Object::punch_dkey_with` with `Cond::PUNCH` in a transaction and the commit
  after a listing with `Object::akeys_in`. `akeys_in` now returns
  `Error::Unsupported` there, except in a snapshot transaction.
- `daos::mock` passed over entries of a listing when others were removed
  between two list calls, and gave a written file the time of a `rename` as the
  one of its last modification. Its commit of a transaction replaced each object
  as a whole, and what other threads had written to the object meanwhile was
  lost. It kept a value for each akey also on the objects that have one for a
  dkey, and took updates that the servers refuse: records in the place of a
  single value and the reverse, records of another size than those that are
  there, and an akey that is named twice.

### Changed

- An open with `create` of a file that exists no longer looks at the object
  class of the call or of the directory. It failed with `EINVAL` when the pool
  could not use that class, and could end the process in
  `reserve_grp_by_rf`. In the same way `create_new`, `create_dir` and
  `create_dir_with` now return `EEXIST` for an existing name, and
  `create_dir_all` succeeds for an existing directory, before libdfs looks at
  the class. What `create_dir_with` itself refuses, an erasure-code class and a
  library older than DAOS 2.6.4, still comes first. A program that relied on
  `EINVAL` before it removes the old file should check the class first. For a
  class with a fixed number of groups `Container::generate_oid` returns an error
  when the pool cannot place it. For one with as many groups as fit (`SX`,
  `*_GX`) it can end the process in the same function, see "Known limitations"
  in the README.
- In a pool without free space for metadata an open with `create` and without
  `truncate` now opens an existing file, and `create_dir_all` succeeds for an
  existing directory. Until now libdfs asked for the space of a new entry
  first, so both failed with `ENOSPC`. The other calls that create keep that
  answer and leave an existing entry alone: `create_new`, `create_dir`,
  `create_dir_with` and, for an entry that is no directory, `create_dir_all`
  return `ENOSPC` there and not `EEXIST`, and `Dfs::create`, `Dfs::write`,
  `Dfs::write_with`, `Dfs::writer` and an open with `create` and `truncate`
  return it before they empty the file. The crate asks the servers for the
  space itself, with a request that they refuse in any case. (DAOS before
  2.8.1 stores 88 bytes beside the entry instead when the directory has an
  erasure-code class. The crate then removes them again; if that fails they
  stay until the entry is removed, and libdfs does not read them.) An open
  with `truncate` and without `create` now does the same; until now it could
  fail with `ENOSPC` there after it had removed all but the first chunk of the
  file. This cannot find every lack of space (see `OpenOptions::truncate`),
  and as before it does not cover the space for data: when only that is
  missing, an existing file is emptied and the write fails, see "Rules that
  protect data" in the README.
- `Kv::put_if_absent`, `Container::array_create`, updates with a condition and
  punches with `Cond::PUNCH` look for the key with a fetch and then write or
  punch without a condition, in one transaction. Without a transaction of the
  caller, and always in `array_create`, the call makes one, commits it, and
  starts again when DAOS asks for a restart. So these calls take longer, and
  their errors can have the `op` of a call for the transaction. As every read
  in a transaction, a condition does not see what the same transaction wrote.
  A condition on the dkey and one on the akeys can be used together on every
  release. `Cond` has the details.
- `remove_file`, `remove_dir`, `remove_dir_all` and, on DAOS 2.6 and without
  DTX, `remove_all` look for the entry with `dfs_lookup_rel` and not with
  `dfs_stat`, which also reads the size. So `remove_file` can now remove a file
  that has lost data together with a target of the pool. The error of a missing
  entry has `op` `"dfs_lookup_rel"` in the first three; in `remove_all` it stays
  `"dfs_remove"`.
- One more request is made to create a file or directory, also when the call
  finds the name and empties the file or returns `EEXIST`. On a mount without
  DTX the crate opens each file that it removes, and before a removal or a move
  sets the owning group of the file to the one it has (`dfs_osetattr`). The
  times of its last change and of its last access (`Metadata::changed` and
  `accessed`) can move forward by that, also when the call fails; the one of its
  last modification stays. It can undo a change of the group that another client
  makes at the same time, and an entry that another client creates under the
  name at that moment can get and keep the group of the old file. The request
  needs free space for metadata in the pool: without it a move fails with
  `ENOSPC`, and a removal goes on without the check. A mount with DTX makes no
  such request. With a library that lacks `dfs_osetattr`, `dfs_lookup_rel` or
  `dfs_obj2id`, the calls return `Error::MissingSymbol`, and so do those that
  look for free space with one that lacks `dfs_obj2id` or the object functions
  of libdaos; every release of DAOS 2.6 and 2.8 has them. Removing takes longer
  by that: in a test with files of 4 KiB and 1 MiB on DAOS 2.8.1 without DTX, 16
  to 28% fewer files were removed per second than with 0.2.1.
- `daos::mock` treats the names that a replace left as the servers do, and
  the recursion of its `dfs_remove` passes over entries as DAOS 2.6.0 to 2.6.4
  does. Its `Container::generate_oid` and the creation of a directory refuse a
  class that does not fit its pool of 8 targets, as creating a file did before.
  An erasure-code class given for the directories of a container is dropped for
  the default there, as DAOS 2.6.5 and 2.8 do.
- The documentation says that DAOS 2.6 is affected by the names that a replace
  leaves, that `set_dir_defaults` (DAOS 2.6.4 and later) returns `ENOENT`, or
  `ENOSPC` in a full pool, for a directory that has just replaced another one,
  that the balanced mode is not meant for production before DAOS 3, that
  `EffectiveConsistency::Dtx` holds for each libdfs call and not for a method
  that takes several, and that `effective_consistency` can answer `NoDtx` for a
  mount with DTX on a release after 2.8.1 (DAOS-20070). `Dfs::rename` describes
  how to replace a file without DTX, and what happens to a file that another
  client creates under the new name during the call. `File::read_at`,
  `Array::read_at` and the README say that a read can miss a part of the data,
  and succeed, while another client removes, replaces or shortens the file or
  the array. `daos::obj` says that a punched key can keep its kind of value and
  its record size for some time.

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

[Unreleased]: https://github.com/potatogim/rust-daos/compare/v0.2.3...HEAD
[0.2.3]: https://github.com/potatogim/rust-daos/compare/v0.2.2...v0.2.3
[0.2.2]: https://github.com/potatogim/rust-daos/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/potatogim/rust-daos/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/potatogim/rust-daos/compare/v0.1.2...v0.2.0
[0.1.2]: https://github.com/potatogim/rust-daos/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/potatogim/rust-daos/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/potatogim/rust-daos/releases/tag/v0.1.0
