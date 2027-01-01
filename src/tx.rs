// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Transactions: [`Tx`] and [`Container::transaction`](crate::Container::transaction).
//!
//! A transaction lives on the thread that opened it: `Tx` is neither `Send`
//! nor `Sync`, because DAOS does not support the operations of one
//! transaction from several threads ("Invoking operations of one TX with
//! events from multiple event queues, including with NULL events from
//! multiple threads, is not currently supported", `daos_api.h`). Iterators
//! and builders that borrow a `Tx` inherit this.
//!
//! The crate never opens a transaction with `DAOS_TF_ZERO_COPY`: without it
//! libdaos copies the data of an update during the call, which is what makes
//! borrowed buffers sound.
//!
//! # Which calls belong to a transaction
//!
//! Only those that are given it, also inside the closure of
//! [`Container::transaction`](crate::Container::transaction):
//!
//! - calls with an argument `tx: Option<&Tx>`, such as
//!   [`Kv::put`](crate::Kv::put) and
//!   [`Object::write_records`](crate::Object::write_records), with `Some(tx)`;
//! - an update or fetch built with [`Object::update`](crate::Object::update) or
//!   [`Object::fetch`](crate::Object::fetch), with `.tx(tx)` before `.execute()`;
//! - listings made with [`Object::dkeys_in`](crate::Object::dkeys_in),
//!   [`Object::akeys_in`](crate::Object::akeys_in) and
//!   [`Kv::keys_in`](crate::Kv::keys_in).
//!
//! Any other call is an operation of its own, and an abort does not undo it.
//! DFS calls and the operations of an event queue cannot join a transaction.
//!
//! Without a transaction of the caller an update or a punch with a condition makes
//! one for itself. An update that inserts a key first looks whether it can do without
//! ([`Cond`](crate::obj::Cond) tells when), and
//! [`Kv::put_if_absent`](crate::Kv::put_if_absent) makes one only for an object of an
//! erasure-code class. [`Container::array_create`](crate::Container::array_create)
//! cannot join that of the caller. The crate makes none for it, but libdaos can, for an
//! object of an erasure-code class while a parity shard is missing.
//!
//! # What a transaction reads
//!
//! A read in a transaction does not see what the same transaction wrote,
//! only what was committed before (or, in a snapshot transaction, the
//! snapshot). This holds for fetches, listings, KV gets, array reads and
//! sizes and key queries, and for the conditions of updates and punches: of
//! two inserts of one key in the same transaction both succeed, and the second
//! value stays. Keep a value that is needed again in the program. After a restart a read
//! can find what an earlier run wrote: when the commit of that run was applied, and only
//! the answer was lost ([`Tx::commit`]).
//!
//! The counters of a read from a byte array can follow the size that the array has
//! outside the transaction or the snapshot; [`daos::array`](crate::array) tells when.
//!
//! [`Array::set_size`](crate::Array::set_size) looks at the array in the same
//! way. After a write in the same transaction it can return `Ok` and still
//! leave cells of that write behind the new end, or put a zero over the new
//! last cell. Set the size first and write after it, or commit the writes
//! before.
//!
//! # Transactions that make an object
//!
//! The first write to an object makes it, and does so in each of its shards: the
//! first write that goes there. Transactions of several callers must not do this at
//! the same time: an engine of DAOS 2.8.1 can end. Threads of one process count as
//! callers.
//!
//! In tests with metadata on a block device and four threads, transactions that
//! inserted a key ended the engine after 94 seconds when each round had a new
//! object, and not in 15,620 rounds with an object that existed. A trace of the
//! engine showed a commit that used the record of an object from a transaction
//! that the servers had refused.
//!
//! So let one caller make the object before others write to it in transactions. A
//! write in a transaction counts only after a successful commit. What is enough
//! depends on the class:
//!
//! - one group of shards without erasure code, like `S1` or `RP_2G1`: one write, with
//!   any key;
//! - several groups, like `SX`: one write to each group. The dkey decides to which
//!   group a write goes, and the crate does not tell which one it is;
//! - erasure code: one write to each shard. A small value goes to one data shard of
//!   its group and to the parity shards, and not to the other data shards. So a dkey
//!   can exist while shards of its group do not.
//!
//! After a punch of the whole object make it again in the same way, because the
//! servers remove what is left of it some time later. When the servers run with
//! `DAOS_DKEY_PUNCH_PROPAGATE` set, which is not the default, this is also so for a
//! shard after its last dkey is removed, and for that of a directory after its last
//! entry is. The object can have keys in other shards then.
//!
//! As long as a transaction can be the first write to a shard, let no other one that
//! writes to the object run at the same time. When you cannot tell, this is so for
//! all transactions of that object. A punch is a write here, also one of a key that
//! does not exist.
//!
//! The rule is for your transactions, also when you give them to a call of this
//! crate, and for the ones that these calls make:
//!
//! - every update and every punch with a condition on an object of an erasure-code
//!   class, also when the key exists, and
//!   [`Kv::put_if_absent`](crate::Kv::put_if_absent) on such an object;
//! - an update with [`Cond::DKEY_INSERT`](crate::obj::Cond::DKEY_INSERT),
//!   `AKEY_INSERT` or these two, and no other condition, on an object of a type that
//!   [`ObjectType`](crate::obj::ObjectType) does not name. On any other object
//!   without erasure code, updates and punches with a condition write in a
//!   transaction of their own only after they have found the dkey;
//! - by the source of DAOS, a punch of a whole object that has several groups of
//!   shards: [`Object::punch`](crate::Object::punch), [`Kv::destroy`](crate::Kv::destroy)
//!   and [`Array::destroy`](crate::Array::destroy). libdaos can make a transaction then.
//!   In a DFS container the removal of a file or a directory punches its object in the
//!   same way, also without DTX, and so does a move that replaces one. Without DTX the
//!   crate refuses a move when it finds something at the new name, but another client can
//!   put something there after that;
//! - by the source of DAOS, moves and removals with DTX:
//!   [`Dfs::rename`](crate::Dfs::rename), [`Dfs::rename_dir`](crate::Dfs::rename_dir),
//!   [`Dfs::remove_file`](crate::Dfs::remove_file),
//!   [`Dfs::remove_dir`](crate::Dfs::remove_dir),
//!   [`Dfs::remove_dir_all`](crate::Dfs::remove_dir_all) and
//!   [`Dfs::remove_all`](crate::Dfs::remove_all). They write to the directories of their
//!   paths. In one of a class like `S1` only the first entry makes a shard. In one of an
//!   erasure-code class, or with several groups, it can be any entry. A removal also
//!   punches the object of the file or directory, and a move the one of what it replaces.
//!   Such an object can be new as well, for example that of a file without data. A
//!   symbolic link has none.
//!
//! All this holds while the shards of an object stay where they are. While the
//! servers rebuild, or targets are drained, reintegrated or added, shards come to new
//! places, and the next write there is the first one again. libdaos can then also make
//! a transaction of a single update or punch that is given `None`, and of a change
//! without DTX in a directory. In a directory of an erasure-code class it can do so as long
//! as a shard is missing. The crate does not see any of this. Let only one caller at a time
//! write to an object during this time, with or without a transaction.
//!
//! # When the pool loses or gets a target
//!
//! An open object handle knows on which targets its object is. After such a change a read
//! in a transaction brings this up to date, and so do most calls without one. A write in a
//! transaction does not. The commit then asks for a restart, and brings at most one of the
//! old handles up to date. With another one the transaction would restart again and again
//! (DAOS 2.6.0 to 2.8.1).
//!
//! So after such a commit the crate makes a small read of its own through each handle that
//! was open by then, before it writes in a transaction next, and repeats this from time to
//! time while the commits of the container connection ask for restarts. The read asks for
//! the size of a value or an array. It is not a part of the transaction and adds no
//! conflict. The crate leaves it out when the handle has read in a transaction since.
//!
//! It still takes one restart or more until all handles are up to date. There is no fixed
//! number, because servers can learn of the change later than this process. So a transaction
//! can reach its limit of restarts because of this. Later ones on the same connection go on
//! with the reads, but not always the very next one.
//!
//! # Threads
//!
//! Neither a move of a `Tx` to another thread nor its use from one compiles:
//!
//! ```compile_fail,E0277
//! fn send<T: Send>(_: T) {}
//! fn f(c: &daos::Container) {
//!     let tx = c.tx(daos::tx::TxMode::ReadWrite).unwrap();
//!     send(tx);
//! }
//! ```
//!
//! ```compile_fail,E0277
//! fn f(c: &daos::Container) {
//!     let tx = c.tx(daos::tx::TxMode::ReadWrite).unwrap();
//!     std::thread::scope(|s| {
//!         s.spawn(|| tx.epoch());
//!     });
//! }
//! ```

use std::cell::{Cell, RefCell};
use std::collections::hash_map::RandomState;
use std::fmt;
use std::hash::{BuildHasher, Hasher};
use std::marker::PhantomData;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use crate::conn::{require, state, ContConn};
use crate::cont::Container;
use crate::error::{Error, Result};
use crate::obj::ObjInner;
use crate::slots::{Write, Writes};
use crate::sys::api::Group;
use crate::sys::{self, daos_handle_t};

/// Mode of a transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum TxMode {
    /// Reads and writes.
    #[default]
    ReadWrite,
    /// Reads only (`DAOS_TF_RDONLY`).
    ReadOnly,
}

/// Options of [`Container::transaction_with`](crate::Container::transaction_with).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct TxOptions {
    /// Restarts after which the last `DER_TX_RESTART` error is returned;
    /// `None` retries without a limit (restart is the normal conflict path
    /// in DAOS). When a commit was answered with this error, it can have been applied
    /// all the same. [`Tx::commit`] tells how to do the same again without harm.
    pub max_restarts: Option<u32>,
}

impl TxOptions {
    /// Default options (no restart limit).
    pub fn new() -> Self {
        Self::default()
    }

    /// Bound the number of restarts.
    pub fn max_restarts(mut self, n: u32) -> Self {
        self.max_restarts = Some(n);
        self
    }
}

/// State of a transaction as the crate tracks it. libdaos (`obj_tx.c`, the
/// same in 2.6.4 and 2.8.1) allows `daos_tx_abort` and `daos_tx_commit` only
/// in its `TX_OPEN` state and `daos_tx_close` in every state; a commit that
/// fails with an error other than `DER_TX_RESTART` leaves the transaction
/// aborted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxState {
    /// `TX_OPEN`.
    Open,
    /// `TX_COMMITTED`.
    Committed,
    /// Aborted by the caller, or given up after a restart error or a failed
    /// commit.
    Aborted,
    /// A call returned `DER_TX_RESTART` (`TX_FAILED`): only restart or close.
    NeedsRestart,
    /// The commit failed with an error other than `DER_TX_RESTART`
    /// (`TX_ABORTED` in libdaos), or a write that can be there in part: only close.
    Failed,
    /// It cannot go on after a restart, and a commit before that one may have been
    /// applied: only close.
    Unconfirmed,
}

/// An open transaction on a container. See the [module docs](self).
///
/// A call belongs to it only when it is given the transaction (see the
/// [module docs](self)); with `None` it is an operation of its own.
/// Dropping an open transaction that was not committed aborts it.
///
/// A write that fails in DAOS can leave a part of itself in the transaction. This is so
/// for any write that fails with `DER_NOMEM`. It is also so for an array call with several
/// ranges that are not empty or for more than one chunk, and for
/// [`Array::set_size`](crate::Array::set_size), after any error but `DER_TX_RESTART`. The
/// transaction then does not read, write, commit or restart any more. Close or drop it.
/// An error of a read does not end the transaction in this way, also when the call reads
/// before it writes. What the crate refuses before it calls DAOS does so only with
/// [`Error::Unconfirmed`].
///
/// In a transaction libdaos counts the bytes of an update in 32 bits with a sign. So the
/// crate refuses one of more than 2,147,483,647 bytes, and adds 24 bytes for each akey
/// before it looks. An array write counts with its largest part in one chunk, and
/// [`Array::set_size`](crate::Array::set_size) with one cell, each with 24 bytes more. On
/// an object with erasure code libdaos adds parity and copies, and the commit can fail
/// with less.
///
/// [`Tx::commit`] and [`Tx::abort`] leave the handle open: close or drop the
/// value before the container is closed. While a `Tx` exists,
/// [`Container::close`] does not succeed. It returns [`Busy`](crate::Error::Busy) at its
/// deadline, or at once an error that keeps the connection open anyway.
pub struct Tx<'c> {
    pub(crate) cont: Arc<ContConn>,
    th: daos_handle_t,
    state: Cell<TxState>,
    read_only: bool,
    snapshot: bool,
    closed: Cell<bool>,
    /// How often this one was restarted.
    restarts: u32,
    /// A commit of `th` was answered with `DER_TX_RESTART`, so the servers may have
    /// applied it. They know it again by the id that belongs to `th`.
    sent: Cell<bool>,
    /// What was written with `th`.
    writes: RefCell<Writes>,
    _container: PhantomData<&'c Container>,
    /// Not `Send`, not `Sync`.
    _thread: PhantomData<*const ()>,
}

impl fmt::Debug for Tx<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tx")
            .field("state", &self.state.get())
            .field("read_only", &self.read_only)
            .field("snapshot", &self.snapshot)
            .finish()
    }
}

/// Open a transaction (`daos_tx_open`). The caller is in the gate of `conn`.
fn open_handle(conn: &ContConn, read_only: bool) -> Result<daos_handle_t> {
    let flags = if read_only { sys::DAOS_TF_RDONLY } else { 0 };
    debug_assert_eq!(flags & sys::DAOS_TF_ZERO_COPY, 0);
    let mut th = daos_handle_t::default();
    // SAFETY: live container handle (gate held); out-pointer to a local;
    // flags never contain DAOS_TF_ZERO_COPY; ev NULL.
    let rc = unsafe {
        conn.backend
            .daos_tx_open(conn.coh, &mut th, flags, std::ptr::null_mut())
    };
    if rc != 0 {
        return Err(conn.noted(Error::daos_at("daos_tx_open", rc, conn.target())));
    }
    Ok(th)
}

/// The longest pause before the next restart of a transaction that was restarted
/// `n` times: none at first, then 16 µs, and four times as much each time up to
/// about a second. `daos_tx_restart` has the same pauses.
fn longest_pause(n: u32) -> Duration {
    match n {
        0 => Duration::ZERO,
        _ => Duration::from_micros(16 << (2 * (n - 1).min(8))),
    }
}

/// Wait for a random time up to [`longest_pause`], so that transactions that
/// keep each other from committing do not start again together.
fn pause(n: u32) {
    let most = longest_pause(n).as_micros() as u64;
    if most > 0 {
        // Each `RandomState` has other keys, and so another hash of nothing.
        let random = RandomState::new().build_hasher().finish();
        std::thread::sleep(Duration::from_micros(random % (most + 1)));
    }
}

/// Record a native transaction that may still be open after its close returned
/// `closed`. Nothing is recorded when it was closed, when another process owns
/// it, or when the container is closed.
fn keep_unless_closed(cont: &Arc<ContConn>, closed: &Result<()>) {
    match closed {
        Err(Error::Daos { code, .. }) => {
            ContConn::keep_tx(cont, state::pack(state::TX_FAILED, code.value() as u32))
        }
        Err(Error::Forked {
            created_pid,
            current_pid: 0,
        }) => ContConn::keep_tx(cont, state::pack(state::TX_ORPHANED, *created_pid)),
        _ => {}
    }
}

impl<'c> Tx<'c> {
    pub(crate) fn open(cont: &'c Arc<ContConn>, mode: TxMode) -> Result<Tx<'c>> {
        let conn = cont.clone();
        require(conn.backend.as_ref(), Group::Tx)?;
        let _pass = conn.enter()?;
        let read_only = mode == TxMode::ReadOnly;
        let th = open_handle(&conn, read_only)?;
        conn.transactions.fetch_add(1, Ordering::SeqCst);
        drop(_pass);
        Ok(Tx {
            cont: conn,
            th,
            state: Cell::new(TxState::Open),
            read_only,
            snapshot: false,
            closed: Cell::new(false),
            restarts: 0,
            sent: Cell::new(false),
            writes: RefCell::default(),
            _container: PhantomData,
            _thread: PhantomData,
        })
    }

    pub(crate) fn open_snapshot(cont: &'c Container, epoch: u64) -> Result<Tx<'c>> {
        let conn = cont.conn.clone();
        require(conn.backend.as_ref(), Group::Tx)?;
        let _pass = conn.enter()?;
        let mut th = daos_handle_t::default();
        // SAFETY: live container handle; out-pointer to a local; ev NULL.
        let rc = unsafe {
            conn.backend
                .daos_tx_open_snap(conn.coh, epoch, &mut th, std::ptr::null_mut())
        };
        if rc != 0 {
            return Err(conn.noted(Error::daos_at("daos_tx_open_snap", rc, conn.target())));
        }
        conn.transactions.fetch_add(1, Ordering::SeqCst);
        drop(_pass);
        Ok(Tx {
            cont: conn,
            th,
            state: Cell::new(TxState::Open),
            read_only: true,
            snapshot: true,
            closed: Cell::new(false),
            restarts: 0,
            sent: Cell::new(false),
            writes: RefCell::default(),
            _container: PhantomData,
            _thread: PhantomData,
        })
    }

    /// True for a transaction opened on a snapshot: its epoch is fixed from
    /// the open.
    pub(crate) fn is_snapshot(&self) -> bool {
        self.snapshot
    }

    /// True for a read-only or snapshot transaction.
    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// True after `commit` succeeded.
    pub fn is_committed(&self) -> bool {
        self.state.get() == TxState::Committed
    }

    /// True when a call of this transaction returned `DER_TX_RESTART`;
    /// [`Tx::restart`] reopens it.
    pub fn needs_restart(&self) -> bool {
        self.state.get() == TxState::NeedsRestart
    }

    fn call(&self, op: &'static str, f: impl FnOnce(daos_handle_t) -> i32) -> Result<()> {
        if self.closed.get() {
            return Err(Error::InvalidArgument("the transaction is closed"));
        }
        self.cont.stamp.check()?;
        // Lifecycle calls are allowed while a container close waits: that
        // close waits for this transaction to end.
        let _pass = self.cont.gate.enter(true)?;
        let rc = f(self.th);
        if rc != 0 {
            let e = self.cont.noted(Error::daos(op, rc));
            if e.is_tx_restart() && self.state.get() == TxState::Open {
                self.state.set(TxState::NeedsRestart);
            }
            return Err(e);
        }
        Ok(())
    }

    /// Commit (`daos_tx_commit`). An error with
    /// [`Error::is_tx_restart`] means: call [`Tx::restart`] and run the
    /// operations again. A snapshot transaction cannot be committed.
    ///
    /// An error does not always mean that nothing was stored. In most cases
    /// `DER_TX_RESTART` tells of a conflict, and nothing was. But DAOS also returns it
    /// when the answer of the servers was lost, for example with a server, and then
    /// the commit can have been applied. Another error can leave this open too, also that
    /// of the first commit: most often one of the network or a timeout (`DER_HG`,
    /// `DER_UNREACH`, `DER_TIMEDOUT`), but libdaos can also send a commit again by itself
    /// and then fail for another reason, such as `DER_NOMEM`.
    ///
    /// After `DER_TX_RESTART`, [`Tx::restart`] goes on in a way that does not apply the
    /// same writes a second time, as long as the servers still know the first commit. After
    /// any other error of DAOS the `Tx` does not read, write, commit or restart any more:
    /// close or drop it.
    ///
    /// When you do the same again in a new `Tx`, the writes can be applied twice. Do this
    /// only when it does no harm, or when each `Tx`, the first one included, looks for an
    /// id of the operation before it writes. When the id is there, write nothing.
    /// Otherwise store it with the other writes, under a key of its own that no other
    /// operation overwrites. A look only after an error is not enough. An id that you find
    /// then tells that one of the commits stored it, but not which one. When you find none,
    /// a commit can still be on its way, for example after a timeout. The other values do
    /// not always tell even this much, because another client can have changed them since.
    ///
    /// When a commit was answered with `DER_TX_RESTART`, and a later one of the same `Tx`
    /// fails with any error, the first one can still have been applied.
    pub fn commit(&mut self) -> Result<()> {
        if self.snapshot {
            return Err(Error::InvalidArgument(
                "a snapshot transaction is not committed",
            ));
        }
        match self.state.get() {
            TxState::Open => {}
            TxState::Unconfirmed => return Err(self.unconfirmed()),
            _ => return Err(Error::InvalidArgument("the transaction is not open")),
        }
        let backend = self.cont.backend.clone();
        let r = self.call("daos_tx_commit", |th| {
            // SAFETY: an open transaction handle of this thread; ev NULL.
            let rc = unsafe { backend.daos_tx_commit(th, std::ptr::null_mut()) };
            let mut writes = self.writes.borrow_mut();
            match rc {
                0 => writes.committed(),
                _ if rc == -crate::DerCode::TX_RESTART.value() => {
                    let map = self.cont.pool_map();
                    writes.sent_back(map.as_deref());
                    self.cont.layouts.sent_back(map.as_deref());
                }
                // It can have failed before it prepared anything.
                _ => {}
            }
            rc
        });
        match &r {
            Ok(()) => self.state.set(TxState::Committed),
            // `call` has set NeedsRestart.
            Err(e) if e.is_tx_restart() => self.sent.set(true),
            // libdaos has aborted the transaction (or never opened the
            // commit); only close is left.
            Err(Error::Daos { .. }) => self.state.set(TxState::Failed),
            // Refused before the call (fork, closed handle): unchanged.
            Err(_) => {}
        }
        r
    }

    /// Restart after `DER_TX_RESTART`; the transaction is open again and empty.
    /// Only after a call of this transaction returned `DER_TX_RESTART`
    /// ([`Tx::needs_restart`]).
    ///
    /// There are two ways, because neither is right in all cases:
    ///
    /// - As long as no commit of this `Tx` was answered with `DER_TX_RESTART`, but a
    ///   read or a write was, this opens a new transaction of DAOS in the place of the
    ///   old one (`daos_tx_open`, `daos_tx_close`).
    /// - After a commit was, it starts the same transaction again
    ///   (`daos_tx_restart`), now and each further time. DAOS gives this answer after
    ///   a conflict, and also when it does not know whether the commit was applied.
    ///   The servers know the transaction by its id. When the one that handles the next
    ///   commit knows that the transaction was applied, it answers with success and does
    ///   not apply it a second time. The servers do not keep the ids for ever. When there
    ///   are very many, they forget those of old transactions: with the default settings
    ///   the ones from more than some ten minutes ago, and when there are still more, also
    ///   later ones. So restart it without delay.
    ///
    /// In the second case make the same writes again: to the same keys, and to the same
    /// ranges of records or cells, of the same objects, in the same order, with values of
    /// the same size. With writes to other places the next commit can go to a server that
    /// does not know the first one. Then both are applied.
    ///
    /// The transaction can also read what it has stored itself, when it runs again. And
    /// when its first commit was applied, the values of this one stay, also when the next
    /// run wrote other values to the same places.
    ///
    /// # Other writes after a restart
    ///
    /// `daos_tx_restart` of DAOS 2.6.0 to 2.8.1 leaves parts of the old writes in
    /// the new ones (DAOS-20224). Where this does harm, the crate refuses the write
    /// with [`Error::Unconfirmed`]. Close or drop the `Tx` then: it does not read, write,
    /// commit or restart any more. An abort would not undo the commit that may have been
    /// applied before.
    ///
    /// The crate compares the writes of each run one by one, in their order. An array call
    /// for no cells at all does not count. After a commit was answered with
    /// `DER_TX_RESTART`, these are refused in the place of an earlier write:
    ///
    /// - a removed dkey, object or KV key in the place of a value, of records, of
    ///   written or punched cells of an array, or of removed akeys;
    /// - a small value, and small records or cells, in the place of large ones, or in the
    ///   place of punched cells;
    /// - punched cells in the place of a large write;
    /// - a value, records, or written or punched cells of an object without erasure code in
    ///   the place of any of these of an object with it;
    /// - an array write or punch with several ranges that are not empty, or for more than
    ///   one chunk, in the place of anything but the same call, and the reverse;
    /// - [`Array::set_size`](crate::Array::set_size) in the place of anything, and
    ///   anything in its place.
    ///
    /// Removed akeys are never refused. But when they come in the place of a call of one
    /// of the last two kinds, or when such a call itself asks for a restart, the crate no
    /// longer knows which places come after it, and refuses all other writes from there on.
    ///
    /// *Large* is a write of more than 4,840 bytes. An update counts with all its akeys
    /// together, and with 24 bytes more for each one after the first. An array write counts
    /// with its largest part in one chunk.
    ///
    /// On an object with erasure code libdaos can send some writes in the one way or in the
    /// other, and the crate does not know in which. These are
    ///
    /// - small records and cells, and punched cells;
    /// - small single values of more than 4,096 bytes;
    /// - updates that come near to 2 GiB with their parity and copies. This can be so from
    ///   about 400 MiB of data on, and earlier with very many extents.
    ///
    /// In the earlier run such a write counts as large, and in the later one as small. So
    /// it is accepted in its own place only when the object, the sizes and the extents are
    /// the same in each run.
    ///
    /// All other writes are made. So a transaction that makes the same writes in the same
    /// order each time, with the same ranges and values of the same size, is refused none
    /// of them, with two exceptions: `set_size`, and what comes after an array write or
    /// punch with several ranges that are not empty, or for more than one chunk, when this
    /// call has itself asked for a restart. The call is then refused too.
    ///
    /// # A large write in the place of a large one
    ///
    /// libdaos can crash when it has to free the transaction after such a write and
    /// before a commit has prepared it. On an object with erasure code this is also about
    /// the writes that can go in one way or the other, for example the same small records
    /// again. The crate then does not close the transaction, and keeps the container
    /// connection open as described at [`Tx::close`]. When the transaction needs a restart,
    /// [`Tx::restart`] returns [`Error::Unconfirmed`]. [`Tx::abort`] makes no call of DAOS,
    /// and returns `Ok` as long as no call has returned this error. This is so
    ///
    /// - when the run ends without a commit, or another call asks for a restart before the
    ///   commit. So read first, and write last;
    /// - when the commit fails with another error than `DER_TX_RESTART`;
    /// - when the commit asks for a restart, and the crate cannot tell that libdaos can
    ///   free the transaction.
    ///
    /// libdaos can free it when the commit has prepared the write, and also when no commit
    /// of this transaction has come as far as the write. An array write for more than one
    /// chunk, or with several ranges, can make several requests, and one of the two must be
    /// so for each of them. Ranges in one chunk can also go together in one request, which
    /// then counts with all their bytes. The crate can tell that it is so for a write when
    /// two things are true:
    ///
    /// - What libdaos gives as the pool handle is the same as before the first large write.
    ///   The pool map belongs to it, which changes when the pool loses a target or gets
    ///   one. So does, for example, which server leads the pool service.
    /// - Each write goes through a handle that all runs before used in its place, or that
    ///   has read in this transaction in the same run. So open the handles before the first
    ///   run, and use the same one for each write in every run. Through any other one that
    ///   writes, read too, before or after the write. When the crate no longer knows the
    ///   places, as told above for removed akeys, this is necessary for every handle that
    ///   writes from there on, also for the one that was used there before. DAOS has to
    ///   answer the read without an error. It can be one that only asks for the size of a
    ///   value, but not one of no cells of an array, for which the crate makes no call.
    ///
    /// When a run makes an update of an object with erasure code that comes near to 2 GiB
    /// with its parity and copies, the crate cannot tell this for any large write of the run.
    ///
    /// By the source of DAOS a crash is still possible in two rare cases, both while the
    /// pool loses or gets targets: when libdaos has no memory for the new layout of an
    /// object, and when the process has more than one connection to the pool and several
    /// threads use the same handle.
    ///
    /// # Waiting
    ///
    /// From the second restart of a transaction on, the call first waits for a random
    /// time, which can be longer each time and is at most about a second. With the first
    /// restart after a commit this begins anew.
    ///
    /// The clocks of the servers differ a little. DAOS asks for a restart because of
    /// this only in a short time after the first read of a transaction, and a new one
    /// begins this time again. So a transaction that reads what others write all the
    /// time can restart more often than with `daos_tx_restart`.
    ///
    /// # Errors
    ///
    /// When the new transaction cannot be opened, the error has `op` `"daos_tx_open"`,
    /// and the transaction still needs a restart. When only the old one cannot be
    /// closed, the restart succeeds, and the container connection is kept open as
    /// described at [`Tx::close`].
    pub fn restart(&mut self) -> Result<()> {
        if self.snapshot {
            return Err(Error::InvalidArgument(
                "a snapshot transaction is not restarted",
            ));
        }
        match self.state.get() {
            TxState::NeedsRestart => {}
            TxState::Committed => {
                return Err(Error::InvalidArgument("the transaction is committed"))
            }
            TxState::Unconfirmed => return Err(self.unconfirmed()),
            TxState::Open | TxState::Aborted | TxState::Failed => {
                return Err(Error::InvalidArgument(
                    "the transaction does not need a restart",
                ))
            }
        }
        if self.sent.get() {
            return self.start_again();
        }
        self.cont.stamp.check()?;
        pause(self.restarts);
        // As in `call`: a container close that waits does so for this one.
        let _pass = self.cont.gate.enter(true)?;
        let old = std::mem::replace(&mut self.th, open_handle(&self.cont, self.read_only)?);
        self.restarts = self.restarts.saturating_add(1);
        self.writes = RefCell::default();
        self.state.set(TxState::Open);
        // SAFETY: a transaction handle of this thread, which nothing uses after
        // this; ev NULL.
        let rc = unsafe { self.cont.backend.daos_tx_close(old, std::ptr::null_mut()) };
        if rc != 0 {
            let e = self.cont.noted(Error::daos("daos_tx_close", rc));
            keep_unless_closed(&self.cont, &Err(e));
        }
        Ok(())
    }

    /// Restart the native transaction, which keeps its id. libdaos makes the pauses.
    fn start_again(&self) -> Result<()> {
        if self.writes.borrow().stuck() {
            return Err(self.unconfirmed());
        }
        let backend = self.cont.backend.clone();
        // SAFETY: a transaction handle of this thread; ev NULL.
        self.call("daos_tx_restart", |th| unsafe {
            backend.daos_tx_restart(th, std::ptr::null_mut())
        })?;
        self.writes.borrow_mut().start_again();
        self.state.set(TxState::Open);
        Ok(())
    }

    /// The error of a transaction that cannot go on after a commit that may have
    /// been applied.
    fn unconfirmed(&self) -> Error {
        self.state.set(TxState::Unconfirmed);
        Error::Unconfirmed {
            op: "daos_tx_commit",
        }
    }

    /// Abort: nothing that was written since the last restart becomes visible. Calls
    /// `daos_tx_abort` only for an open transaction. After a restart error or a failed
    /// commit it only marks the transaction as aborted, because libdaos may not accept an
    /// abort any more. It does not undo a commit that was answered with an error and applied
    /// all the same ([`Tx::commit`]). After [`Error::Unconfirmed`] it returns this error
    /// again. The handle stays open in every case: close or drop the `Tx`.
    pub fn abort(&mut self) -> Result<()> {
        match self.state.get() {
            TxState::Unconfirmed => Err(self.unconfirmed()),
            _ => self.abort_inner(),
        }
    }

    fn abort_inner(&self) -> Result<()> {
        if self.snapshot {
            return Ok(());
        }
        match self.state.get() {
            TxState::Committed => {
                return Err(Error::InvalidArgument("the transaction is committed"))
            }
            TxState::Aborted => return Ok(()),
            TxState::NeedsRestart | TxState::Failed => {
                self.state.set(TxState::Aborted);
                return Ok(());
            }
            TxState::Open | TxState::Unconfirmed => {}
        }
        if self.writes.borrow().stuck() {
            // It is not closed either.
            self.cont.stamp.check()?;
            self.state.set(TxState::Aborted);
            return Ok(());
        }
        let backend = self.cont.backend.clone();
        // SAFETY: as in commit.
        let r = self.call("daos_tx_abort", |th| unsafe {
            backend.daos_tx_abort(th, std::ptr::null_mut())
        });
        match r {
            Ok(()) => {}
            // libdaos no longer has the transaction open (DER_NO_PERM) or
            // has aborted it already (DER_ALREADY): nothing to undo.
            Err(Error::Daos { code, .. })
                if code == crate::DerCode::NO_PERM || code == crate::DerCode::ALREADY => {}
            Err(e) => return Err(e),
        }
        self.state.set(TxState::Aborted);
        Ok(())
    }

    /// The epoch of the transaction (`daos_tx_hdl2epoch`), for diagnostics. A
    /// snapshot transaction has one from the start. For another one the error
    /// `DER_UNINIT` means that DAOS has not chosen it yet, which can take
    /// until a fetch or the commit. After a restart this begins anew.
    pub fn epoch(&self) -> Result<u64> {
        if self.state.get() == TxState::Unconfirmed {
            return Err(self.unconfirmed());
        }
        let mut epoch = 0u64;
        let backend = self.cont.backend.clone();
        // SAFETY: an open transaction handle; out-pointer to a local.
        self.call("daos_tx_hdl2epoch", |th| unsafe {
            backend.daos_tx_hdl2epoch(th, &mut epoch)
        })?;
        Ok(epoch)
    }

    /// Close the handle (`daos_tx_close`); an open, uncommitted transaction
    /// is aborted first. Dropping does the same and ignores errors.
    ///
    /// When `daos_tx_close` fails, or the close is skipped because this
    /// process cannot be confirmed as the one that opened the transaction,
    /// the native transaction may stay open: the container connection is
    /// then kept open for the rest of the process, together with its pool
    /// connection, and [`Container::close`] returns an error: this one, or another
    /// as described there. An error from the abort alone does not keep it. The
    /// connection is kept once; this does not limit how many transactions can be
    /// left open.
    ///
    /// In one case the crate does not call `daos_tx_close`, because libdaos can
    /// crash in it ([`Tx::restart`], "A large write in the place of a large one"). This
    /// counts as a close that failed, with `op` `"daos_tx_close"` and `DER_BUSY`.
    ///
    /// The result of the close does not tell whether the transaction was committed. When
    /// [`Tx::commit`] has succeeded, it was. After an error of a commit this is not always
    /// known.
    pub fn close(self) -> Result<()> {
        // Drop runs afterwards and finds the handle closed.
        self.finish()
    }

    fn finish(&self) -> Result<()> {
        if self.closed.get() {
            return Ok(());
        }
        // Only an open transaction is aborted. In the other states libdaos may
        // not accept an abort, and close alone is enough there.
        let aborted = if matches!(self.state.get(), TxState::Open | TxState::Unconfirmed) {
            self.abort_inner()
        } else {
            Ok(())
        };
        let closed = if self.writes.borrow().stuck() {
            let e = Error::daos("daos_tx_close", -crate::DerCode::BUSY.value());
            self.cont.stamp.check().and(Err(e))
        } else {
            let backend = self.cont.backend.clone();
            // SAFETY: an open transaction handle of this thread, closed once.
            self.call("daos_tx_close", |th| unsafe {
                backend.daos_tx_close(th, std::ptr::null_mut())
            })
        };
        self.closed.set(true);
        // Only the result of the close decides whether the native
        // transaction may still be open. Recorded before the count is
        // lowered: a container close that reads the count and then the
        // fault sees the fault of every transaction that has ended.
        keep_unless_closed(&self.cont, &closed);
        self.cont.transactions.fetch_sub(1, Ordering::SeqCst);
        aborted.and(closed)
    }

    /// The handle to pass to a data call, after checking that the
    /// transaction belongs to `cont`, is open, and allows writes when
    /// `write` is set.
    pub(crate) fn handle_for(&self, cont: &Arc<ContConn>, write: bool) -> Result<daos_handle_t> {
        if !Arc::ptr_eq(&self.cont, cont) {
            return Err(Error::InvalidArgument(
                "the transaction belongs to another container connection",
            ));
        }
        if self.closed.get() {
            return Err(Error::InvalidArgument("the transaction is closed"));
        }
        match self.state.get() {
            TxState::Open => {}
            TxState::NeedsRestart => {
                return Err(Error::InvalidArgument("the transaction needs a restart"))
            }
            TxState::Unconfirmed => return Err(self.unconfirmed()),
            TxState::Committed | TxState::Aborted | TxState::Failed => {
                return Err(Error::InvalidArgument("the transaction is not open"))
            }
        }
        if write && self.read_only {
            return Err(Error::InvalidArgument("the transaction is read-only"));
        }
        Ok(self.th)
    }

    /// Record the result of a data call made with this transaction.
    pub(crate) fn note(&self, rc: i32) {
        if rc == -(crate::DerCode::TX_RESTART.value()) {
            self.state.set(TxState::NeedsRestart);
        }
    }
}

impl Drop for Tx<'_> {
    fn drop(&mut self) {
        if self.closed.get() {
            return; // dealt with; no process check
        }
        if let Err(Error::Forked {
            created_pid,
            current_pid,
        }) = self.cont.stamp.check_cold()
        {
            if current_pid == 0 {
                // The owner cannot be confirmed: no native call. Atomic
                // operations only.
                ContConn::keep_tx(&self.cont, state::pack(state::TX_ORPHANED, created_pid));
                self.cont.transactions.fetch_sub(1, Ordering::SeqCst);
                self.closed.set(true);
            }
            return; // fork child: leak
        }
        let _ = self.finish();
    }
}

/// Transaction handle for a data call: `DAOS_TX_NONE` without a
/// transaction.
pub(crate) fn th(tx: Option<&Tx<'_>>, cont: &Arc<ContConn>, write: bool) -> Result<daos_handle_t> {
    match tx {
        None => Ok(sys::DAOS_TX_NONE),
        Some(t) => t.handle_for(cont, write),
    }
}

/// Note the result of a native read with the handle `on` on the transaction, if any.
pub(crate) fn read(tx: Option<&Tx<'_>>, on: &ObjInner, rc: i32) {
    let Some(tx) = tx else { return };
    tx.note(rc);
    if rc == 0 {
        tx.writes.borrow_mut().read(on.slot);
        on.has_read();
    }
}

/// Refuse a write that libdaos cannot count in a transaction.
pub(crate) fn counted(write: &Write) -> Result<()> {
    if write.too_large() {
        return Err(Error::InvalidArgument(
            "an update of about 2 GiB or more cannot have a condition or be a part of a \
             transaction",
        ));
    }
    Ok(())
}

/// Make the native data call `f` with the handle `on` and note its result on the
/// transaction, if any. The caller is in the gate. `write` is what the call writes in
/// the transaction. Where [`Writes`] does not allow it, there is no call.
pub(crate) fn call(
    tx: Option<&Tx<'_>>,
    on: &ObjInner,
    write: Option<Write>,
    f: impl FnOnce() -> i32,
) -> Result<i32> {
    let (Some(t), Some(write)) = (tx, write) else {
        let rc = f();
        read(tx, on, rc);
        return Ok(rc);
    };
    counted(&write)?;
    if !t.writes.borrow().allow(&write) {
        return Err(t.unconfirmed());
    }
    on.ready_to_write();
    if t.writes.borrow().needs_start(&write) {
        t.writes.borrow_mut().start(t.cont.pool_map());
    }
    let rc = f();
    t.note(rc);
    let mut writes = t.writes.borrow_mut();
    if rc == 0 {
        writes.made(write, on.slot);
        return Ok(rc);
    }
    writes.failed(&write);
    // Without memory libdaos can have set a part of the next slot. A transaction that
    // needs a restart is not committed as it is.
    let in_part = write.can_be_made_in_part() && !t.needs_restart();
    if in_part || rc == -crate::DerCode::NOMEM.value() {
        t.state.set(TxState::Failed);
    }
    Ok(rc)
}

impl Container {
    /// Open a transaction (`daos_tx_open`). See [`Tx`].
    pub fn tx(&self, mode: TxMode) -> Result<Tx<'_>> {
        Tx::open(&self.conn, mode)
    }

    /// Open a read-only transaction that reads the snapshot at `epoch`
    /// (`daos_tx_open_snap`). Writes through it are refused before any DAOS
    /// call; it needs no commit.
    ///
    /// `epoch` is that of an existing snapshot of this container, which must
    /// stay until the last read. `Ok` does not show that there is one: DAOS
    /// does not check it, and reads at another epoch, or after the snapshot
    /// was destroyed, can return undefined data. The in-memory backend does
    /// check, and returns `DER_NONEXIST`.
    pub fn snapshot_tx(&self, epoch: u64) -> Result<Tx<'_>> {
        Tx::open_snapshot(self, epoch)
    }

    /// Run `f` in a transaction and commit it.
    ///
    /// On `DER_TX_RESTART` (from `f` or from the commit) the transaction is
    /// restarted and `f` runs again, without a limit
    /// ([`Container::transaction_with`] sets one). Keep out of `f` what must
    /// not happen twice: effects outside DAOS, and calls that are not given
    /// the transaction. After any other error of `f` or of the commit `f` does not run
    /// again, and the error is returned.
    ///
    /// Let each run of `f` read first and then make the same writes: to the same keys, and
    /// to the same ranges of records or cells, in the same order, with values of the same
    /// size. Some other writes are refused when `f` runs again after a commit, because
    /// libdaos would store something else, crash or not return. The call then fails with
    /// [`Error::Unconfirmed`]. [`Tx::restart`] has the list.
    ///
    /// # When the result is not known
    ///
    /// A commit that is answered with `DER_TX_RESTART` can have been applied in rare
    /// cases ([`Tx::commit`]). The restart does not apply the same writes a second time,
    /// as long as the servers still know this commit ([`Tx::restart`]). But then:
    ///
    /// - `f` can read what the run before has stored.
    /// - This call can return `Ok` with the value of the last run, while an earlier run
    ///   has stored what is there. An example: `f` reads a price, stores a payment of this
    ///   amount, and returns the amount. When another client changes the price between two
    ///   runs, the amount can be the new one and the payment the old one. Where this
    ///   matters, let `f` also store the amount under a key that no other operation
    ///   changes, for example with the id below, and read it after the call.
    ///
    /// The writes can also be stored when this call returns an error:
    ///
    /// - an error of any commit, also of the first one. Most often this is one of the
    ///   network or a timeout (`DER_HG`, `DER_UNREACH`, `DER_TIMEDOUT`);
    /// - any error that `f` or the commit returns in a later run, `DER_TX_RESTART` at the
    ///   limit of the restarts, an error of the restart itself, or [`Error::Unconfirmed`].
    ///   The number of runs does not tell, because a run can also end before its commit.
    ///
    /// When it does harm to do the same again, choose an id for the operation before the
    /// call. Let `f` look for it first, and write nothing when it is there. Otherwise let
    /// `f` store it with its other writes, under a key of its own that no other operation
    /// overwrites. Use the same id when you call this again for the same operation.
    ///
    /// # Errors after the commit
    ///
    /// After a successful commit the handle is closed, and that can fail too. An error
    /// with `op` `"daos_tx_close"` that comes from this therefore means that the changes
    /// are committed: do not run the transaction again because of it. So do not let `f`
    /// return such an error of another `Tx`, which looks the same.
    ///
    /// # When there is a restart
    ///
    /// A restart happens only when a call of this transaction returned
    /// `DER_TX_RESTART` ([`Tx::needs_restart`]). When none has, a restart error of another
    /// transaction that `f` returns is returned like any other error. When one has, the
    /// crate does not know whose error `f` returns, and restarts this transaction. So let
    /// `f` return a restart error of this transaction at once. When `f`
    /// returns `Ok` although a call of the transaction needs a restart (`f`
    /// swallowed the error), the transaction is restarted as well; if the
    /// restart limit is reached then, the error returned is a
    /// `DER_TX_RESTART` error with op `daos_tx_commit`.
    ///
    /// ```no_run
    /// # fn f(cont: &daos::Container, kv: &daos::kv::Kv) -> daos::Result<()> {
    /// use daos::tx::TxMode;
    /// // A counter of eight bytes.
    /// cont.transaction(TxMode::ReadWrite, |tx| {
    ///     let mut n = [0; 8];
    ///     kv.get_into(Some(tx), "counter", &mut n)?;
    ///     let next = u64::from_le_bytes(n) + 1;
    ///     kv.put(Some(tx), "counter", &next.to_le_bytes())
    /// })?;
    /// # Ok(()) }
    /// ```
    pub fn transaction<T>(&self, mode: TxMode, f: impl FnMut(&Tx<'_>) -> Result<T>) -> Result<T> {
        self.transaction_with(mode, &TxOptions::default(), f)
    }

    /// As [`Container::transaction`], with options (a restart limit).
    ///
    /// The error at the limit does not tell that nothing was stored, see "When the
    /// result is not known" at [`Container::transaction`].
    pub fn transaction_with<T>(
        &self,
        mode: TxMode,
        options: &TxOptions,
        f: impl FnMut(&Tx<'_>) -> Result<T>,
    ) -> Result<T> {
        let (value, closed) = run(&self.conn, mode, options, f)?;
        closed.map(|()| value)
    }
}

/// [`Container::transaction_with`] on a connection. After the commit: what `f`
/// returned, and the result of the close.
fn run<T>(
    cont: &Arc<ContConn>,
    mode: TxMode,
    options: &TxOptions,
    mut f: impl FnMut(&Tx<'_>) -> Result<T>,
) -> Result<(T, Result<()>)> {
    let mut tx = Tx::open(cont, mode)?;
    let mut restarts: u32 = 0;
    loop {
        let err = match f(&tx) {
            Ok(v) if !tx.needs_restart() => match tx.commit() {
                Ok(()) => return Ok((v, tx.close())),
                Err(e) => e,
            },
            // `f` swallowed a restart error of this transaction.
            Ok(_) => Error::daos("daos_tx_commit", -crate::DerCode::TX_RESTART.value()),
            Err(e) => e,
        };
        let restart = err.is_tx_restart() && tx.needs_restart();
        if !restart || options.max_restarts.is_some_and(|m| restarts >= m) {
            let _ = tx.abort();
            drop(tx);
            return Err(err);
        }
        restarts = restarts.saturating_add(1);
        tx.restart()?;
    }
}

/// Run `f`, which reads and then writes, in `tx`, or in a transaction of its
/// own that is committed when `f` succeeds.
///
/// This is how the crate makes the conditions of object updates and punches. The
/// conditional writes of DAOS 2.6.0 to 2.8.1 are not used for them: they take a
/// key for absent that was removed and written again in one transaction
/// (DAOS-20232), before 2.8.1 they ignore conditions on akeys in some requests
/// (DAOS-19258), and they can end the client (DAOS-19937) or an engine
/// (DAOS-20014) when they are part of a transaction. The servers put the
/// transactions of all clients in an order in which what each one read holds
/// until its writes, and refuse a commit with `DER_TX_RESTART` when there is no
/// place for it.
///
/// Not for a write that can make the object: see "Transactions that make an
/// object" above. Where DAOS can judge it, such a write is a request with a condition
/// on the dkey, without a transaction ([`insert_flags`](crate::obj::insert_flags)).
///
/// A failed close of the own transaction is not an error of the call: the
/// answer of `f` is committed by then. The connection keeps the failure, and the
/// close of the container returns it.
pub(crate) fn within<T>(
    tx: Option<&Tx<'_>>,
    cont: &Arc<ContConn>,
    mut f: impl FnMut(&Tx<'_>) -> Result<T>,
) -> Result<T> {
    match tx {
        Some(tx) => {
            tx.handle_for(cont, true)?;
            f(tx)
        }
        None => run(cont, TxMode::ReadWrite, &TxOptions::default(), f).map(|(v, _)| v),
    }
}

#[cfg(all(test, feature = "mock"))]
mod tests {
    use super::*;
    use crate::conn::support::*;
    use crate::conn::{life, state};
    use crate::fork::testing::{count_raw_pid_reads, rerun_alone, with_raw_pid};
    use crate::pool::PoolOptions;
    use crate::Pool;
    use std::time::Duration;

    /// The Rust count of open transactions and the fault of `f`.
    fn counts(f: &Fixture) -> (usize, u64) {
        (
            f.conn().transactions.load(Ordering::SeqCst),
            f.conn().tx_fault.load(Ordering::SeqCst),
        )
    }

    /// A transaction on a new connection ended by `end`, with the count and
    /// the fault it leaves.
    fn end_with(end: impl FnOnce(Tx<'_>)) -> (Fixture, usize, u64) {
        let f = fixture();
        let tx = f.cont.tx(TxMode::ReadWrite).unwrap();
        assert_eq!(counts(&f), (1, 0));
        end(tx);
        let (n, fault) = counts(&f);
        (f, n, fault)
    }

    #[test]
    fn transaction_end_is_counted_once() {
        if rerun_alone("tx::tests::transaction_end_is_counted_once") {
            return;
        }
        crate::fork::testing::force_plain();

        let (f, n, fault) = end_with(|tx| tx.close().unwrap());
        assert_eq!((n, fault), (0, 0));
        assert_eq!(f.calls("daos_tx_close"), 1);

        let (f, n, fault) = end_with(|tx| {
            assert!(matches!(
                with_raw_pid(-1, || tx.close()),
                Err(Error::Forked { .. })
            ));
        });
        assert_eq!(n, 0);
        assert_eq!(f.calls("daos_tx_close"), 0);
        assert_eq!(state::tag(fault), state::TX_ORPHANED);
        assert_eq!(f.mem.open_transactions(), 1);

        let f = fixture();
        let tx = f.cont.tx(TxMode::ReadWrite).unwrap();
        f.mem.fail_next("daos_tx_close", -1012);
        let r = tx.close();
        assert_eq!(r.unwrap_err().der().map(|c| c.value()), Some(1012));
        let (n, fault) = counts(&f);
        assert_eq!(n, 0);
        assert_eq!(fault, state::pack(state::TX_FAILED, 1012));
        assert_eq!(f.calls("daos_tx_close"), 1);

        let (f, n, fault) = end_with(|tx| with_raw_pid(-1, || drop(tx)));
        assert_eq!(n, 0);
        assert_eq!(state::tag(fault), state::TX_ORPHANED);
        assert_eq!(f.calls("daos_tx_close"), 0);

        let (f, n, fault) = end_with(|tx| {
            tx.finish().unwrap();
            assert_eq!(count_raw_pid_reads(|| with_raw_pid(-1, || drop(tx))), 0);
        });
        assert_eq!((n, fault), (0, 0));
        assert_eq!(f.calls("daos_tx_close"), 1);

        let f = fixture();
        let tx = f.cont.tx(TxMode::ReadWrite).unwrap();
        f.mem.fail_next("daos_tx_abort", -1012);
        let r = tx.close();
        assert!(
            matches!(
                r,
                Err(Error::Daos {
                    op: "daos_tx_abort",
                    ..
                })
            ),
            "{r:?}"
        );
        assert_eq!(counts(&f), (0, 0));
        assert_eq!(f.calls("daos_tx_close"), 1);
    }

    /// A KV of the fixture, for calls that ask for a restart.
    fn kv(f: &Fixture) -> crate::Kv {
        use crate::obj::{ClassHints, ObjectClass, ObjectType, OpenMode};
        let ids = f.cont.oid_allocator();
        let id = ids.next(ObjectType::KvHashed, ObjectClass::S1, ClassHints::default());
        f.cont.kv(id.unwrap(), OpenMode::ReadWrite).unwrap()
    }

    /// Calls of `daos_tx_open`, `daos_tx_restart` and `daos_tx_close`.
    fn lifecycle(f: &Fixture) -> [u64; 3] {
        ["daos_tx_open", "daos_tx_restart", "daos_tx_close"].map(|op| f.calls(op))
    }

    /// Before a commit, a restart puts another native transaction in the place of the
    /// old one.
    #[test]
    fn a_restart_before_a_commit_opens_a_new_transaction() {
        let f = fixture();
        let kv = kv(&f);
        let mut tx = f.cont.tx(TxMode::ReadWrite).unwrap();
        let first = tx.th.cookie;
        let fail = |tx: &Tx<'_>| {
            f.mem.fail_next("daos_kv_get", -2025);
            assert!(kv.get(Some(tx), "k").unwrap_err().is_tx_restart());
        };
        kv.put(Some(&tx), "old", b"v").unwrap();
        fail(&tx);
        tx.restart().unwrap();
        assert!(!tx.needs_restart());
        assert_ne!(tx.th.cookie, first);
        assert_eq!(lifecycle(&f), [2, 0, 1]);
        assert_eq!(f.mem.open_transactions(), 1);

        // The new one cannot be opened: the old one stays, and can be restarted.
        fail(&tx);
        let second = tx.th.cookie;
        f.mem.fail_next("daos_tx_open", -1009);
        let e = tx.restart().unwrap_err();
        assert!(
            matches!(&e, Error::Daos { op: "daos_tx_open", code, .. } if code.value() == 1009),
            "{e:?}"
        );
        assert!(tx.needs_restart());
        assert_eq!(tx.th.cookie, second);
        assert_eq!(f.calls("daos_tx_close"), 1);
        assert_eq!(counts(&f), (1, 0));
        tx.restart().unwrap();

        // The old one cannot be closed: the new one is good, and the connection
        // keeps the failure.
        fail(&tx);
        f.mem.fail_next("daos_tx_close", -1012);
        tx.restart().unwrap();
        assert!(!tx.needs_restart());
        assert_eq!(counts(&f), (1, state::pack(state::TX_FAILED, 1012)));
        tx.commit().unwrap();
        tx.close().unwrap();
        assert_eq!(counts(&f).0, 0);
        assert_eq!(f.calls("daos_tx_restart"), 0);
        assert_eq!(kv.get(None, "old").unwrap(), None);
        drop(kv);
        let r = f.cont.close(Duration::from_secs(30));
        assert_eq!(r.unwrap_err().der().map(|c| c.value()), Some(1012));
    }

    /// After a commit, each restart is one of the native transaction. The large value from
    /// before the first commit does not hinder the small ones, because the transaction that
    /// had it is closed.
    #[test]
    fn a_restart_after_a_commit_keeps_the_transaction() {
        let f = fixture();
        let kv = kv(&f);
        let mut tx = f.cont.tx(TxMode::ReadWrite).unwrap();
        // Before the first commit, as in the other test.
        kv.put(Some(&tx), "k", &[7; 8192]).unwrap();
        f.mem.fail_next("daos_kv_get", -2025);
        assert!(kv.get(Some(&tx), "k").unwrap_err().is_tx_restart());
        tx.restart().unwrap();
        let th = tx.th.cookie;
        for (n, op) in ["daos_tx_commit", "daos_tx_commit", "daos_kv_get"]
            .into_iter()
            .enumerate()
        {
            kv.put(Some(&tx), "k", b"v").unwrap();
            f.mem.fail_next(op, -2025);
            let r = match op {
                "daos_kv_get" => kv.get(Some(&tx), "k").map(|_| ()),
                _ => tx.commit(),
            };
            assert!(r.unwrap_err().is_tx_restart());
            tx.restart().unwrap();
            assert_eq!(tx.th.cookie, th);
            assert_eq!(lifecycle(&f), [2, n as u64 + 1, 1]);
        }
        // A restart that fails can be tried again.
        f.mem.fail_next("daos_tx_commit", -2025);
        assert!(tx.commit().unwrap_err().is_tx_restart());
        f.mem.fail_next("daos_tx_restart", -1009);
        let e = tx.restart().unwrap_err();
        assert_eq!(e.der().map(|c| c.value()), Some(1009));
        assert!(tx.needs_restart());
        tx.restart().unwrap();
        kv.put(Some(&tx), "k", b"last").unwrap();
        tx.commit().unwrap();
        tx.close().unwrap();
        assert_eq!(lifecycle(&f), [2, 5, 2]);
        assert_eq!(counts(&f), (0, 0));
        assert_eq!(kv.get(None, "k").unwrap().as_deref(), Some(&b"last"[..]));
    }

    /// A transaction that libdaos could not free is not closed, and the connection
    /// says so.
    #[test]
    fn a_transaction_that_cannot_be_freed_is_not_closed() {
        let large = vec![7; 1 << 20];
        type End = fn(&Fixture, &crate::Kv, Tx<'_>);
        let ends: [End; 6] = [
            |_, _, tx| {
                let e = tx.close().unwrap_err();
                assert_eq!(e.der(), Some(crate::DerCode::BUSY));
            },
            |_, kv, mut tx| {
                tx.abort().unwrap();
                assert!(kv.get(Some(&tx), "k").is_err());
                assert!(tx.commit().is_err());
                let e = tx.close().unwrap_err();
                assert_eq!(e.der(), Some(crate::DerCode::BUSY));
            },
            |_, _, tx| drop(tx),
            // A read asks for the next restart.
            |f, kv, mut tx| {
                f.mem.fail_next("daos_kv_get", -2025);
                assert!(kv.get(Some(&tx), "k").unwrap_err().is_tx_restart());
                let restarts = f.calls("daos_tx_restart");
                assert!(tx.restart().unwrap_err().is_unconfirmed());
                assert_eq!(f.calls("daos_tx_restart"), restarts);
                assert!(!tx.needs_restart());
                assert!(tx.restart().unwrap_err().is_unconfirmed());
                assert!(tx.commit().unwrap_err().is_unconfirmed());
                assert!(kv.get(Some(&tx), "k").unwrap_err().is_unconfirmed());
                assert!(tx.epoch().unwrap_err().is_unconfirmed());
                assert!(tx.abort().unwrap_err().is_unconfirmed());
                assert_eq!(f.calls("daos_tx_hdl2epoch"), 0);
            },
            // A small write after the large one.
            |_, kv, tx| {
                kv.put(Some(&tx), "k2", b"v").unwrap();
                let e = tx.close().unwrap_err();
                assert_eq!(e.der(), Some(crate::DerCode::BUSY));
            },
            // A commit that fails can have done so before it prepared the write.
            |f, _, mut tx| {
                f.mem.fail_next("daos_tx_commit", -1009);
                assert!(!tx.commit().unwrap_err().is_tx_restart());
                let e = tx.close().unwrap_err();
                assert_eq!(e.der(), Some(crate::DerCode::BUSY));
            },
        ];
        for end in ends {
            let f = fixture();
            let kv = kv(&f);
            let mut tx = f.cont.tx(TxMode::ReadWrite).unwrap();
            kv.put(Some(&tx), "k", &large).unwrap();
            f.mem.fail_next("daos_tx_commit", -2025);
            assert!(tx.commit().unwrap_err().is_tx_restart());
            tx.restart().unwrap();
            kv.put(Some(&tx), "k", &large).unwrap();
            end(&f, &kv, tx);
            assert_eq!(f.calls("daos_tx_abort"), 0);
            assert_eq!(f.calls("daos_tx_close"), 0);
            assert_eq!(counts(&f), (0, state::pack(state::TX_FAILED, 1012)));
            assert_eq!(f.mem.open_transactions(), 1);
            assert_eq!(kv.get(None, "k").unwrap(), None);
            drop(kv);
            let r = f.cont.close(Duration::from_secs(30));
            assert_eq!(r.unwrap_err().der(), Some(crate::DerCode::BUSY));
        }
    }

    /// A large write can be made again after each commit, as long as libdaos must have
    /// prepared the one before.
    #[test]
    fn a_large_write_is_made_again_after_each_commit() {
        let large = vec![7; 1 << 20];
        let map_calls = |f: &Fixture| f.calls("daos_pool_local2global");
        let sent_back = |f: &Fixture, kv: &crate::Kv, tx: &mut Tx<'_>| {
            kv.put(Some(tx), "k0", b"v").unwrap();
            kv.put(Some(tx), "k", &large).unwrap();
            f.mem.fail_next("daos_tx_commit", -2025);
            assert!(tx.commit().unwrap_err().is_tx_restart());
        };
        let f = fixture();
        let first = kv(&f);
        let mut tx = f.cont.tx(TxMode::ReadWrite).unwrap();
        // The first large write needs the map, and each commit that asks for a restart:
        // one call for the length and one for the map.
        first.put(Some(&tx), "k0", b"v").unwrap();
        assert_eq!(map_calls(&f), 0);
        first.put(Some(&tx), "k", &large).unwrap();
        assert_eq!(map_calls(&f), 2);
        f.mem.fail_next("daos_tx_commit", -2025);
        assert!(tx.commit().unwrap_err().is_tx_restart());
        assert_eq!(map_calls(&f), 4);
        tx.restart().unwrap();
        for n in [6, 8] {
            sent_back(&f, &first, &mut tx);
            assert_eq!(map_calls(&f), n);
            tx.restart().unwrap();
        }
        // With other handles too, when they have read in the same run.
        for _ in 0..2 {
            let other = f.cont.kv(first.id(), crate::obj::OpenMode::ReadWrite);
            let other = other.unwrap();
            assert_eq!(other.get(Some(&tx), "k").unwrap(), None);
            sent_back(&f, &other, &mut tx);
            tx.restart().unwrap();
        }
        first.put(Some(&tx), "k0", b"v").unwrap();
        first.put(Some(&tx), "k", &large).unwrap();
        tx.commit().unwrap();
        tx.close().unwrap();
        assert_eq!(lifecycle(&f), [1, 5, 1]);
        assert_eq!(counts(&f), (0, 0));
        assert_eq!(first.size(None, "k").unwrap(), Some(1 << 20));

        // The pool map has changed, or is not known, or the handle is another one.
        type Change = fn(&Fixture);
        let changed: Change = |f| f.mem.change_pool_map();
        let not_known: Change = |f| f.mem.fail_next("daos_pool_local2global", -1009);
        let nothing: Change = |_| {};
        for (at_first, then, other) in [
            (nothing, changed, false),
            (not_known, nothing, false),
            (nothing, not_known, false),
            (nothing, nothing, true),
        ] {
            let f = fixture();
            let first = kv(&f);
            let mut tx = f.cont.tx(TxMode::ReadWrite).unwrap();
            at_first(&f);
            sent_back(&f, &first, &mut tx);
            tx.restart().unwrap();
            then(&f);
            let second = f.cont.kv(first.id(), crate::obj::OpenMode::ReadWrite);
            let second = second.unwrap();
            // A read outside the transaction does not tell anything.
            assert_eq!(second.get(None, "k").unwrap(), None);
            sent_back(&f, if other { &second } else { &first }, &mut tx);
            assert!(tx.needs_restart());
            assert!(tx.restart().unwrap_err().is_unconfirmed());
            assert_eq!(tx.close().unwrap_err().der(), Some(crate::DerCode::BUSY));
            assert_eq!(lifecycle(&f), [1, 1, 0]);
        }
    }

    /// A commit brings at most one handle up to date. A transaction that writes through
    /// other ones from before a change of the pool map ends only because they read before
    /// they write.
    #[test]
    fn handles_from_before_a_change_of_the_pool_map_read_before_they_write() {
        use crate::obj::{ClassHints, ObjectClass, ObjectType, OpenMode};
        type Handles = (crate::Kv, crate::Kv, crate::Object, crate::Array);
        let open = |f: &Fixture| -> Handles {
            let ids = f.cont.oid_allocator();
            let id = |ty| {
                ids.next(ty, ObjectClass::S1, ClassHints::default())
                    .unwrap()
            };
            let object = id(ObjectType::MultiHashed);
            let object = f.cont.object(object, OpenMode::ReadWrite).unwrap();
            let array = f.cont.array_create(id(ObjectType::Array), 1, 64).unwrap();
            (kv(f), kv(f), object, array)
        };
        let step = |(first, kv, object, array): &Handles, tx: &Tx<'_>, name: &str| match name {
            "put" => first.put(Some(tx), "k", b"v"),
            "get" => first.get(Some(tx), "k").map(drop),
            "to kv" => kv.put(Some(tx), "k", b"v"),
            "from kv" => kv.size(Some(tx), "k").map(drop),
            "to object" => object.put_single(Some(tx), b"d", b"a", b"v"),
            "to array" => array.write_at(Some(tx), 0, b"v"),
            "from array" => array.size(Some(tx)).map(drop),
            "without tx" => array.size(None).map(drop),
            _ => panic!("{name}"),
        };
        // Make the steps in a transaction; its runs, and the reads of each kind.
        let run = |f: &Fixture, h: &Handles, steps: &[&str], restarts| {
            let reads =
                || ["daos_kv_get", "daos_obj_fetch", "daos_array_get_size"].map(|op| f.calls(op));
            let before = reads();
            let mut runs = 0;
            let options = TxOptions::new().max_restarts(restarts);
            let r = f.cont.transaction_with(TxMode::ReadWrite, &options, |tx| {
                runs += 1;
                steps.iter().try_for_each(|name| step(h, tx, name))
            });
            r.unwrap();
            let after = reads();
            (runs, std::array::from_fn(|i| after[i] - before[i]))
        };
        // The reads are those that the crate adds in the last run, and the steps that read.
        for (steps, want) in [
            (&["put"][..], (2, [1, 0, 0])),
            (&["put", "to kv"], (2, [2, 0, 0])),
            (&["put", "to object"], (2, [1, 1, 0])),
            (&["put", "to array"], (2, [1, 0, 1])),
            (&["get", "to array"], (2, [2, 0, 1])),
            (&["to object", "put", "put"], (2, [1, 1, 0])),
            (&["get", "to kv", "to object", "to array"], (2, [3, 1, 1])),
            // After its own read in the second run `first` needs none of the crate.
            (&["get", "put", "to kv"], (2, [3, 0, 0])),
            (&["get", "put"], (1, [1, 0, 0])),
            (&["put", "get"], (1, [1, 0, 0])),
            (&["get", "from kv", "put", "to kv"], (1, [2, 0, 0])),
            (&["put", "from array", "to array"], (2, [1, 0, 2])),
            // A size without the transaction does not count, though it gets the handle the
            // new layout when the servers have the new map.
            (&["without tx", "to array"], (1, [0, 0, 1])),
            (&["put", "without tx", "to array"], (2, [1, 0, 3])),
        ] {
            let f = fixture();
            let h = open(&f);
            f.mem.change_pool_map();
            assert_eq!(run(&f, &h, steps, 5), want, "{steps:?}");
            // Once is enough.
            assert_eq!(run(&f, &h, steps, 0).0, 1, "{steps:?}");
            if steps[0] == "put" {
                let (_, reads) = run(&f, &h, &["put"], 0);
                assert_eq!(reads, [0; 3], "{steps:?}");
            }
        }

        // The same when the caller opens a transaction for each attempt.
        let f = fixture();
        let h = open(&f);
        f.mem.change_pool_map();
        for restarts in [true, false] {
            let mut tx = f.cont.tx(TxMode::ReadWrite).unwrap();
            step(&h, &tx, "put").unwrap();
            step(&h, &tx, "to object").unwrap();
            match tx.commit() {
                Ok(()) => assert!(!restarts),
                Err(e) => assert!(restarts && e.is_tx_restart(), "{e}"),
            }
            tx.close().unwrap();
        }
        assert_eq!(h.0.get(None, "k").unwrap().as_deref(), Some(&b"v"[..]));
        let v = h.2.get_single_vec(None, b"d", b"a").unwrap();
        assert_eq!(v.as_deref(), Some(&b"v"[..]));

        // The servers of the array get the new map later than this client.
        f.mem.change_pool_map();
        f.mem.old_servers(5);
        let (runs, [_, _, sizes]) = run(&f, &h, &["put", "to array"], 1_000_000);
        assert!(runs > 2);
        assert_eq!(sizes, 6);
        assert_eq!(counts(&f), (0, 0));
    }

    /// A small read that fails is not an error of the write, and is made again before the
    /// next one, also when no other round begins for a long time.
    #[test]
    fn a_small_read_that_fails_is_made_again() {
        let f = fixture();
        let conn = &f.cont.conn;
        for code in [-1011, -2025, -1002] {
            let (first, second) = (kv(&f), kv(&f));
            f.mem.change_pool_map();
            let mut tx = f.cont.tx(TxMode::ReadWrite).unwrap();
            // The reads that the crate makes before the write.
            let put = |kv: &crate::Kv, tx: &Tx<'_>| {
                let before = f.calls("daos_kv_get");
                kv.put(Some(tx), "k", b"v").unwrap();
                f.calls("daos_kv_get") - before
            };
            assert_eq!([put(&first, &tx), put(&second, &tx)], [0, 0]);
            assert!(tx.commit().unwrap_err().is_tx_restart());
            tx.restart().unwrap();
            // One more round begins now, and the next one long after the end of this test.
            let hour = Duration::from_secs(3600);
            conn.layouts
                .sent_back_at(conn.pool_map().as_deref(), std::time::Instant::now() + hour);

            assert_eq!(put(&first, &tx), 1);
            f.mem.fail_next("daos_kv_get", code);
            assert_eq!(put(&second, &tx), 1, "{code}");
            assert!(!tx.needs_restart());
            assert_eq!(conn.native.own_suspect(), code == -1002);
            assert!(tx.commit().unwrap_err().is_tx_restart());
            tx.restart().unwrap();

            assert_eq!([put(&first, &tx), put(&second, &tx)], [0, 1], "{code}");
            tx.commit().unwrap();
            tx.close().unwrap();
            for kv in [first, second] {
                assert_eq!(kv.get(None, "k").unwrap().as_deref(), Some(&b"v"[..]));
            }
        }
        assert_eq!(counts(&f), (0, 0));
    }

    /// A read of the caller in the transaction that fails does not stand for that of the
    /// crate.
    #[test]
    fn a_read_of_the_caller_counts_only_when_it_succeeds() {
        let f = fixture();
        for fails in [true, false] {
            let (first, second) = (kv(&f), kv(&f));
            f.mem.change_pool_map();
            let mut tx = f.cont.tx(TxMode::ReadWrite).unwrap();
            let put = |kv: &crate::Kv, tx: &Tx<'_>| kv.put(Some(tx), "k", b"v").unwrap();
            put(&first, &tx);
            put(&second, &tx);
            assert!(tx.commit().unwrap_err().is_tx_restart());
            tx.restart().unwrap();
            put(&first, &tx);
            if fails {
                f.mem.fail_next("daos_kv_get", -1011);
            }
            assert_eq!(second.get(Some(&tx), "k").is_err(), fails);
            let before = f.calls("daos_kv_get");
            put(&second, &tx);
            assert_eq!(f.calls("daos_kv_get") - before, u64::from(fails));
            tx.commit().unwrap();
            tx.close().unwrap();
        }
    }

    /// A successful small read counts for the round in which it began, also when it ends in a
    /// later one, and a handle does not go back to an earlier round.
    #[test]
    fn a_late_read_counts_for_its_own_round() {
        for another in [true, false] {
            let f = fixture();
            let kv = kv(&f);
            let layouts = &f.cont.conn.layouts;
            layouts.sent_back(None);
            std::thread::scope(|s| {
                // Dropped before the scope waits for the thread, also after a failed
                // assertion.
                let paused = f.mem.pause_next("daos_kv_get");
                let late = s.spawn(|| kv.obj().ready_to_write());
                assert!(paused.wait_entered(Duration::from_secs(60)));
                layouts.sent_back(None);
                // Another thread can have made the read of the later round by then.
                if another {
                    kv.obj().ready_to_write();
                }
                paused.release();
                late.join().unwrap();
            });
            assert_eq!(f.calls("daos_kv_get"), 1 + u64::from(another));
            for _ in 0..2 {
                kv.obj().ready_to_write();
                assert_eq!(f.calls("daos_kv_get"), 2);
            }
        }
    }

    /// A small read can bring a newer pool map to this client, and so can the write. So the
    /// map of the first large write is asked for between them.
    #[test]
    fn the_pool_map_of_a_large_write_is_that_after_the_small_read() {
        let f = fixture();
        let kv = kv(&f);
        let large = vec![7; 1 << 20];
        f.cont.conn.layouts.sent_back(None);
        let mut tx = f.cont.tx(TxMode::ReadWrite).unwrap();
        std::thread::scope(|s| {
            let read = f.mem.pause_next("daos_kv_get");
            let write = f.mem.pause_next("daos_kv_put");
            let mem = &f.mem;
            s.spawn(move || {
                let map_calls = || mem.calls("daos_pool_local2global");
                assert!(read.wait_entered(Duration::from_secs(60)));
                assert_eq!(map_calls(), 0);
                mem.change_pool_map();
                drop(read);
                assert!(write.wait_entered(Duration::from_secs(60)));
                assert_eq!(map_calls(), 2);
            });
            kv.put(Some(&tx), "k", &large).unwrap();
        });
        assert_eq!(f.calls("daos_kv_get"), 1);
        // libdaos can free the large write after each commit, as the map stays the same.
        for _ in 0..2 {
            f.mem.fail_next("daos_tx_commit", -2025);
            assert!(tx.commit().unwrap_err().is_tx_restart());
            tx.restart().unwrap();
            kv.put(Some(&tx), "k", &large).unwrap();
        }
        tx.commit().unwrap();
        tx.close().unwrap();
        assert_eq!(kv.get(None, "k").unwrap(), Some(large));
        assert_eq!(counts(&f), (0, 0));
    }

    /// After a write that had no memory, the next one could meet what it left. Of a call
    /// that makes several requests, a part can be there.
    #[test]
    fn a_write_that_can_be_there_in_part_ends_the_transaction() {
        use crate::obj::{ClassHints, ObjectClass, ObjectType};
        let f = fixture();
        let kv = kv(&f);
        let ids = f.cont.oid_allocator();
        let id = ids.next(ObjectType::Array, ObjectClass::S1, ClassHints::default());
        let array = f.cont.array_create(id.unwrap(), 1, 64).unwrap();
        type Call = fn(&crate::Kv, &crate::Array, &Tx<'_>) -> Result<()>;
        let put: Call = |kv, _, tx| kv.put(Some(tx), "k", b"v");
        let one_chunk: Call = |_, a, tx| a.write_at(Some(tx), 0, &[7; 64]);
        let two_chunks: Call = |_, a, tx| a.write_at(Some(tx), 0, &[7; 65]);
        let punch: Call = |_, a, tx| a.punch(Some(tx), &[crate::array::ArrayRange::new(0, 65)]);
        let set_size: Call = |_, a, tx| a.set_size(Some(tx), 70);
        for (op, call, error, ends) in [
            ("daos_kv_put", put, -1012, false),
            ("daos_kv_put", put, -1009, true),
            ("daos_array_write", one_chunk, -1003, false),
            ("daos_array_write", one_chunk, -1009, true),
            ("daos_array_write", two_chunks, -1003, true),
            ("daos_array_punch", punch, -1003, true),
            ("daos_array_set_size", set_size, -1003, true),
        ] {
            // In the first run, and in one after a commit.
            for again in [false, true] {
                let mut tx = f.cont.tx(TxMode::ReadWrite).unwrap();
                let small: Call = |_, a, tx| a.write_at(Some(tx), 0, &[7]);
                if again {
                    let first = if op == "daos_array_set_size" {
                        small
                    } else {
                        call
                    };
                    first(&kv, &array, &tx).unwrap();
                    f.mem.fail_next("daos_tx_commit", -2025);
                    assert!(tx.commit().unwrap_err().is_tx_restart());
                    tx.restart().unwrap();
                    if op == "daos_array_set_size" {
                        // At a new place.
                        small(&kv, &array, &tx).unwrap();
                    }
                }
                let at = format!("{op} {error} {again}");
                f.mem.fail_next(op, error);
                let e = call(&kv, &array, &tx).unwrap_err();
                assert_eq!(e.der().map(|c| -c.value()), Some(error), "{at}");
                let (writes, commits) = (f.calls(op), f.calls("daos_tx_commit"));
                let refused = |r: Result<()>| matches!(r, Err(Error::InvalidArgument(_)));
                assert_eq!(refused(call(&kv, &array, &tx)), ends, "{at}");
                assert_eq!(f.calls(op), writes + u64::from(!ends), "{at}");
                if ends {
                    assert!(refused(kv.get(Some(&tx), "k").map(|_| ())), "{at}");
                    assert!(refused(tx.commit()), "{at}");
                    assert!(refused(tx.restart()), "{at}");
                    assert_eq!(f.calls("daos_tx_commit"), commits, "{at}");
                }
                tx.close().unwrap();
            }
        }
        // A restart error does not end it.
        let mut tx = f.cont.tx(TxMode::ReadWrite).unwrap();
        f.mem.fail_next("daos_array_write", -2025);
        assert!(two_chunks(&kv, &array, &tx).unwrap_err().is_tx_restart());
        tx.restart().unwrap();
        two_chunks(&kv, &array, &tx).unwrap();
        tx.close().unwrap();
        assert_eq!(counts(&f), (0, 0));
        assert_eq!(array.size(None).unwrap(), 0);
        assert_eq!(kv.get(None, "k").unwrap(), None);
    }

    /// libdaos does not get a request that it cannot count.
    #[test]
    fn an_update_can_be_too_large() {
        let f = fixture();
        let kv = kv(&f);
        let mut tx = f.cont.tx(TxMode::ReadWrite).unwrap();
        let put = |tx, len| {
            let write = Write::update(kv.id(), std::iter::once((len, None)));
            call(tx, kv.obj(), Some(write), || 0)
        };
        assert!(put(Some(&tx), (1 << 31) - 25).is_ok());
        let e = put(Some(&tx), (1 << 31) - 24).unwrap_err();
        assert!(matches!(e, Error::InvalidArgument(_)));
        assert!(put(None, 1 << 31).is_ok());
        // The transaction goes on.
        kv.put(Some(&tx), "k", b"v").unwrap();
        tx.commit().unwrap();
        assert_eq!(kv.get(None, "k").unwrap().as_deref(), Some(&b"v"[..]));
    }

    /// Only an open transaction can ask for a restart.
    #[test]
    fn a_transaction_that_has_ended_is_not_restarted() {
        let f = fixture();
        let kv = kv(&f);
        let epoch = |tx: &Tx<'_>| {
            f.mem.fail_next("daos_tx_hdl2epoch", -2025);
            assert!(tx.epoch().unwrap_err().is_tx_restart());
        };
        let mut tx = f.cont.tx(TxMode::ReadWrite).unwrap();
        kv.put(Some(&tx), "k", b"v").unwrap();
        tx.commit().unwrap();
        epoch(&tx);
        assert!(tx.is_committed() && !tx.needs_restart());
        assert!(matches!(tx.restart(), Err(Error::InvalidArgument(_))));
        tx.close().unwrap();

        // After a write without memory.
        let mut tx = f.cont.tx(TxMode::ReadWrite).unwrap();
        f.mem.fail_next("daos_kv_put", -1009);
        assert!(kv.put(Some(&tx), "k", b"w").is_err());
        epoch(&tx);
        assert!(matches!(tx.restart(), Err(Error::InvalidArgument(_))));
        tx.close().unwrap();
        assert_eq!(lifecycle(&f), [2, 0, 2]);
        assert_eq!(kv.get(None, "k").unwrap().as_deref(), Some(&b"v"[..]));
    }

    /// A read-only transaction stays one, and a snapshot is not restarted.
    #[test]
    fn a_restart_keeps_the_mode() {
        let f = fixture();
        let kv = kv(&f);
        let mut tx = f.cont.tx(TxMode::ReadOnly).unwrap();
        f.mem.fail_next("daos_kv_get", -2025);
        assert!(kv.get(Some(&tx), "k").unwrap_err().is_tx_restart());
        tx.restart().unwrap();
        assert!(tx.is_read_only());
        assert_eq!(f.mem.read_only_transactions(), 1);
        tx.close().unwrap();

        let snap = f.cont.create_snapshot().unwrap();
        let mut tx = f.cont.snapshot_tx(snap.epoch).unwrap();
        f.mem.fail_next("daos_kv_get", -2025);
        assert!(kv.get(Some(&tx), "k").unwrap_err().is_tx_restart());
        let before = lifecycle(&f);
        assert!(matches!(tx.restart(), Err(Error::InvalidArgument(_))));
        assert_eq!(lifecycle(&f), before);
        tx.close().unwrap();
    }

    #[test]
    fn the_pause_before_a_restart_grows() {
        let us = |n| longest_pause(n).as_micros();
        assert_eq!([us(0), us(1), us(2), us(3)], [0, 16, 64, 256]);
        assert_eq!([us(8), us(9), us(10)], [1 << 18, 1 << 20, 1 << 20]);
        assert_eq!(us(u32::MAX), 1 << 20);
    }

    #[test]
    fn transaction_not_closed_keeps_container_and_pool_open() {
        if rerun_alone("tx::tests::transaction_not_closed_keeps_container_and_pool_open") {
            return;
        }
        crate::fork::testing::force_plain();
        type End = fn(Tx<'_>);
        let ends: [End; 3] = [
            |tx| {
                let _ = with_raw_pid(-1, || tx.close());
            },
            |tx| {
                let _ = tx.close();
            },
            |tx| with_raw_pid(-1, || drop(tx)),
        ];
        for (i, end) in ends.into_iter().enumerate() {
            let mem = Arc::new(crate::mock::MemDfs::new());
            let pool = Pool::connect_mock(mem.clone(), &PoolOptions::new("p")).unwrap();
            let cont = pool.open_container("c").unwrap();
            let tx = cont.tx(TxMode::ReadWrite).unwrap();
            if i == 1 {
                mem.fail_next("daos_tx_close", -1012);
            }
            end(tx);
            let waits = cont.conn.gate.waits.load(Ordering::SeqCst);
            let r = cont.close(Duration::from_secs(30));
            match i {
                1 => assert_eq!(r.unwrap_err().der().map(|c| c.value()), Some(1012)),
                _ => assert!(
                    matches!(r, Err(Error::Forked { current_pid: 0, .. })),
                    "{r:?}"
                ),
            }
            assert_eq!(cont.conn.gate.waits.load(Ordering::SeqCst), waits);
            let life = Arc::clone(&cont.conn.life);
            drop(pool);
            drop(cont);
            assert_eq!(mem.calls("daos_cont_close"), 0);
            assert_eq!(mem.calls("daos_pool_disconnect"), 0);
            assert_eq!(life.load(Ordering::SeqCst), life::OPEN);
            let pool = Pool::connect_mock(mem.clone(), &PoolOptions::new("p")).unwrap();
            assert!(matches!(
                pool.destroy_container("c", true),
                Err(Error::Busy { .. })
            ));
            assert_eq!(busy(&pool.close(ZERO)), (0, 0, 1));
        }

        // Two transactions left open on one connection: one reference is
        // kept, and the first fault stays.
        let f = fixture();
        let before = Arc::strong_count(f.conn());
        let first = f.cont.tx(TxMode::ReadWrite).unwrap();
        let second = f.cont.tx(TxMode::ReadWrite).unwrap();
        f.mem.fail_next("daos_tx_close", -1012);
        assert!(first.close().is_err());
        with_raw_pid(-1, || drop(second));
        assert_eq!(Arc::strong_count(f.conn()), before + 1);
        assert_eq!(
            f.conn().tx_fault.load(Ordering::SeqCst),
            state::pack(state::TX_FAILED, 1012)
        );
        let r = f.cont.close(Duration::from_secs(30));
        assert_eq!(r.unwrap_err().der().map(|c| c.value()), Some(1012));
    }
}
