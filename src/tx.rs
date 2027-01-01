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
//! makes none, and cannot join that of the caller.
//!
//! # What a transaction reads
//!
//! A read in a transaction does not see what the same transaction wrote,
//! only what was committed before (or, in a snapshot transaction, the
//! snapshot). This holds for fetches, listings, KV gets, array reads and
//! sizes and key queries, and for the conditions of updates and punches: of
//! two inserts of one key in the same transaction both succeed, and the second
//! value stays. Keep a value that is needed again in the program.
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
//! servers remove what is left of it some time later.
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
//! - by the source of DAOS, [`Dfs::rename`](crate::Dfs::rename) and
//!   [`Dfs::rename_dir`](crate::Dfs::rename_dir) with DTX. They write to the
//!   directories of both paths. In one of a class like `S1` only the first entry makes
//!   a shard. In one of an erasure-code class, or with several groups, it can be any
//!   entry.
//!
//! All this holds while the shards of an object stay where they are. While the
//! servers rebuild, or targets are drained, reintegrated or added, shards come to new
//! places, and the next write there is the first one again. libdaos can then also make
//! a transaction of a single update or punch that is given `None`. The crate sees
//! neither. Let only one caller at a time write to an object during this time, with or
//! without a transaction.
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

use std::cell::Cell;
use std::fmt;
use std::marker::PhantomData;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::conn::{require, state, ContConn};
use crate::cont::Container;
use crate::error::{Error, Result};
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
    /// in DAOS).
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
/// in its `TX_OPEN` state, `daos_tx_restart` only in `TX_FAILED` (after
/// `DER_TX_RESTART`), and `daos_tx_close` in every state; a commit that fails
/// with another error leaves the transaction aborted.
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
    /// (`TX_ABORTED` in libdaos): only close.
    Failed,
}

/// An open transaction on a container. See the [module docs](self).
///
/// A call belongs to it only when it is given the transaction (see the
/// [module docs](self)); with `None` it is an operation of its own.
/// Dropping an open transaction that was not committed aborts it.
///
/// [`Tx::commit`] and [`Tx::abort`] leave the handle open: close or drop the
/// value before the container is closed, which is
/// [`Busy`](crate::Error::Busy) while a `Tx` exists.
pub struct Tx<'c> {
    pub(crate) cont: Arc<ContConn>,
    th: daos_handle_t,
    state: Cell<TxState>,
    read_only: bool,
    snapshot: bool,
    closed: Cell<bool>,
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

impl<'c> Tx<'c> {
    pub(crate) fn open(cont: &'c Arc<ContConn>, mode: TxMode) -> Result<Tx<'c>> {
        let conn = cont.clone();
        require(conn.backend.as_ref(), Group::Tx)?;
        let _pass = conn.enter()?;
        let flags = match mode {
            TxMode::ReadWrite => 0,
            TxMode::ReadOnly => sys::DAOS_TF_RDONLY,
        };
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
        conn.transactions.fetch_add(1, Ordering::SeqCst);
        drop(_pass);
        Ok(Tx {
            cont: conn,
            th,
            state: Cell::new(TxState::Open),
            read_only: mode == TxMode::ReadOnly,
            snapshot: false,
            closed: Cell::new(false),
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
            if e.is_tx_restart() {
                self.state.set(TxState::NeedsRestart);
            }
            return Err(e);
        }
        Ok(())
    }

    /// Commit (`daos_tx_commit`). An error with
    /// [`Error::is_tx_restart`] means: call [`Tx::restart`] and run the
    /// operations again. A snapshot transaction cannot be committed.
    pub fn commit(&mut self) -> Result<()> {
        if self.snapshot {
            return Err(Error::InvalidArgument(
                "a snapshot transaction is not committed",
            ));
        }
        if self.state.get() != TxState::Open {
            return Err(Error::InvalidArgument("the transaction is not open"));
        }
        let backend = self.cont.backend.clone();
        // SAFETY: an open transaction handle of this thread; ev NULL.
        let r = self.call("daos_tx_commit", |th| unsafe {
            backend.daos_tx_commit(th, std::ptr::null_mut())
        });
        match &r {
            Ok(()) => self.state.set(TxState::Committed),
            // `call` has set NeedsRestart.
            Err(e) if e.is_tx_restart() => {}
            // libdaos has aborted the transaction (or never opened the
            // commit); only close is left.
            Err(Error::Daos { .. }) => self.state.set(TxState::Failed),
            // Refused before the call (fork, closed handle): unchanged.
            Err(_) => {}
        }
        r
    }

    /// Restart after `DER_TX_RESTART` (`daos_tx_restart`); the transaction
    /// is open again and empty. Only after a call of this transaction
    /// returned `DER_TX_RESTART` ([`Tx::needs_restart`]); libdaos refuses
    /// it in every other state.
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
            TxState::Open | TxState::Aborted | TxState::Failed => {
                return Err(Error::InvalidArgument(
                    "the transaction does not need a restart",
                ))
            }
        }
        let backend = self.cont.backend.clone();
        // SAFETY: as in commit.
        self.call("daos_tx_restart", |th| unsafe {
            backend.daos_tx_restart(th, std::ptr::null_mut())
        })?;
        self.state.set(TxState::Open);
        Ok(())
    }

    /// Abort: nothing of the transaction becomes visible. Calls
    /// `daos_tx_abort` only for an open transaction; after a restart error
    /// or a failed commit nothing was made visible and libdaos refuses the
    /// abort, so the transaction is only marked aborted.
    pub fn abort(&mut self) -> Result<()> {
        self.abort_inner()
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
            TxState::Open => {}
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
    /// until a fetch or the commit.
    pub fn epoch(&self) -> Result<u64> {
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
    /// connection, and [`Container::close`] returns that error. An error
    /// from the abort alone does not keep it. The connection is kept once;
    /// this does not limit how many transactions can be left open.
    pub fn close(self) -> Result<()> {
        // Drop runs afterwards and finds the handle closed.
        self.finish()
    }

    fn finish(&self) -> Result<()> {
        if self.closed.get() {
            return Ok(());
        }
        // Only an open transaction is aborted; libdaos refuses the abort in
        // every other state, and close alone is enough there.
        let aborted = if self.state.get() == TxState::Open {
            self.abort_inner()
        } else {
            Ok(())
        };
        let backend = self.cont.backend.clone();
        // SAFETY: an open transaction handle of this thread, closed once.
        let closed = self.call("daos_tx_close", |th| unsafe {
            backend.daos_tx_close(th, std::ptr::null_mut())
        });
        self.closed.set(true);
        // Only the result of the close decides whether the native
        // transaction may still be open. Recorded before the count is
        // lowered: a container close that reads the count and then the
        // fault sees the fault of every transaction that has ended.
        match &closed {
            Err(Error::Daos { code, .. }) => ContConn::keep_tx(
                &self.cont,
                state::pack(state::TX_FAILED, code.value() as u32),
            ),
            Err(Error::Forked {
                created_pid,
                current_pid: 0,
            }) => ContConn::keep_tx(&self.cont, state::pack(state::TX_ORPHANED, *created_pid)),
            // Closed, refused in another process, or the container is
            // closed.
            _ => {}
        }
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

/// Note the result of a data call on the transaction, if any.
pub(crate) fn note(tx: Option<&Tx<'_>>, rc: i32) {
    if let Some(t) = tx {
        t.note(rc);
    }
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
    /// the transaction. Any other error of `f` or of the commit aborts the
    /// transaction and is returned.
    ///
    /// After a successful commit the handle is closed, and that can fail too.
    /// An error with `op` `"daos_tx_close"` therefore means that the changes
    /// are committed: do not run the transaction again because of it.
    ///
    /// A restart happens only when a call of this transaction returned
    /// `DER_TX_RESTART` ([`Tx::needs_restart`]): a restart error of another
    /// transaction returned by `f` is returned like any other error. When `f`
    /// returns `Ok` although a call of the transaction needs a restart (`f`
    /// swallowed the error), the transaction is restarted as well; if the
    /// restart limit is reached then, the error returned is a
    /// `DER_TX_RESTART` error with op `daos_tx_commit`.
    ///
    /// ```no_run
    /// # fn f(cont: &daos::Container, kv: &daos::kv::Kv) -> daos::Result<()> {
    /// use daos::tx::TxMode;
    /// cont.transaction(TxMode::ReadWrite, |tx| {
    ///     let n = kv.get(Some(tx), "counter")?.map_or(0, |v| v[0]);
    ///     kv.put(Some(tx), "counter", &[n + 1])
    /// })?;
    /// # Ok(()) }
    /// ```
    pub fn transaction<T>(&self, mode: TxMode, f: impl FnMut(&Tx<'_>) -> Result<T>) -> Result<T> {
        self.transaction_with(mode, &TxOptions::default(), f)
    }

    /// As [`Container::transaction`], with options (a restart limit).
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
        restarts += 1;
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
