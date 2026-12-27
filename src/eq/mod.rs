// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Event queues (feature `eq`, experimental).
//!
//! Experimental in 0.2: this module may change in 0.3 without a
//! deprecation period. A queue works with the loaded DAOS library
//! ([`Eq::new`]) and with the in-memory backend (`Eq::new_mock`, feature
//! `mock`). A library without the queue functions gives
//! [`Error::MissingSymbol`](crate::Error::MissingSymbol), and the rest of the
//! crate keeps working.
//!
//! An [`Eq`](struct@Eq) is one DAOS event queue (`daos_eq_create`). A submit
//! starts one operation and returns an [`Op`] at once. The operation gives the
//! value and the error of its blocking call:
//!
//! | Submit | Blocking call |
//! |---|---|
//! | [`Eq::read_at`], [`Eq::write_at`] | [`File::read_at`](crate::File::read_at), [`File::write_all_at`](crate::File::write_all_at) |
//! | [`Eq::array_read_at`], [`Eq::array_write_at`] | [`Array::read_at`](crate::Array::read_at), [`Array::write_at`](crate::Array::write_at) |
//! | [`Eq::kv_get`], [`Eq::kv_put`], [`Eq::kv_remove`] | [`Kv::get_into`](crate::Kv::get_into), [`Kv::put`](crate::Kv::put), [`Kv::remove`](crate::Kv::remove) |
//! | [`Eq::fetch_single`], [`Eq::update_single`] | [`Object::get_single`](crate::Object::get_single), [`Object::put_single`](crate::Object::put_single) |
//!
//! It takes no transaction and no condition. Listings, metadata calls,
//! transactions and connects have no asynchronous form. One queue is enough for
//! most programs.
//!
//! ```no_run
//! use std::time::Duration;
//!
//! use daos::eq::{Eq, EqOptions, Waited};
//!
//! # fn main() -> daos::Result<()> {
//! unsafe { daos::init(&daos::InitOptions::default())? };
//! let dfs = daos::Dfs::connect("tank", "data")?;
//! let mut options = daos::OpenOptions::new();
//! options.write(true).create_new(true); // fails when the name is taken
//! let file = dfs.open_with("/daos-example.bin", &options)?;
//! let eq = Eq::new(&EqOptions::new())?;
//!
//! let mut op = eq.write_at(&file, vec![1u8; 4096], 0).map_err(|r| r.into_error())?;
//! let written = loop {
//!     match op.wait(Duration::from_secs(60)) {
//!         Waited::Done(done) => break done.result,
//!         Waited::Pending(same) => op = same, // still running
//!         Waited::Lost(e) => break Err(e),
//!     }
//! };
//! written.and(eq.close(Duration::from_secs(60)))
//! # }
//! ```
//!
//! In async code, `op.await?` gives a [`Done`]: the buffer in [`Done::buf`]
//! and the outcome of the I/O in [`Done::result`], which is a `Result` of its
//! own. The outer error means that the operation can give nothing back, as
//! [`Waited::Lost`]. `op.timeout(duration).await` gives a [`Waited`] as above.
//! This needs a queue that reaps by itself ([`Reaper::Thread`], the default);
//! with [`Reaper::Caller`] another task or thread has to call [`Eq::poll`]
//! meanwhile, or both futures can wait without an end:
//!
//! ```no_run
//! use daos::eq::Eq;
//!
//! async fn two(eq: &Eq, a: &daos::File, b: &daos::File) -> daos::Result<usize> {
//!     let a = eq.read_at(a, vec![0u8; 4096], 0).map_err(|r| r.into_error())?;
//!     let b = eq.read_at(b, vec![0u8; 4096], 0).map_err(|r| r.into_error())?;
//!     // Both reads run now.
//!     let (a, b) = (a.await?, b.await?);
//!     Ok(a.result? + b.result?)
//! }
//! ```
//!
//! # Order and outcome
//!
//! Operations of a queue run side by side and in no order: submit one that
//! needs the result of another after that one has ended. Wait for every write
//! whose outcome matters. An [`Op`] that is dropped goes on, but nobody is told
//! its error, and [`Eq::close`] waits for the operations without returning
//! their errors ([`EqStats::failed`] counts them).
//!
//! # Buffers
//!
//! Buffers are owned: a submit moves the buffer into the operation, and it
//! comes back in [`Done`] with the result, or in [`Rejected`] with the error
//! when the submit was refused (nothing was started then). `Vec<u8>` and
//! `Box<[u8]>` can be read into and written from, `Arc<[u8]>` and
//! `&'static [u8]` can be written from. Another type implements the unsafe
//! traits [`IoBuf`] (writes) and [`IoBufMut`] (reads).
//!
//! # Waiting
//!
//! An [`Op`] is a future that needs no runtime, [`Op::wait`] waits without an
//! executor, and [`Op::timeout`] makes a future with a deadline ([`Timeout`]).
//! A timeout or a drop ends the wait, not the I/O: nothing can be cancelled. An
//! operation keeps its buffer, its file and mount (or its object handle and
//! container) and one slot of [`EqOptions::max_in_flight`] until the library
//! completes it, also when its `Op` was dropped. [`Eq::in_flight`],
//! [`Eq::abandoned`] and [`EqStats::oldest_in_flight`] show such operations.
//!
//! # Reaping, wakers and destructors
//!
//! Completed operations are reaped by a thread of the queue
//! ([`Reaper::Thread`], the default) or by the program ([`Reaper::Caller`]) in
//! [`Eq::poll`], [`Op::wait`] and [`Eq::close`]. Wakers run on the thread that
//! reaps. A buffer is dropped by whoever lets go of it last: the caller that
//! receives it in [`Done`] or [`Rejected`]; the reaping thread for an operation
//! that was dropped before it completed; for an [`Op`] dropped with its result
//! already there, the thread that drops it, or the reaping thread when that one
//! still looks at the operation.
//!
//! Keep wakers and the destructors of buffers short. They may use the queue,
//! but in thread mode a waker must not wait for another operation of the same
//! queue: the queue's thread is the only one that reaps it.
//!
//! # Closing
//!
//! Close every queue with [`Eq::close`], or drop it, before
//! [`shutdown`](crate::shutdown): [`close_all`](crate::close_all) and `shutdown`
//! refuse new queues and submits while they run (after `shutdown`: for good) and
//! count the queues that still exist in
//! [`Remaining::queues`](crate::Remaining::queues), but do not wait for, poll,
//! close or destroy one, and run no waker or buffer destructor. A mount with
//! operations in flight stays mounted and is reported as busy.
//!
//! [`Dfs::close`](crate::Dfs::close) and
//! [`Container::close`](crate::Container::close) wait for the operations that use
//! their handles, and return [`Busy`](crate::Error::Busy) when some are left at
//! the deadline. Its `async_in_flight` can count them; for a container it can be
//! the count of one of several DFS mounts, and another reason, such as an open
//! transaction, can come first. A close of a file, array,
//! KV or object handle that an operation still uses returns `Ok`, and the handle
//! is released when the last operation and the last clone of the handle have
//! let go of it. When the operation has completed already, it is an ordinary
//! close and can return an error.
//!
//! A queue dropped in caller mode with operations in flight and no [`Op`] left
//! can never be reaped and stays open
//! ([`Stats::queues_open`](crate::Stats::queues_open)). When `daos_event_fini`
//! fails, the library still owns the event: the operation resolves to that error
//! ([`Waited::Lost`] from [`Op::wait`]), and its buffer, its queue and its mount
//! (or its object handle and the lease on its container) are kept for the life
//! of the process ([`EqStats::stuck`]).
//!
//! # Threads and processes
//!
//! There is one thread per queue in thread mode. The helper thread
//! ("daos-helper") destroys queues and releases handles whose last user was an
//! operation. DAOS tries to give each queue a network context of its own; when
//! it cannot, it writes a warning to its log and uses the shared context, and
//! no call of this crate reports which happened.
//!
//! In a fork child every submit, and every call of a queue that can fail,
//! returns [`Error::Forked`](crate::Error::Forked) (a submit with the buffer, in
//! [`Rejected`]), and clones and drops touch nothing.
//!
//! # What a queue changes
//!
//! Measured with `examples/bench` of the repository and DAOS 2.8.1 on one
//! virtual machine (18 cores for the client and three or five engines,
//! `ofi+tcp`), with files of the classes `S1`, `SX`, `RP_2GX` and `EC_2P1GX` and
//! as many operations in flight from blocking threads as from one, two or four
//! queues; medians of five runs. These are comparisons on one small system:
//! measure on yours.
//!
//! - CPU time: a blocking call polls the network until its operation is done, a
//!   queue's thread sleeps in between. From 4 operations in flight on, a queue
//!   used 2 to 67 times less CPU time per operation, 8 times in the median: most
//!   for writes to files without redundancy (20 to 30 times), least for reads of
//!   replicated and erasure-code files (about 4 times).
//! - Throughput: mostly the same within the spread of the runs. Of 168
//!   comparisons with 4 to 256 operations in flight, none showed the queue
//!   slower beyond the spread and 22 showed it faster, by 1.4 to 3.4 times,
//!   nearly all of them with 64 or 256 in flight.
//! - One operation at a time is no faster through a queue: the medians were
//!   between 0.8 and 1.15 of the blocking rate.
//! - One large `read_exact_at` or `write_all_at` is already spread over the
//!   targets by the library. Splitting it at the chunk size through a queue
//!   gained nothing beyond the spread of the runs, and for files of 256 MiB with
//!   chunks of 1 MiB it was slower in about half of the cases.
//!
//! On DAOS 2.6.4 (five engines with their data in memory, `RP_2GX` and
//! `EC_2P1GX`) the same comparison gave 1.4 to 13 times less CPU time, 3.6 times
//! in the median. Of 84 comparisons the queue was faster in 50, by 1.1 to 3.9
//! times, and slower in one (0.7, 4 writes of 4 KiB in flight). One operation at
//! a time reached 0.6 to 0.9 of the blocking rate.
//!
//! A [`poll_slice`](EqOptions::poll_slice) below one millisecond keeps a core
//! busy: 98 % of one core at 100 microseconds, against 2 % at the default of
//! 1 ms. It lowered the median latency of a one-byte `kv_get` from 0.21 to
//! 0.18 ms and left that of a 4 KiB file read as it was.

mod block;
mod buf;
mod file;
mod obj;
mod op;
mod options;
mod queue;
mod reap;
mod stats;
mod submit;
mod timer;

pub use buf::{IoBuf, IoBufMut};
pub use op::{Done, Op, OpId, Rejected, Submit, Waited};
pub use options::{EqOptions, Reaper};
pub use queue::Eq;
pub use stats::EqStats;
pub use timer::Timeout;

pub(crate) use queue::EqInner;
pub(crate) use reap::Later;

/// After the store of `submits_closed` by a `close_all` or `shutdown`: take
/// and release the mutex of every queue, so that a submit that read the
/// flag before the store has made its reservation by the end of this pass.
pub(crate) fn pass_queues(registry: &crate::conn::Registry) {
    let queues: Vec<std::sync::Arc<EqInner>> = registry
        .deferred
        .queues()
        .live
        .iter()
        .filter_map(std::sync::Weak::upgrade)
        .collect();
    #[cfg(all(test, feature = "mock"))]
    registry.hook("SubmitsClosed", &());
    #[cfg_attr(not(all(test, feature = "mock")), allow(unused_variables))]
    for (i, q) in queues.iter().enumerate() {
        #[cfg(all(test, feature = "mock"))]
        registry.hook("QueuePass", &i);
        drop(q.lock());
    }
    #[cfg(all(test, feature = "mock"))]
    registry.hook("QueuesPassed", &());
    // The references go with no lock held.
    drop(queues);
}

/// Every queue of `registry` that can have an operation in flight; `None`
/// when the lists are locked now.
fn queues_now(registry: &crate::conn::Registry) -> Option<Vec<std::sync::Arc<EqInner>>> {
    let lists = registry.deferred.try_queues()?;
    let live = lists.live.iter().filter_map(std::sync::Weak::upgrade);
    Some(live.chain(lists.held.iter().cloned()).collect())
}

/// At the end of the process: whether an operation of a queue is in flight or
/// a queue is polled. Only looks, and waits for no lock.
pub(crate) fn look(registry: &crate::conn::Registry) -> crate::ending::Seen {
    use crate::ending::Seen;
    let Some(queues) = queues_now(registry) else {
        return Seen::Busy;
    };
    let mut all = Seen::Settled;
    for q in &queues {
        match reap::look(q) {
            Seen::Settled => {}
            Seen::Busy if all == Seen::Queued => {}
            seen => all = seen,
        }
    }
    all
}

/// At the end of the process, on a thread made for it: poll once every queue
/// that has an operation in flight and is not polled now.
pub(crate) fn drive(registry: &crate::conn::Registry, later: &mut Later) {
    for q in queues_now(registry).iter().flatten() {
        reap::drive(q, later);
    }
}

#[cfg(all(test, feature = "mock"))]
mod close_tests;
#[cfg(all(test, feature = "mock"))]
mod fork_tests;
#[cfg(all(test, feature = "mock"))]
mod io_tests;
#[cfg(all(test, feature = "mock"))]
mod kept_tests;
#[cfg(all(test, feature = "mock"))]
mod obj_tests;
#[cfg(all(test, feature = "mock"))]
mod testing;
#[cfg(all(test, feature = "mock"))]
mod tests;
