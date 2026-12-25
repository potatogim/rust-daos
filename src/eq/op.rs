// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! [`Op`] and what it resolves to: [`Done`], [`Waited`], [`Rejected`].

use std::cell::Cell;
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use super::block::{BlockRef, PUBLISHED};
use super::options::Reaper;
use super::queue::EqInner;
use super::stats::Counters;
use super::timer::Timeout;
use crate::error::{Error, Result};
use crate::fork::Stamp;
use crate::gate::Deadline;
use crate::stats::Gauges;

/// The result of a submit: the operation, or the refusal with the buffer.
pub type Submit<T, B> = std::result::Result<Op<T, B>, Rejected<B>>;

/// A submit that was refused; nothing was started, and the buffer is
/// given back whole.
#[non_exhaustive]
pub struct Rejected<B> {
    /// Why.
    pub error: Error,
    /// The buffer of the submit.
    pub buf: B,
}

impl<B> Rejected<B> {
    pub(crate) fn new(error: Error, buf: B) -> Rejected<B> {
        Rejected { error, buf }
    }

    /// The error, without the buffer.
    pub fn into_error(self) -> Error {
        self.error
    }
}

impl<B> fmt::Debug for Rejected<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Rejected")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

impl<B> fmt::Display for Rejected<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the submit was refused: {}", self.error)
    }
}

impl<B> std::error::Error for Rejected<B> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

/// A completed operation: its result and its buffer.
#[non_exhaustive]
pub struct Done<T, B> {
    /// The result of the operation, as the blocking call returns it.
    pub result: Result<T>,
    /// The buffer of the submit.
    pub buf: B,
}

impl<T: fmt::Debug, B> fmt::Debug for Done<T, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Done")
            .field("result", &self.result)
            .finish_non_exhaustive()
    }
}

/// The outcome of a wait with a deadline.
pub enum Waited<T, B> {
    /// The operation completed.
    Done(Done<T, B>),
    /// The deadline passed first; the operation goes on and is given back.
    Pending(Op<T, B>),
    /// The operation can give nothing back: in a fork child
    /// ([`Error::Forked`]), or when `daos_event_fini` failed and the buffer
    /// stays with the library's event for good.
    Lost(Error),
}

impl<T: fmt::Debug, B> fmt::Debug for Waited<T, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Waited::Done(d) => f.debug_tuple("Done").field(d).finish(),
            Waited::Pending(op) => f.debug_tuple("Pending").field(op).finish(),
            Waited::Lost(e) => f.debug_tuple("Lost").field(e).finish(),
        }
    }
}

/// The identity of an operation; unique in the process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct OpId(pub(crate) u64);

impl fmt::Display for OpId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "op#{}", self.0)
    }
}

pub(crate) enum OpState<T, B> {
    /// Complete at the submit (length zero); taken once.
    Ready(u64, Option<Done<T, B>>),
    /// An operation of a queue.
    Block {
        block: BlockRef,
        queue: Arc<EqInner>,
        /// The result was taken.
        taken: bool,
    },
}

/// An operation submitted to an event queue.
///
/// As a [`Future`] it resolves to `Ok` of a [`Done`] with the buffer and, in
/// [`Done::result`], the outcome of the operation; `Err` is what
/// [`Waited::Lost`] tells. It needs no runtime, but in caller mode
/// ([`Reaper::Caller`](super::Reaper::Caller)) somebody has to reap the queue
/// meanwhile: awaiting does not. [`Op::wait`] waits without an executor.
/// Dropping it (or [`Op::abandon`]) ends no I/O: the operation keeps its
/// buffer, its file and its slot of `max_in_flight` until the library
/// completes it, and its buffer is then dropped by the thread that reaps.
///
/// An `Op` can be sent to another thread; it is not `Sync`:
///
/// ```compile_fail
/// fn sync<T: Sync>() {}
/// sync::<daos::eq::Op<usize, Vec<u8>>>();
/// ```
pub struct Op<T, B> {
    stamp: Stamp,
    /// Not dropped in a fork child.
    state: ManuallyDrop<OpState<T, B>>,
    _not_sync: PhantomData<Cell<()>>,
}

// Nothing of an `Op` is pinned.
impl<T, B> Unpin for Op<T, B> {}

impl<T, B> fmt::Debug for Op<T, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Op")
            .field("id", &self.id())
            .field("done", &self.is_done())
            .finish()
    }
}

/// What a published block gives.
enum Taken<T, B> {
    Done(Done<T, B>),
    Lost(Error),
}

impl<T, B> Op<T, B> {
    pub(crate) fn ready(stamp: Stamp, id: u64, result: Result<T>, buf: B) -> Op<T, B> {
        Op {
            stamp,
            state: ManuallyDrop::new(OpState::Ready(id, Some(Done { result, buf }))),
            _not_sync: PhantomData,
        }
    }

    /// An operation whose result was taken.
    pub(crate) fn spent(stamp: Stamp, id: u64) -> Op<T, B> {
        Op {
            stamp,
            state: ManuallyDrop::new(OpState::Ready(id, None)),
            _not_sync: PhantomData,
        }
    }

    pub(crate) fn of_block(stamp: Stamp, block: BlockRef, queue: Arc<EqInner>) -> Op<T, B> {
        Op {
            stamp,
            state: ManuallyDrop::new(OpState::Block {
                block,
                queue,
                taken: false,
            }),
            _not_sync: PhantomData,
        }
    }

    /// The identity of the operation.
    pub fn id(&self) -> OpId {
        match &*self.state {
            OpState::Ready(id, _) => OpId(*id),
            OpState::Block { block, .. } => OpId(block.header().id),
        }
    }

    /// The result is there: polling or waiting returns it at once.
    pub fn is_done(&self) -> bool {
        match &*self.state {
            OpState::Ready(..) => true,
            OpState::Block { block, .. } => block.header().has(PUBLISHED),
        }
    }

    /// Take a published result, under the wait mutex of the block.
    fn take(block: &BlockRef, stuck: bool) -> Taken<T, B> {
        // SAFETY: the block was made for these types; the result is
        // published and the caller holds the wait mutex.
        let out = unsafe { block.out::<T, B>() };
        // SAFETY: as above; nobody else touches the cells now.
        let result = unsafe { (*out.result.get()).take() }
            .unwrap_or_else(|| Err(Error::InvalidArgument("the result was taken already")));
        if stuck {
            return Taken::Lost(result.err().unwrap_or(Error::InvalidArgument(
                "the operation keeps its buffer for good",
            )));
        }
        // SAFETY: as above.
        match unsafe { (*out.buf.get()).take() } {
            Some(buf) => Taken::Done(Done { result, buf }),
            None => Taken::Lost(Error::InvalidArgument("the buffer was taken already")),
        }
    }

    /// Wait at most `timeout` for the result. In caller mode the waiting
    /// thread reaps the queue meanwhile, and runs the wakers and buffer
    /// destructors of what it reaps. `Duration::ZERO` makes at most one
    /// non-blocking pass in caller mode and reads the result once in thread
    /// mode.
    pub fn wait(mut self, timeout: Duration) -> Waited<T, B> {
        if let Err(e) = self.stamp.check_cold() {
            return Waited::Lost(e);
        }
        let deadline = Deadline::after(timeout);
        match &mut *self.state {
            OpState::Ready(_, done) => match done.take() {
                Some(d) => Waited::Done(d),
                None => Waited::Lost(Error::InvalidArgument("the result was taken already")),
            },
            OpState::Block {
                block,
                queue,
                taken,
            } => {
                if *taken {
                    return Waited::Lost(Error::InvalidArgument("the result was taken already"));
                }
                if queue.options.reaper == Reaper::Caller {
                    let h = block.header();
                    // A failed poll is counted in the statistics and tried
                    // again after one slice; the wait reads the result below
                    // either way.
                    let _ =
                        super::reap::caller_loop(queue, &deadline, true, |_, _| h.has(PUBLISHED));
                }
                let h = block.header();
                let w = h.wait();
                let w = deadline.wait(&h.cv, w, |w| w.published);
                if !w.published {
                    drop(w);
                    Counters::add(&queue.counters.expired_waits);
                    return Waited::Pending(self);
                }
                let t = Self::take(block, w.stuck);
                drop(w);
                *taken = true;
                match t {
                    Taken::Done(d) => Waited::Done(d),
                    Taken::Lost(e) => Waited::Lost(e),
                }
            }
        }
    }

    /// Wait for the operation with a deadline `after` from now, fixed by this
    /// call: the [`Timeout`] resolves to [`Waited::Done`], or to
    /// [`Waited::Pending`] with this operation once the deadline passed (see
    /// [`Timeout`] for which of the two when both are true). A deadline too
    /// far to represent never passes.
    pub fn timeout(self, after: Duration) -> Timeout<T, B> {
        Timeout::new(self, after)
    }

    /// Let the operation go: as dropping it.
    pub fn abandon(self) {
        drop(self);
    }

    pub(crate) fn stamp(&self) -> Stamp {
        self.stamp
    }

    /// The block and queue of an operation whose result was not taken.
    fn live(&self) -> Option<(&BlockRef, &Arc<EqInner>)> {
        match &*self.state {
            OpState::Block {
                block,
                queue,
                taken: false,
            } => Some((block, queue)),
            _ => None,
        }
    }

    /// Register the deadline `at` in the queue's timers, unless the result
    /// is published.
    pub(crate) fn register(&self, at: Instant) {
        if let Some((block, queue)) = self.live() {
            let mut s = queue.lock();
            let h = block.header();
            let mut w = h.wait();
            if !w.published && w.timer.is_none() {
                s.timers.insert((at, h.id));
                w.timer = Some(at);
            }
        }
    }

    /// Remove the deadline from the queue's timers, if it is there.
    pub(crate) fn unregister(&self) {
        if let Some((block, queue)) = self.live() {
            let mut s = queue.lock();
            let h = block.header();
            if let Some(at) = h.wait().timer.take() {
                s.timers.remove(&(at, h.id));
            }
        }
    }

    /// Whether a pass took the registered deadline as expired: the
    /// result is not published and the timer is gone.
    pub(crate) fn timer_taken(&self) -> bool {
        self.live().is_some_and(|(block, _)| {
            let w = block.header().wait();
            !w.published && w.timer.is_none()
        })
    }

    /// Count a wait that ended at its deadline.
    pub(crate) fn expired(&self) {
        if let Some((_, queue)) = self.live() {
            Counters::add(&queue.counters.expired_waits);
        }
    }

    /// The block of the operation.
    #[cfg(all(test, feature = "mock"))]
    pub(crate) fn block(&self) -> Option<BlockRef> {
        match &*self.state {
            OpState::Block { block, .. } => Some(block.clone()),
            OpState::Ready(..) => None,
        }
    }
}

impl<T, B> Future for Op<T, B> {
    type Output = Result<Done<T, B>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        this.stamp.check_cold()?;
        match &mut *this.state {
            OpState::Ready(_, done) => Poll::Ready(done.take().ok_or(Error::InvalidArgument(
                "the operation was polled after it completed",
            ))),
            OpState::Block { block, taken, .. } => {
                if *taken {
                    return Poll::Ready(Err(Error::InvalidArgument(
                        "the operation was polled after it completed",
                    )));
                }
                let h = block.header();
                let mut w = h.wait();
                // A clone and a drop of a waker are user code: neither runs
                // under the wait mutex.
                let mut new = None;
                while !w.published {
                    if w.waker
                        .as_ref()
                        .is_some_and(|old| old.will_wake(cx.waker()))
                    {
                        return Poll::Pending;
                    }
                    match new.take() {
                        Some(waker) => {
                            let old = w.waker.replace(waker);
                            drop(w);
                            drop(old);
                            return Poll::Pending;
                        }
                        None => {
                            drop(w);
                            new = Some(cx.waker().clone());
                            w = h.wait();
                        }
                    }
                }
                let t = Self::take(block, w.stuck);
                drop(w);
                drop(new);
                *taken = true;
                Poll::Ready(match t {
                    Taken::Done(d) => Ok(d),
                    Taken::Lost(e) => Err(e),
                })
            }
        }
    }
}

impl<T, B> Drop for Op<T, B> {
    fn drop(&mut self) {
        if self.stamp.is_foreign() {
            return; // fork child: nothing shared is touched
        }
        // SAFETY: dropped once, here, in the process that made it.
        let state = unsafe { ManuallyDrop::take(&mut self.state) };
        let OpState::Block {
            block,
            queue,
            taken,
        } = state
        else {
            return;
        };
        if taken {
            return;
        }
        // SAFETY: the block lives until this function has unlocked its wait
        // mutex: either this reference goes after the unlock, or the table
        // still holds another one (see below).
        let h = unsafe { &*block.as_ptr().as_ptr() };
        let mut w = h.wait();
        if w.published {
            // The result and the buffer stay in the block and go with its
            // last reference, which a poll in progress may hold.
            drop(w);
            drop(block);
            return;
        }
        w.abandoned = true;
        queue.abandoned.fetch_add(1, Ordering::SeqCst);
        Gauges::up(&queue.backend.registry().gauges.async_abandoned);
        // The table holds the block until its finaliser has published, which
        // needs this mutex: this reference is not the last one.
        block.release_not_last();
        drop(w);
    }
}
