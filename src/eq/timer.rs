// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! [`Timeout`]: an operation awaited with a deadline.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use super::op::{Op, OpId, Waited};
use crate::error::Error;
use crate::fork::Stamp;

/// An [`Op`] awaited with a deadline: made by [`Op::timeout`].
///
/// As a [`Future`] it resolves to [`Waited::Done`] when the result is there at
/// the time it is polled, also after the deadline; to [`Waited::Pending`] with
/// the same operation when the deadline has passed and the result is not
/// there; and to [`Waited::Lost`] when the operation can give nothing back. A
/// deadline that passes ends the wait only: the operation keeps its buffer,
/// its file and its slot of `max_in_flight` until the library completes it.
///
/// In thread mode the reaper sees an expiry within one `poll_slice`. In
/// caller mode an expiry is seen when someone polls the queue (a zero wait
/// is enough) or polls this future again: it depends on progress.
///
/// Dropping it drops the operation ([`Op::abandon`]). A `Timeout` can be
/// sent to another thread; it is not `Sync`:
///
/// ```compile_fail
/// fn sync<T: Sync>() {}
/// sync::<daos::eq::Timeout<usize, Vec<u8>>>();
/// ```
pub struct Timeout<T, B> {
    stamp: Stamp,
    id: OpId,
    /// `None` once the future has resolved or the operation was taken out.
    op: Option<Op<T, B>>,
    /// `None`: never.
    deadline: Option<Instant>,
}

// Nothing of a `Timeout` is pinned.
impl<T, B> Unpin for Timeout<T, B> {}

impl<T, B> fmt::Debug for Timeout<T, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Timeout")
            .field("id", &self.id)
            .field("done", &self.op.as_ref().map_or(true, Op::is_done))
            .finish()
    }
}

impl<T, B> Timeout<T, B> {
    pub(crate) fn new(op: Op<T, B>, after: Duration) -> Timeout<T, B> {
        let (stamp, id) = (op.stamp(), op.id());
        if stamp.is_foreign() {
            // Fork child: nothing shared is touched.
            return Timeout {
                stamp,
                id,
                op: Some(op),
                deadline: None,
            };
        }
        let deadline = crate::gate::now().checked_add(after);
        if let Some(at) = deadline {
            op.register(at);
        }
        Timeout {
            stamp,
            id,
            op: Some(op),
            deadline,
        }
    }

    /// The identity of the operation.
    pub fn id(&self) -> OpId {
        self.id
    }

    /// The operation, without the deadline. After the future resolved,
    /// an operation whose result was taken: polling it or waiting for it
    /// is an error.
    pub fn into_op(mut self) -> Op<T, B> {
        let Some(op) = self.op.take() else {
            return Op::spent(self.stamp, self.id.0);
        };
        if !self.stamp.is_foreign() {
            op.unregister();
        }
        op
    }
}

impl<T, B> Future for Timeout<T, B> {
    type Output = Waited<T, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if let Err(e) = this.stamp.check_cold() {
            return Poll::Ready(Waited::Lost(e));
        }
        let Some(op) = this.op.as_mut() else {
            return Poll::Ready(Waited::Lost(Error::InvalidArgument(
                "the timeout was polled after it resolved",
            )));
        };
        if !op.is_done() && this.deadline.is_some_and(|at| crate::gate::now() >= at) {
            op.unregister();
            // A completion published meanwhile wins.
            if !op.is_done() {
                op.expired();
                let op = this.op.take().expect("checked above");
                return Poll::Ready(Waited::Pending(op));
            }
        }
        #[cfg(all(test, feature = "mock"))]
        crate::gate::testing::run("TimeoutChecked", 0, &());
        let r = match Pin::new(&mut *op).poll(cx) {
            Poll::Ready(r) => r,
            Poll::Pending => {
                #[cfg(all(test, feature = "mock"))]
                crate::gate::testing::run("TimeoutPolled", 0, &());
                // A pass that took the expired deadline between the check
                // above and the registration of the waker had no waker to
                // wake: look again now that the waker is registered.
                if !this
                    .deadline
                    .is_some_and(|at| op.timer_taken() || crate::gate::now() >= at)
                {
                    return Poll::Pending;
                }
                op.unregister();
                if !op.is_done() {
                    op.expired();
                    let op = this.op.take().expect("checked above");
                    return Poll::Ready(Waited::Pending(op));
                }
                // Published meanwhile: the result can be read now, so read
                // it here. The pass that published it may not have called
                // the waker yet; it calls it once, and this poll does not
                // call it.
                match Pin::new(&mut *op).poll(cx) {
                    Poll::Ready(r) => r,
                    Poll::Pending => return Poll::Pending,
                }
            }
        };
        this.op = None;
        Poll::Ready(match r {
            Ok(d) => Waited::Done(d),
            Err(e) => Waited::Lost(e),
        })
    }
}

impl<T, B> Drop for Timeout<T, B> {
    fn drop(&mut self) {
        if self.stamp.is_foreign() {
            return; // fork child: the operation's drop touches nothing either
        }
        if let Some(op) = &self.op {
            op.unregister();
        }
    }
}

#[cfg(all(test, feature = "mock"))]
mod tests {
    use std::task::Poll;
    use std::time::Duration;

    use super::super::io_tests::{pattern, polls_never_wait, setup};
    use super::super::testing::{block_on, poll_once, Counting};
    use super::super::tests::{caller, still, until};
    use super::super::{EqOptions, Reaper, Waited};
    use crate::conn::support::ZERO;
    use crate::gate::testing;

    const T5: Duration = Duration::from_secs(5);
    const TEN: Duration = Duration::from_secs(10);
    const ELEVEN: Duration = Duration::from_secs(11);

    #[test]
    fn deadline_is_fixed_when_the_timeout_is_made() {
        let s = setup(&caller(), 0);
        let t0 = still();
        let hold = s.m.hold_completions();
        let op = s.eq.write_at(&s.f, vec![1u8; 8], 0).unwrap();
        let id = op.id();
        let mut t = op.timeout(TEN);
        testing::set_clock(Some(t0 + ELEVEN));
        let op = match poll_once(&mut t, &Counting::new()) {
            Poll::Ready(Waited::Pending(op)) => op,
            other => panic!("{other:?}"),
        };
        assert_eq!(op.id(), id);
        drop(hold);
        assert!(matches!(op.wait(T5), Waited::Done(_)));
        polls_never_wait(&s.m);
    }

    #[test]
    fn expiry_right_after_the_first_check_is_seen() {
        let s = setup(&caller(), 0);
        let t0 = still();
        let hold = s.m.hold_completions();
        let op = s.eq.write_at(&s.f, vec![1u8; 8], 0).unwrap();
        let mut t = op.timeout(TEN);
        {
            // A pass handles the expiry between the deadline check of the
            // first poll and the registration of its waker.
            let eq = s.eq.clone();
            testing::set("TimeoutChecked", None, move |_| {
                testing::set_clock(Some(t0 + ELEVEN));
                assert_eq!(eq.poll(ZERO).unwrap(), 0);
            });
        }
        let op = match poll_once(&mut t, &Counting::new()) {
            Poll::Ready(Waited::Pending(op)) => op,
            other => panic!("{other:?}"),
        };
        assert_eq!(s.eq.stats().expired_waits, 1);
        drop(hold);
        assert!(matches!(op.wait(T5), Waited::Done(_)));
    }

    #[test]
    fn completion_published_before_the_second_look_is_read_at_once() {
        let s = setup(&EqOptions::new().reaper(Reaper::Thread), 0);
        let t0 = still();
        let hold = s.m.hold_completions();
        let mut t = s.eq.write_at(&s.f, vec![1u8; 8], 0).unwrap().timeout(TEN);
        let me = std::thread::current().id();
        let w = Counting::with(move || {
            assert_ne!(
                std::thread::current().id(),
                me,
                "woken on the polling thread"
            );
        });
        {
            // Between the Pending of the operation and the second look, the
            // reaper publishes the result and wakes the waker, and the
            // deadline passes.
            let mut hold = Some(hold);
            let w = w.clone();
            testing::set("TimeoutPolled", None, move |_| {
                drop(hold.take());
                assert!(until(|| w.wakes() == 1));
                testing::set_clock(Some(t0 + ELEVEN));
            });
        }
        assert!(matches!(
            poll_once(&mut t, &w),
            Poll::Ready(Waited::Done(_))
        ));
        assert_eq!(w.wakes(), 1);
        assert_eq!(s.eq.stats().expired_waits, 0);
    }

    #[test]
    fn expired_wait_returns_the_same_operation() {
        let s = setup(&EqOptions::new().reaper(Reaper::Thread), 16);
        let hold = s.m.hold_completions();
        let op = s.eq.read_at(&s.f, vec![0u8; 16], 0).unwrap();
        let id = op.id();
        let op = match block_on(op.timeout(Duration::from_millis(20))) {
            Waited::Pending(op) => op,
            other => panic!("{other:?}"),
        };
        assert_eq!(op.id(), id);
        assert_eq!(s.eq.in_flight(), 1);
        assert_eq!(s.f.mount().gate().leases(), 1);
        assert_eq!(s.eq.stats().expired_waits, 1);
        drop(hold);
        match op.wait(T5) {
            Waited::Done(d) => {
                assert_eq!(d.result.unwrap(), 16);
                assert_eq!(d.buf, pattern(16, 7));
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(s.eq.stats().expired_waits, 1);
        assert_eq!(s.f.mount().gate().leases(), 0);
    }

    #[test]
    fn expiry_in_caller_mode_needs_progress() {
        let s = setup(&caller(), 0);
        let t0 = still();
        let hold = s.m.hold_completions();
        let mut t = s.eq.write_at(&s.f, vec![1u8; 8], 0).unwrap().timeout(TEN);
        let w = Counting::new();
        assert!(poll_once(&mut t, &w).is_pending());
        testing::set_clock(Some(t0 + ELEVEN));
        assert_eq!(w.wakes(), 0);
        assert_eq!(s.eq.poll(ZERO).unwrap(), 0);
        assert_eq!(w.wakes(), 1);
        let op = match poll_once(&mut t, &w) {
            Poll::Ready(Waited::Pending(op)) => op,
            other => panic!("{other:?}"),
        };
        drop(hold);
        assert!(matches!(op.wait(T5), Waited::Done(_)));
        polls_never_wait(&s.m);
    }

    #[test]
    fn timer_entries_are_removed() {
        let s = setup(&caller(), 0);
        let q = s.eq.inner().clone();
        // At completion before the deadline.
        let hold = s.m.hold_completions();
        let mut t = s.eq.write_at(&s.f, vec![1u8; 8], 0).unwrap().timeout(TEN);
        assert_eq!(q.timer_entries(), 1);
        drop(hold);
        assert_eq!(s.eq.poll(T5).unwrap(), 1);
        assert_eq!(q.timer_entries(), 0);
        assert!(matches!(
            poll_once(&mut t, &Counting::new()),
            Poll::Ready(Waited::Done(_))
        ));
        // At drop.
        let hold = s.m.hold_completions();
        let t = s.eq.write_at(&s.f, vec![1u8; 8], 0).unwrap().timeout(TEN);
        assert_eq!(q.timer_entries(), 1);
        drop(t);
        assert_eq!(q.timer_entries(), 0);
        // At into_op.
        let t = s.eq.write_at(&s.f, vec![1u8; 8], 0).unwrap().timeout(TEN);
        assert_eq!(q.timer_entries(), 1);
        let op = t.into_op();
        assert_eq!(q.timer_entries(), 0);
        drop(hold);
        assert!(matches!(op.wait(T5), Waited::Done(_)));
        s.eq.close(T5).unwrap();
        assert_eq!(s.eq.in_flight(), 0);
        polls_never_wait(&s.m);
    }

    #[test]
    fn completion_wins_over_an_expired_deadline() {
        let s = setup(&caller(), 0);
        let t0 = still();
        let mut t = s.eq.write_at(&s.f, vec![1u8; 8], 0).unwrap().timeout(TEN);
        assert_eq!(s.eq.poll(T5).unwrap(), 1);
        testing::set_clock(Some(t0 + ELEVEN));
        assert!(matches!(
            poll_once(&mut t, &Counting::new()),
            Poll::Ready(Waited::Done(_))
        ));
        assert_eq!(s.eq.stats().expired_waits, 0);
    }

    #[test]
    fn unrepresentable_deadline_never_expires() {
        let s = setup(&caller(), 0);
        let hold = s.m.hold_completions();
        let mut t =
            s.eq.write_at(&s.f, vec![1u8; 8], 0)
                .unwrap()
                .timeout(Duration::MAX);
        assert_eq!(s.eq.inner().timer_entries(), 0);
        let w = Counting::new();
        assert!(poll_once(&mut t, &w).is_pending());
        assert_eq!(s.eq.poll(ZERO).unwrap(), 0);
        assert!(poll_once(&mut t, &w).is_pending());
        drop(hold);
        assert_eq!(s.eq.poll(T5).unwrap(), 1);
        assert!(matches!(
            poll_once(&mut t, &w),
            Poll::Ready(Waited::Done(_))
        ));
    }

    #[test]
    fn dropped_timeout_abandons() {
        let s = setup(&caller(), 0);
        let hold = s.m.hold_completions();
        let t = s.eq.write_at(&s.f, vec![1u8; 8], 0).unwrap().timeout(TEN);
        drop(t);
        assert_eq!(s.eq.abandoned(), 1);
        assert_eq!(s.eq.in_flight(), 1);
        drop(hold);
        assert_eq!(s.eq.poll(T5).unwrap(), 1);
        assert_eq!((s.eq.abandoned(), s.eq.in_flight()), (0, 0));
    }

    #[test]
    fn wait_zero_is_one_pass() {
        let s = setup(&caller(), 0);
        let op = s.eq.write_at(&s.f, vec![1u8; 8], 0).unwrap();
        assert!(matches!(op.wait(ZERO), Waited::Done(_)));
        let hold = s.m.hold_completions();
        let op = s.eq.write_at(&s.f, vec![1u8; 8], 0).unwrap();
        let polls = s.m.calls("daos_eq_poll");
        let op = match op.wait(ZERO) {
            Waited::Pending(op) => op,
            other => panic!("{other:?}"),
        };
        assert_eq!(s.m.calls("daos_eq_poll"), polls + 1);
        drop(hold);
        assert!(matches!(op.wait(T5), Waited::Done(_)));
        polls_never_wait(&s.m);
    }
}
