// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Cases of the operations: submit, finalising, reaping, waking, drop and
//! close.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, sync_channel};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use super::testing::{block_on, poll_once, Counting, TestBuf};
use super::tests::{backend, caller, destroys, hooks, stop_at, until};
use super::{Done, Eq, EqOptions, Op, Reaper, Rejected, Waited};
use crate::conn::support::{signal, wait, LIMIT, ZERO};
use crate::error::Error;
use crate::gate::{testing, Gated, TryBegin};
use crate::mock::MemDfs;
use crate::stats::IoCounts;
use crate::sys::api::Raw;
use crate::{Dfs, File};

pub(crate) const T5: Duration = Duration::from_secs(5);
pub(crate) const MODES: [Reaper; 2] = [Reaper::Thread, Reaper::Caller];

pub(crate) struct Setup {
    pub(crate) m: Arc<MemDfs>,
    pub(crate) dfs: Dfs,
    pub(crate) f: Arc<File>,
    pub(crate) eq: Eq,
}

/// A backend, a mount, a file `/f` of `len` bytes and a queue.
pub(crate) fn setup(options: &EqOptions, len: usize) -> Setup {
    let m = backend();
    let dfs = Dfs::connect_mock(m.clone()).unwrap();
    let f = Arc::new(dfs.create("/f").unwrap());
    if len > 0 {
        f.write_all_at(&pattern(len, 7), 0).unwrap();
    }
    let eq = Eq::new_mock(m.clone(), options).unwrap();
    Setup { m, dfs, f, eq }
}

pub(crate) fn pattern(n: usize, seed: u8) -> Vec<u8> {
    (0..n)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

/// Every `daos_eq_poll` so far asked not to wait for running events.
pub(crate) fn polls_never_wait(m: &MemDfs) {
    let polls = m.eq_polls();
    assert!(polls.iter().all(|p| p.0 == 0), "{polls:?}");
    assert!(m.eq_max_inside() <= 1);
}

fn io(m: &MemDfs) -> (IoCounts, IoCounts) {
    let s = m.stats().io;
    (s.file_read, s.file_write)
}

pub(crate) fn counts(calls: u64, errors: u64, requested: u64, ok: u64) -> IoCounts {
    IoCounts {
        calls,
        errors,
        bytes_requested: requested,
        bytes_ok: ok,
    }
}

pub(crate) fn minus(a: IoCounts, b: IoCounts) -> IoCounts {
    counts(
        a.calls - b.calls,
        a.errors - b.errors,
        a.bytes_requested - b.bytes_requested,
        a.bytes_ok - b.bytes_ok,
    )
}

pub(crate) fn done<T: std::fmt::Debug, B>(w: Waited<T, B>) -> Done<T, B> {
    match w {
        Waited::Done(d) => d,
        other => panic!("{other:?}"),
    }
}

pub(crate) fn accepted<T, B>(s: Result<Op<T, B>, Rejected<B>>) -> Op<T, B> {
    match s {
        Ok(op) => op,
        Err(r) => panic!("{r:?}"),
    }
}

pub(crate) fn refused<T, B>(s: Result<Op<T, B>, Rejected<B>>) -> Rejected<B> {
    match s {
        Ok(_) => panic!("accepted"),
        Err(r) => r,
    }
}

fn dfs_errno(e: &Error) -> (&'static str, i32) {
    match e {
        Error::Dfs { op, errno, .. } => (op, *errno),
        other => panic!("{other:?}"),
    }
}

/// Reap until `op` is done (caller mode) and take its result.
pub(crate) fn reap<T: std::fmt::Debug, B>(op: Op<T, B>) -> Done<T, B> {
    done(op.wait(T5))
}

#[test]
fn zero_length_operations_make_no_call() {
    let s = setup(&caller().max_in_flight(1), 16);
    let hold = s.m.hold_completions();
    let held = accepted(s.eq.write_at(&s.f, vec![1u8; 4], 0));
    let calls = s.m.calls_total();
    let before = io(&s.m);
    let r = accepted(s.eq.read_at(&s.f, Vec::new(), 0));
    assert!(r.is_done());
    let d = block_on(r).unwrap();
    assert_eq!(d.result.unwrap(), 0);
    let w = accepted(s.eq.write_at(&s.f, Vec::new(), 3));
    match w.wait(ZERO) {
        Waited::Done(d) => d.result.unwrap(),
        other => panic!("{other:?}"),
    }
    assert_eq!(s.m.calls_total(), calls);
    assert_eq!(io(&s.m), before);
    assert_eq!(s.eq.in_flight(), 1);
    hold.release_all();
    reap(held).result.unwrap();

    // A closed queue, then a closed mount.
    let other = Eq::new_mock(s.m.clone(), &caller()).unwrap();
    other.close(T5).unwrap();
    let r = refused(other.read_at(&s.f, Vec::new(), 0));
    assert!(matches!(r.error, Error::Closed), "{:?}", r.error);
    s.dfs.close(ZERO).unwrap();
    let r = refused(s.eq.write_at(&s.f, Vec::new(), 0));
    assert!(matches!(r.error, Error::Closed), "{:?}", r.error);
    polls_never_wait(&s.m);
}

#[test]
fn buffer_methods_are_called_once_and_hold_nothing() {
    let s = setup(&caller().max_in_flight(1), 64);
    let probe = {
        let f = s.f.mount().clone();
        let eq = s.eq.clone();
        move || {
            match f.gate().try_begin() {
                TryBegin::Begun(b) => drop(b),
                TryBegin::Busy(e) => panic!("the submitter holds the mount: {e:?}"),
                TryBegin::Closed => panic!("closed"),
            }
            let _ = eq.stats();
            let _ = eq.in_flight();
        }
    };
    // Accepted.
    let b = TestBuf::new(vec![0; 8]).on_call(probe.clone());
    let c = b.counts.clone();
    let op = accepted(s.eq.read_at(&s.f, b, 0));
    assert_eq!(c.get(), (1, 1, 0));
    reap(op).result.unwrap();
    // Zero length.
    let b = TestBuf::new(Vec::new()).on_call(probe.clone());
    let c = b.counts.clone();
    accepted(s.eq.read_at(&s.f, b, 0));
    assert_eq!(c.get(), (1, 0, 0));
    // Full at the first look.
    s.eq.inner().reserve();
    let b = TestBuf::new(vec![0; 8]).on_call(probe.clone());
    let c = b.counts.clone();
    let r = refused(s.eq.read_at(&s.f, b, 0));
    assert!(matches!(r.error, Error::QueueFull { max_in_flight: 1 }));
    assert_eq!(c.get(), (1, 0, 0));
    s.eq.inner().unreserve();
    // Full at the reservation: another thread reserves after the pointer
    // call.
    let (tx, rx) = signal();
    let (tx2, rx2) = signal();
    {
        let eq = s.eq.clone();
        hooks(&s.m).set("SubmitPointer", move |_| {
            let eq = eq.clone();
            let tx = tx.clone();
            std::thread::spawn(move || {
                eq.inner().reserve();
                tx.send(()).unwrap();
            })
            .join()
            .unwrap();
        });
    }
    drop((tx2, rx2));
    let b = TestBuf::new(pattern(8, 3)).on_call(probe);
    let c = b.counts.clone();
    let r = refused(s.eq.write_at(&s.f, b, 0));
    wait(&rx);
    assert!(matches!(r.error, Error::QueueFull { max_in_flight: 1 }));
    assert_eq!(c.get(), (1, 1, 0));
    assert_eq!(r.buf.data, pattern(8, 3));
    s.eq.inner().unreserve();
    drop(r);
    assert_eq!(s.eq.in_flight(), 0);
    polls_never_wait(&s.m);
}

#[test]
fn boxed_buffers_are_read_and_written_in_place() {
    let s = setup(&caller(), 0);
    let data: Box<[u8]> = pattern(4096, 9).into_boxed_slice();
    let w = accepted(s.eq.write_at(&s.f, data, 0));
    assert!(!w.is_done());
    assert_eq!(s.eq.poll(T5).unwrap(), 1);
    reap(w).result.unwrap();
    let r = accepted(s.eq.read_at(&s.f, vec![0u8; 4096].into_boxed_slice(), 0));
    assert!(!r.is_done());
    assert_eq!(s.eq.poll(T5).unwrap(), 1);
    let d = reap(r);
    assert_eq!(d.result.unwrap(), 4096);
    let mut blocking = vec![0u8; 4096];
    s.f.read_exact_at(&mut blocking, 0).unwrap();
    assert_eq!(&*d.buf, &blocking[..]);
    assert_eq!(blocking, pattern(4096, 9));
    polls_never_wait(&s.m);
}

#[test]
fn completion_errors_are_the_blocking_errors() {
    let s = setup(&caller(), 0);
    s.m.fail_completion("dfs_write", libc::ENOSPC);
    let buf = vec![5u8; 10];
    let p = buf.as_ptr();
    let d = reap(accepted(s.eq.write_at(&s.f, buf, 0)));
    let e = d.result.unwrap_err();
    assert_eq!(dfs_errno(&e), ("dfs_write", libc::ENOSPC));
    assert!(e.is_no_space());
    match &e {
        Error::Dfs { path, .. } => assert_eq!(path.as_deref(), Some("/f")),
        _ => unreachable!(),
    }
    assert_eq!(d.buf.as_ptr(), p);
    assert_eq!(s.f.size().unwrap(), 0);
    polls_never_wait(&s.m);
}

#[test]
fn file_counters_count_each_operation_once() {
    let s = setup(&caller().max_in_flight(2), 60);
    // A read of 100 bytes that returns 60.
    let (rd0, wr0) = io(&s.m);
    let d = reap(accepted(s.eq.read_at(&s.f, vec![0u8; 100], 0)));
    assert_eq!(d.result.unwrap(), 60);
    let (rd1, wr1) = io(&s.m);
    assert_eq!(minus(rd1, rd0), counts(1, 0, 100, 60));
    // A write.
    reap(accepted(s.eq.write_at(&s.f, vec![1u8; 30], 0)))
        .result
        .unwrap();
    let (rd2, wr2) = io(&s.m);
    assert_eq!(minus(wr2, wr1), counts(1, 0, 30, 30));
    assert_eq!(minus(wr1, wr0), counts(0, 0, 0, 0));
    // Refused by the library at the submit.
    s.m.fail_next("dfs_read", libc::EIO);
    refused(s.eq.read_at(&s.f, vec![0u8; 10], 0));
    let (rd3, wr3) = io(&s.m);
    assert_eq!(minus(rd3, rd2), counts(1, 1, 10, 0));
    // Unlaunched with an error.
    s.m.leave_unlaunched("dfs_read", libc::EIO);
    reap(accepted(s.eq.read_at(&s.f, vec![0u8; 10], 0)))
        .result
        .unwrap_err();
    let (rd4, _) = io(&s.m);
    assert_eq!(minus(rd4, rd3), counts(1, 1, 10, 0));
    // Completed inline.
    s.m.complete_inline(true);
    let op = accepted(s.eq.write_at(&s.f, vec![2u8; 5], 0));
    assert!(op.is_done());
    reap(op).result.unwrap();
    s.m.complete_inline(false);
    let (rd5, wr5) = io(&s.m);
    assert_eq!(minus(wr5, wr3), counts(1, 0, 5, 5));
    // Reaped by a poll.
    let op = accepted(s.eq.read_at(&s.f, vec![0u8; 8], 0));
    assert_eq!(s.eq.poll(T5).unwrap(), 1);
    reap(op).result.unwrap();
    let (rd6, wr6) = io(&s.m);
    assert_eq!(minus(rd6, rd5), counts(1, 0, 8, 8));
    // Abandoned and completed later.
    drop(accepted(s.eq.write_at(&s.f, vec![3u8; 4], 0)));
    assert_eq!(s.eq.poll(T5).unwrap(), 1);
    let (rd7, wr7) = io(&s.m);
    assert_eq!(minus(wr7, wr6), counts(1, 0, 4, 4));
    // QueueFull: nothing.
    let hold = s.m.hold_completions();
    let a = accepted(s.eq.read_at(&s.f, vec![0u8; 4], 0));
    let b = accepted(s.eq.read_at(&s.f, vec![0u8; 4], 0));
    let (rd8, wr8) = io(&s.m);
    refused(s.eq.write_at(&s.f, vec![0u8; 4], 0));
    assert_eq!(io(&s.m), (rd8, wr8));
    assert_eq!(minus(rd8, rd7), counts(2, 0, 8, 0));
    assert_eq!(wr8, wr7);
    drop(hold);
    reap(a).result.unwrap();
    reap(b).result.unwrap();
    let (rd9, _) = io(&s.m);
    assert_eq!(minus(rd9, rd7), counts(2, 0, 8, 8));
    polls_never_wait(&s.m);
}

#[test]
fn partial_read_failure_reports_no_bytes() {
    let s = setup(&caller(), 100);
    let (rd0, _) = io(&s.m);
    let copied = s.m.bytes_read();
    s.m.fail_after_partial("dfs_read", 10, libc::EIO);
    let d = reap(accepted(s.eq.read_at(&s.f, vec![0u8; 100], 0)));
    assert_eq!(dfs_errno(&d.result.unwrap_err()), ("dfs_read", libc::EIO));
    let (rd1, _) = io(&s.m);
    assert_eq!(minus(rd1, rd0), counts(1, 1, 100, 0));
    assert_eq!(s.m.bytes_read() - copied, 10);
    polls_never_wait(&s.m);
}

#[test]
fn partial_write_failure_keeps_the_stored_prefix() {
    let s = setup(&caller(), 0);
    let (_, wr0) = io(&s.m);
    s.m.fail_after_partial("dfs_write", 10, libc::EIO);
    let d = reap(accepted(s.eq.write_at(&s.f, pattern(50, 1), 0)));
    assert_eq!(dfs_errno(&d.result.unwrap_err()), ("dfs_write", libc::EIO));
    let (_, wr1) = io(&s.m);
    assert_eq!(minus(wr1, wr0), counts(1, 1, 50, 0));
    assert_eq!(s.f.size().unwrap(), 10);
    let mut back = vec![0u8; 10];
    s.f.read_exact_at(&mut back, 0).unwrap();
    assert_eq!(back, pattern(50, 1)[..10]);

    // The prefix does not fit: ENOSPC, nothing stored, the fault spent.
    let s = setup(&caller(), 0);
    let used = s.m.stats();
    let _ = used;
    s.m.capacity(Some(2));
    let (_, wr0) = io(&s.m);
    s.m.fail_after_partial("dfs_write", 3, libc::EIO);
    let d = reap(accepted(s.eq.write_at(&s.f, vec![9u8; 8], 0)));
    assert_eq!(
        dfs_errno(&d.result.unwrap_err()),
        ("dfs_write", libc::ENOSPC)
    );
    assert_eq!(s.f.size().unwrap(), 0);
    let (_, wr1) = io(&s.m);
    assert_eq!(minus(wr1, wr0), counts(1, 1, 8, 0));
    // Spent: the next write of 2 bytes is whole.
    reap(accepted(s.eq.write_at(&s.f, vec![1u8; 2], 0)))
        .result
        .unwrap();
    assert_eq!(s.f.size().unwrap(), 2);
    polls_never_wait(&s.m);
}

#[test]
fn queue_full_returns_the_buffer() {
    let s = setup(&caller().max_in_flight(2), 16);
    let hold = s.m.hold_completions();
    let a = accepted(s.eq.read_at(&s.f, vec![0u8; 4], 0));
    let b = accepted(s.eq.read_at(&s.f, vec![0u8; 4], 0));
    let inits = s.m.calls("daos_event_init");
    let buf = vec![0u8; 4];
    let p = buf.as_ptr();
    let r = refused(s.eq.read_at(&s.f, buf, 0));
    assert!(matches!(r.error, Error::QueueFull { max_in_flight: 2 }));
    assert_eq!(r.buf.as_ptr(), p);
    assert_eq!(s.m.calls("daos_event_init"), inits);
    drop((a, b));
    let r = refused(s.eq.read_at(&s.f, r.buf, 0));
    assert!(matches!(r.error, Error::QueueFull { .. }));
    assert_eq!(s.eq.stats().queue_full, 2);
    drop(hold);
    assert_eq!(s.eq.poll(T5).unwrap(), 2);
    let op = accepted(s.eq.read_at(&s.f, r.buf, 0));
    reap(op).result.unwrap();
    assert_eq!(s.eq.in_flight(), 0);
    s.dfs.close(ZERO).unwrap();
    polls_never_wait(&s.m);
}

#[test]
fn refused_by_the_library() {
    let s = setup(&caller(), 16);
    s.m.fail_next("dfs_read", libc::EIO);
    let buf = vec![0u8; 4];
    let p = buf.as_ptr();
    let r = refused(s.eq.read_at(&s.f, buf, 0));
    assert_eq!(dfs_errno(&r.error), ("dfs_read", libc::EIO));
    assert_eq!(r.buf.as_ptr(), p);
    assert_eq!(s.m.calls("daos_event_fini"), 1);
    assert_eq!(s.eq.in_flight(), 0);
    s.m.fail_next("daos_event_init", -1003);
    let reads = s.m.calls("dfs_read");
    let r = refused(s.eq.read_at(&s.f, r.buf, 0));
    match &r.error {
        Error::Daos { op, .. } => assert_eq!(*op, "daos_event_init"),
        other => panic!("{other:?}"),
    }
    assert_eq!(r.buf.as_ptr(), p);
    assert_eq!(s.m.calls("dfs_read"), reads);
    assert_eq!(s.eq.in_flight(), 0);
    s.dfs.close(ZERO).unwrap();
    polls_never_wait(&s.m);
}

#[test]
fn handle_of_another_backend_is_refused() {
    let s = setup(&caller(), 16);
    let other = backend();
    let eq2 = Eq::new_mock(other.clone(), &caller()).unwrap();
    let (a, b) = (s.m.calls_total(), other.calls_total());
    let buf = vec![0u8; 4];
    let p = buf.as_ptr();
    let r = refused(eq2.read_at(&s.f, buf, 0));
    assert!(matches!(r.error, Error::InvalidArgument(_)));
    assert_eq!(r.buf.as_ptr(), p);
    assert_eq!((s.m.calls_total(), other.calls_total()), (a, b));
    assert_eq!(eq2.in_flight(), 0);
    s.dfs.close(ZERO).unwrap();
}

#[test]
fn inline_completion_is_claimed_by_the_submitter() {
    let s = setup(&caller(), 16);
    s.m.complete_inline(true);
    let mut op = accepted(s.eq.read_at(&s.f, vec![0u8; 16], 0));
    assert!(op.is_done());
    assert_eq!(s.m.calls("daos_eq_poll"), 0);
    assert_eq!(s.eq.stats().claimed_at_submit, 1);
    assert_eq!(s.m.calls("daos_event_fini"), 1);
    let w = Counting::new();
    match poll_once(&mut op, &w) {
        Poll::Ready(Ok(d)) => assert_eq!(d.result.unwrap(), 16),
        other => panic!("{other:?}"),
    }
    assert_eq!(w.wakes(), 0);
    polls_never_wait(&s.m);
}

#[test]
fn unlaunched_operation_completes_once() {
    for mode in MODES {
        let s = setup(&EqOptions::new().reaper(mode), 16);
        let idle = Arc::new(AtomicUsize::new(0));
        {
            let idle = idle.clone();
            hooks(&s.m).record("ReaperIdle", move |_| {
                idle.fetch_add(1, Ordering::SeqCst);
            });
        }
        s.m.leave_unlaunched("dfs_read", libc::EIO);
        let buf = vec![0u8; 4];
        let p = buf.as_ptr();
        let op = accepted(s.eq.read_at(&s.f, buf, 0));
        assert!(op.is_done());
        let d = done(op.wait(ZERO));
        assert_eq!(dfs_errno(&d.result.unwrap_err()), ("dfs_read", libc::EIO));
        assert_eq!(d.buf.as_ptr(), p);
        assert_eq!(s.m.calls("daos_event_fini"), 1);
        if mode == Reaper::Thread {
            let n = idle.load(Ordering::SeqCst);
            assert!(until(
                || idle.load(Ordering::SeqCst) > n || s.eq.in_flight() == 0
            ));
            assert_eq!(s.eq.in_flight(), 0);
        } else {
            assert_eq!(s.m.calls("daos_eq_poll"), 0);
        }
    }
}

#[test]
fn poll_never_asks_to_wait_for_running_events() {
    let s = setup(&caller().poll_slice(Duration::from_millis(7)), 16);
    s.m.leave_unlaunched("dfs_read", libc::EIO);
    let (tx, rx) = signal();
    let (tx2, rx2) = signal();
    hooks(&s.m).set("SubmitCalled", stop_at(tx, rx2));
    let (eq, f) = (s.eq.clone(), s.f.clone());
    let t = std::thread::spawn(move || eq.read_at(&f, vec![0u8; 4], 0).map(|op| op.id()));
    wait(&rx);
    // The table has the entry; the native lists are empty.
    assert_eq!(s.eq.poll(Duration::from_millis(20)).unwrap(), 0);
    let polls = s.m.eq_polls();
    assert!(!polls.is_empty());
    for (wait_running, timeout, n) in &polls {
        assert_eq!(*wait_running, 0);
        assert!(*timeout <= 7_000, "{polls:?}");
        assert_eq!(*n as usize, s.eq.inner().options.reap_batch);
    }
    tx2.send(()).unwrap();
    t.join().unwrap().unwrap();
    polls_never_wait(&s.m);
}

#[test]
fn failed_event_test_is_repeated_by_the_poll_owner() {
    for mode in MODES {
        // Unlaunched; the test at submit fails once.
        let s = setup(&caller().reaper(mode), 16);
        let hold = s.m.hold_completions();
        s.m.leave_unlaunched("dfs_read", libc::EIO);
        s.m.fail_next("daos_event_test", -1);
        let op = accepted(s.eq.read_at(&s.f, vec![0u8; 4], 0));
        assert_eq!(s.eq.stats().event_test_errors, 1);
        if mode == Reaper::Caller {
            assert!(!op.is_done());
            // A pass needs an entry in the table: there is one.
            assert_eq!(s.eq.poll(ZERO).unwrap(), 1);
        }
        let d = done(op.wait(T5));
        assert_eq!(dfs_errno(&d.result.unwrap_err()), ("dfs_read", libc::EIO));
        assert_eq!(s.m.calls("daos_event_fini"), 1);
        drop(hold);

        // The repeated test fails once more.
        s.m.leave_unlaunched("dfs_read", libc::EIO);
        s.m.fail_nth("daos_event_test", 0, -1, 2);
        let op = accepted(s.eq.read_at(&s.f, vec![0u8; 4], 0));
        if mode == Reaper::Caller {
            assert_eq!(s.eq.poll(ZERO).unwrap(), 0);
            assert!(!op.is_done());
            assert_eq!(s.eq.poll(ZERO).unwrap(), 1);
        }
        let d = done(op.wait(T5));
        assert!(d.result.is_err());
        assert_eq!(s.eq.stats().event_test_errors, 3);
        assert_eq!(s.m.calls("daos_event_fini"), 2);

        // Launched with a failed test: the batch completes it, the repeat
        // is skipped.
        s.m.fail_next("daos_event_test", -1);
        let tests = s.m.calls("daos_event_test");
        let op = accepted(s.eq.read_at(&s.f, vec![0u8; 4], 0));
        let d = done(op.wait(T5));
        assert_eq!(d.result.unwrap(), 4);
        assert_eq!(s.m.calls("daos_event_test"), tests + 1);
        assert_eq!(s.m.calls("daos_event_fini"), 3);
        polls_never_wait(&s.m);
    }
}

/// A submit on another thread, stopped at the test point `at`.
fn stopped_submit(
    s: &Setup,
    at: &'static str,
) -> (
    std::sync::mpsc::SyncSender<()>,
    std::thread::JoinHandle<Op<(), Vec<u8>>>,
) {
    let (tx, rx) = signal();
    let (tx2, rx2) = signal();
    hooks(&s.m).set(at, stop_at(tx, rx2));
    let (eq, f) = (s.eq.clone(), s.f.clone());
    let t = std::thread::spawn(move || accepted(eq.write_at(&f, vec![4u8; 8], 0)));
    wait(&rx);
    (tx2, t)
}

#[test]
fn finalise_orders() {
    // a: a poll pass claims before the submitter's event test.
    let s = setup(&caller(), 0);
    let (go, t) = stopped_submit(&s, "SubmitCalled");
    assert_eq!(s.eq.poll(ZERO).unwrap(), 0);
    assert_eq!(s.m.calls("daos_event_fini"), 0);
    go.send(()).unwrap();
    let op = t.join().unwrap();
    assert!(op.is_done());
    assert_eq!(s.m.calls("daos_event_fini"), 1);
    assert_eq!(s.eq.stats().claimed_at_submit, 0);
    reap(op).result.unwrap();

    // b: between the test and the submit bit.
    let s = setup(&caller(), 0);
    let (go, t) = stopped_submit(&s, "SubmitTested");
    assert_eq!(s.eq.poll(ZERO).unwrap(), 0);
    assert_eq!(s.m.calls("daos_event_fini"), 0);
    go.send(()).unwrap();
    let op = t.join().unwrap();
    assert!(op.is_done());
    assert_eq!(s.m.calls("daos_event_fini"), 1);
    reap(op).result.unwrap();

    // c: the future was polled once, then a poll pass finalises.
    let s = setup(&caller(), 0);
    let mut op = accepted(s.eq.write_at(&s.f, vec![4u8; 8], 0));
    let w = Counting::new();
    assert!(poll_once(&mut op, &w).is_pending());
    assert_eq!(s.eq.poll(ZERO).unwrap(), 1);
    assert_eq!(w.wakes(), 1);
    assert!(matches!(poll_once(&mut op, &w), Poll::Ready(Ok(_))));
    assert_eq!(s.m.calls("daos_event_fini"), 1);

    // d: the submitter's test claims; a later poll returns nothing.
    let s = setup(&caller(), 0);
    s.m.complete_inline(true);
    let mut op = accepted(s.eq.write_at(&s.f, vec![4u8; 8], 0));
    assert_eq!(s.eq.stats().claimed_at_submit, 1);
    assert_eq!(s.eq.poll(ZERO).unwrap(), 0);
    let w = Counting::new();
    assert!(matches!(poll_once(&mut op, &w), Poll::Ready(Ok(_))));
    assert_eq!(w.wakes(), 0);
    assert_eq!(s.m.calls("daos_event_fini"), 1);

    // e: the native call completed the event and has not returned; a poll
    // pass returns the event meanwhile.
    let s = setup(&caller(), 0);
    s.m.complete_inline(true);
    let pause = s.m.pause_next("dfs_write after launch");
    let (eq, f) = (s.eq.clone(), s.f.clone());
    let t = std::thread::spawn(move || accepted(eq.write_at(&f, vec![4u8; 8], 0)));
    assert!(pause.wait_entered(LIMIT));
    assert_eq!(s.eq.poll(ZERO).unwrap(), 0);
    assert_eq!(s.m.calls("daos_event_fini"), 0);
    assert_eq!(s.f.mount().gate().leases(), 1);
    pause.release();
    let op = t.join().unwrap();
    assert!(op.is_done());
    assert_eq!(s.m.calls("daos_event_fini"), 1);
    assert_eq!(s.f.mount().gate().leases(), 0);
    reap(op).result.unwrap();
    polls_never_wait(&s.m);

    // f: a poll pass claims after the submit bit while the submitter is
    // stopped there; the pass finalises and the submitter does not.
    let s = setup(&caller(), 0);
    let (go, t) = stopped_submit(&s, "SubmitBit");
    assert_eq!(s.eq.poll(ZERO).unwrap(), 1);
    assert_eq!(s.m.calls("daos_event_fini"), 1);
    go.send(()).unwrap();
    let op = t.join().unwrap();
    assert!(op.is_done());
    assert_eq!(s.m.calls("daos_event_fini"), 1);
    reap(op).result.unwrap();
}

#[test]
fn block_outlives_the_poll_that_returned_it() {
    let s = setup(&caller().reap_batch(1), 0);
    let ran = Arc::new(Mutex::new(Vec::new()));
    let buf = {
        let (eq, m, ran) = (s.eq.clone(), s.m.clone(), ran.clone());
        TestBuf::new(vec![1u8; 8]).on_drop(move || {
            let polled = eq.poll(ZERO);
            let _ = eq.stats();
            let _ = m.close_all(ZERO);
            ran.lock()
                .unwrap()
                .push((polled.ok(), std::thread::current().id()));
        })
    };
    // The first submit stops after its native call.
    let (tx, rx) = signal();
    let (tx2, rx2) = signal();
    hooks(&s.m).set("SubmitCalled", stop_at(tx, rx2));
    let (eq, f) = (s.eq.clone(), s.f.clone());
    let submitter = std::thread::spawn(move || accepted(eq.write_at(&f, buf, 0)));
    wait(&rx);
    // The poller stops after the poll returned the first event.
    let (ptx, prx) = signal();
    let (ptx2, prx2) = signal();
    hooks(&s.m).set("PollReturned", stop_at(ptx, prx2));
    let eq = s.eq.clone();
    let (done_tx, done_rx) = channel();
    std::thread::spawn(move || {
        let n = eq.poll(ZERO);
        let _ = done_tx.send((n, std::thread::current().id()));
    });
    wait(&prx);
    // A second completion, ready and not returned (batch of 1). Its submit
    // needs the hooks gone: they were set once and ran.
    let second = accepted(s.eq.write_at(&s.f, vec![2u8; 8], 8));
    tx2.send(()).unwrap();
    let op = submitter.join().unwrap();
    assert!(op.is_done());
    assert_eq!(s.eq.stats().claimed_at_submit, 1);
    drop(op);
    assert_eq!(s.eq.inner().freed.load(Ordering::SeqCst), 0);
    assert!(ran.lock().unwrap().is_empty());
    ptx2.send(()).unwrap();
    // A destructor that waits for the queue's mutex never returns.
    let (n, poller_id) = done_rx.recv_timeout(T5).unwrap();
    assert_eq!(n.unwrap(), 0);
    let ran = ran.lock().unwrap().clone();
    assert_eq!(ran, [(Some(1), poller_id)]);
    assert!(second.is_done());
    assert_eq!(s.eq.stats().completed, 2);
    drop(second);
    assert_eq!(s.eq.inner().freed.load(Ordering::SeqCst), 2);
    polls_never_wait(&s.m);
}

#[test]
fn finaliser_drops_no_block_under_the_queue_lock() {
    let s = setup(&caller().reap_batch(1), 0);
    let ran = Arc::new(Mutex::new(Vec::new()));
    let buf = {
        let (eq, ran) = (s.eq.clone(), ran.clone());
        TestBuf::new(vec![1u8; 8]).on_drop(move || {
            ran.lock().unwrap().push(eq.poll(ZERO).ok());
        })
    };
    drop(accepted(s.eq.write_at(&s.f, buf, 0)));
    let second = accepted(s.eq.write_at(&s.f, vec![2u8; 8], 8));
    assert_eq!(s.eq.poll(ZERO).unwrap(), 1);
    assert_eq!(*ran.lock().unwrap(), [Some(1)]);
    assert!(second.is_done());
    polls_never_wait(&s.m);
}

/// The event addresses of the table, and those the backend lists.
fn table_and_backend(s: &Setup) -> (Vec<usize>, Vec<usize>) {
    let mut table: Vec<usize> =
        s.eq.inner()
            .lock()
            .table
            .values()
            .map(|e| e.block.at().ev() as usize)
            .collect();
    let mut out = vec![std::ptr::null_mut(); 64];
    // SAFETY: an array of 64 entries; the queue exists.
    let n = unsafe {
        s.m.daos_eq_query(
            s.eq.inner().eqh(),
            crate::sys::DAOS_EQR_ALL,
            64,
            out.as_mut_ptr(),
        )
    };
    let mut listed: Vec<usize> = out[..n as usize].iter().map(|p| *p as usize).collect();
    table.sort();
    listed.sort();
    (table, listed)
}

#[test]
fn per_event_accounting_matches_the_backend() {
    let s = setup(&caller(), 0);
    let hold = s.m.hold_completions();
    let ops: Vec<_> = (0..5)
        .map(|i| accepted(s.eq.write_at(&s.f, vec![i as u8; 4], i * 4)))
        .collect();
    let check = |n: usize| {
        let (t, l) = table_and_backend(&s);
        assert_eq!(t.len(), n);
        assert_eq!(t, l);
    };
    check(5);
    assert_eq!(hold.release_one() as usize + hold.release_one() as usize, 2);
    check(5);
    assert_eq!(s.eq.poll(ZERO).unwrap(), 2);
    check(3);
    assert_eq!(hold.release_all(), 3);
    assert_eq!(s.eq.poll(ZERO).unwrap(), 3);
    check(0);
    drop(ops);
    polls_never_wait(&s.m);
}

#[test]
fn nothing_completes_without_a_poll_in_caller_mode() {
    let s = setup(&caller(), 16);
    let mut op = accepted(s.eq.read_at(&s.f, vec![0u8; 16], 0));
    let w = Counting::new();
    assert!(poll_once(&mut op, &w).is_pending());
    std::thread::sleep(Duration::from_millis(20));
    assert!(poll_once(&mut op, &w).is_pending());
    assert_eq!(w.wakes(), 0);
    assert_eq!(s.eq.poll(ZERO).unwrap(), 1);
    assert_eq!(s.m.calls("daos_eq_poll"), 1);
    assert_eq!(s.m.eq_polls()[0].1, 0);
    assert_eq!(w.wakes(), 1);
    assert!(matches!(poll_once(&mut op, &w), Poll::Ready(Ok(_))));
    polls_never_wait(&s.m);
}

/// A poll of `s.eq` on another thread, stopped inside the mock poll.
fn paused_poll(s: &Setup) -> (crate::mock::PauseHandle, std::thread::JoinHandle<usize>) {
    let pause = s.m.pause_next("daos_eq_poll");
    let eq = s.eq.clone();
    let t = std::thread::spawn(move || eq.poll(ZERO).unwrap());
    assert!(pause.wait_entered(LIMIT));
    (pause, t)
}

#[test]
fn zero_wait_behind_another_owner_makes_no_call() {
    let s = setup(&caller(), 16);
    let op = accepted(s.eq.read_at(&s.f, vec![0u8; 16], 0));
    let (pause, a) = paused_poll(&s);
    assert_eq!(s.eq.poll(ZERO).unwrap(), 0);
    let op = match op.wait(ZERO) {
        Waited::Pending(op) => op,
        other => panic!("{other:?}"),
    };
    assert_eq!(s.eq.stats().expired_waits, 1);
    assert_eq!(s.m.calls("daos_eq_poll"), 1);
    pause.release();
    assert_eq!(a.join().unwrap(), 1);
    assert!(op.is_done());
    polls_never_wait(&s.m);
}

#[test]
fn only_the_latest_waker_is_woken() {
    let s = setup(&caller(), 16);
    let mut op = accepted(s.eq.read_at(&s.f, vec![0u8; 16], 0));
    let (wr1, wr2) = (Counting::new(), Counting::new());
    assert!(poll_once(&mut op, &wr1).is_pending());
    assert!(poll_once(&mut op, &wr2).is_pending());
    assert_eq!(s.eq.poll(ZERO).unwrap(), 1);
    assert_eq!((wr1.wakes(), wr2.wakes()), (0, 1));
    polls_never_wait(&s.m);
}

#[test]
fn wait_reaps_in_caller_mode() {
    let s = setup(&caller(), 16);
    let op = accepted(s.eq.read_at(&s.f, vec![0u8; 16], 0));
    let d = done(op.wait(T5));
    assert_eq!(d.result.unwrap(), 16);
    assert_eq!(d.buf, pattern(16, 7));
    assert_eq!(s.m.calls("daos_eq_poll"), 1);
    polls_never_wait(&s.m);
}

#[test]
fn thread_mode_completes_on_its_own() {
    let s = setup(&EqOptions::new(), 16);
    let hold = s.m.hold_completions();
    let op = accepted(s.eq.read_at(&s.f, vec![0u8; 16], 0));
    assert!(hold.wait_held(1, LIMIT));
    assert!(!op.is_done());
    assert!(hold.release_one());
    let d = block_on(op).unwrap();
    assert_eq!(d.result.unwrap(), 16);
    polls_never_wait(&s.m);
}

#[test]
fn waker_reaps_the_next_event_itself() {
    // Caller mode: the waker polls again and reaps the second one.
    let s = setup(&caller().reap_batch(1), 16);
    let mut a = accepted(s.eq.read_at(&s.f, vec![0u8; 8], 0));
    let mut b = accepted(s.eq.read_at(&s.f, vec![0u8; 8], 8));
    let inner = Arc::new(Mutex::new(None));
    let w = {
        let (eq, inner) = (s.eq.clone(), inner.clone());
        Counting::with(move || {
            *inner.lock().unwrap() = Some(eq.poll(ZERO).ok());
        })
    };
    assert!(poll_once(&mut a, &w).is_pending());
    assert_eq!(s.eq.poll(ZERO).unwrap(), 1);
    assert_eq!(*inner.lock().unwrap(), Some(Some(1)));
    let plain = Counting::new();
    assert!(matches!(poll_once(&mut a, &plain), Poll::Ready(Ok(_))));
    assert!(matches!(poll_once(&mut b, &plain), Poll::Ready(Ok(_))));
    assert_eq!(s.m.eq_max_inside(), 1);
    polls_never_wait(&s.m);

    // Thread mode: the waker hands the second operation to another thread,
    // which gets it from its wait.
    let s = setup(&EqOptions::new().reap_batch(1), 16);
    let hold = s.m.hold_completions();
    let mut a = accepted(s.eq.read_at(&s.f, vec![0u8; 8], 0));
    let b = accepted(s.eq.read_at(&s.f, vec![0u8; 8], 8));
    assert!(hold.wait_held(2, LIMIT));
    let (tx, rx) = channel();
    let slot = Arc::new(Mutex::new(Some(b)));
    let w = {
        let slot = slot.clone();
        Counting::with(move || {
            if let Some(b) = slot.lock().unwrap().take() {
                let tx = tx.clone();
                std::thread::spawn(move || {
                    let _ = tx.send(matches!(b.wait(T5), Waited::Done(_)));
                });
            }
        })
    };
    assert!(poll_once(&mut a, &w).is_pending());
    hold.release_all();
    assert!(rx.recv_timeout(LIMIT).unwrap());
    assert!(block_on(a).is_ok());
    polls_never_wait(&s.m);
}

#[test]
fn abandoned_buffer_destructor_may_use_the_queue() {
    for mode in MODES {
        let s = setup(&EqOptions::new().reaper(mode).reap_batch(1), 0);
        let hold = s.m.hold_completions();
        let (tx, rx) = channel();
        let buf = {
            let eq = s.eq.clone();
            TestBuf::new(vec![1u8; 8]).on_drop(move || {
                let polled = eq.poll(ZERO).ok();
                let _ = eq.stats();
                let _ = tx.send(polled);
            })
        };
        drop(accepted(s.eq.write_at(&s.f, buf, 0)));
        // A second completion, ready when the first is reaped.
        let second = accepted(s.eq.write_at(&s.f, vec![2u8; 8], 8));
        assert!(hold.wait_held(2, LIMIT));
        drop(hold);
        if mode == Reaper::Caller {
            let eq = s.eq.clone();
            std::thread::spawn(move || {
                let _ = eq.poll(ZERO);
            });
            // The destructor polls with the ownership given back and the
            // block's mutex free: it reaps the second one.
            assert_eq!(rx.recv_timeout(T5).unwrap(), Some(1));
        } else {
            // Thread mode: no poll by the program.
            assert_eq!(rx.recv_timeout(T5).unwrap(), None);
        }
        assert!(done(second.wait(T5)).result.is_ok());
        polls_never_wait(&s.m);
    }
}

#[test]
fn concurrent_polls_have_one_owner() {
    let s = setup(&caller().max_in_flight(100), 0);
    let hold = s.m.hold_completions();
    let ops: Vec<_> = (0..100)
        .map(|i| accepted(s.eq.write_at(&s.f, vec![1u8; 4], i * 4)))
        .collect();
    let total = Arc::new(AtomicUsize::new(0));
    let threads: Vec<_> = (0..4)
        .map(|_| {
            let (eq, total) = (s.eq.clone(), total.clone());
            std::thread::spawn(move || {
                while total.load(Ordering::SeqCst) < 100 {
                    let n = eq.poll(Duration::from_millis(2)).unwrap();
                    total.fetch_add(n, Ordering::SeqCst);
                }
            })
        })
        .collect();
    for _ in 0..10 {
        for _ in 0..10 {
            assert!(hold.release_one());
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    for t in threads {
        t.join().unwrap();
    }
    assert_eq!(total.load(Ordering::SeqCst), 100);
    assert!(ops.iter().all(Op::is_done));
    assert_eq!(s.m.eq_max_inside(), 1);
    polls_never_wait(&s.m);
}

#[test]
fn short_wait_behind_a_long_poll() {
    let s = setup(&caller(), 16);
    let op = accepted(s.eq.read_at(&s.f, vec![0u8; 16], 0));
    let (pause, a) = paused_poll(&s);
    let t0 = super::tests::still();
    let ctx = testing::context();
    let (tx, rx) = sync_channel(1);
    let b = std::thread::spawn(move || {
        testing::adopt(ctx);
        let _ = tx.send(());
        matches!(op.wait(Duration::from_secs(60)), Waited::Pending(_))
    });
    rx.recv().unwrap();
    std::thread::sleep(Duration::from_millis(5));
    testing::set_clock(Some(t0 + Duration::from_secs(61)));
    assert!(b.join().unwrap());
    assert_eq!(s.m.calls("daos_eq_poll"), 1);
    pause.release();
    assert_eq!(a.join().unwrap(), 1);
    testing::set_clock(None);
    polls_never_wait(&s.m);
}

#[test]
fn refused_native_call_is_not_counted_as_submitted() {
    let s = setup(&caller(), 16);
    s.m.fail_next("dfs_read", libc::EIO);
    match s.eq.read_at(&s.f, vec![0u8; 16], 0) {
        Err(r) => assert!(matches!(r.error, Error::Dfs { .. }), "{:?}", r.error),
        Ok(op) => panic!("{op:?}"),
    }
    let st = s.eq.stats();
    assert_eq!((st.submitted, st.rejected, st.in_flight), (0, 1, 0));
    // An accepted one is counted.
    let op = accepted(s.eq.read_at(&s.f, vec![0u8; 16], 0));
    assert_eq!(s.eq.stats().submitted, 1);
    assert_eq!(done(op.wait(T5)).result.unwrap(), 16);
}

#[test]
fn wait_and_close_try_a_failed_poll_again() {
    // Op::wait.
    let s = setup(&caller(), 16);
    let op = accepted(s.eq.read_at(&s.f, vec![0u8; 16], 0));
    s.m.fail_next("daos_eq_poll", -1003);
    assert_eq!(done(op.wait(T5)).result.unwrap(), 16);
    assert_eq!(s.eq.stats().poll_errors, 1);
    // The drain of Eq::close.
    let s = setup(&caller(), 16);
    let op = accepted(s.eq.read_at(&s.f, vec![0u8; 16], 0));
    s.m.fail_next("daos_eq_poll", -1003);
    s.eq.close(T5).unwrap();
    assert_eq!(s.eq.stats().poll_errors, 1);
    assert_eq!(done(op.wait(ZERO)).result.unwrap(), 16);
}

#[test]
fn reaped_by_the_failed_pass_ends_wait_and_close_at_once() {
    // The poll of a pass fails, and the same pass reaps the last operation
    // by testing it again: the loop ends there and does not wait a slice.
    // The order of the injected errors is made up: an event that the
    // launch already completed (complete_inline) gets an event_test error
    // and then an eq_poll error. DAOS v2.6.4 and v2.8.1 run the completion
    // callback before progress, so they do not produce this order; the
    // order they can produce is a progress error while the event is
    // RUNNING, with the completion seen by the second event_test of the
    // same pass. What this test checks is the loop: after a failed pass it
    // looks at its end condition before it waits.
    let slow = caller().poll_slice(Duration::from_secs(60));
    let long = Duration::from_secs(60);
    for close in [false, true] {
        let s = setup(&slow, 16);
        s.m.complete_inline(true);
        s.m.fail_next("daos_event_test", -1003);
        let op = accepted(s.eq.read_at(&s.f, vec![0u8; 16], 0));
        assert_eq!(s.eq.stats().event_test_errors, 1);
        s.m.fail_next("daos_eq_poll", -1003);
        let (tx, rx) = channel();
        let eq = s.eq.clone();
        std::thread::spawn(move || {
            let r = if close {
                eq.close(long).map(|()| 0)
            } else {
                done(op.wait(long)).result
            };
            let _ = tx.send(r.map_err(|e| format!("{e:?}")));
        });
        let r = rx.recv_timeout(T5).expect("the call waited a slice");
        assert_eq!(r.unwrap(), if close { 0 } else { 16 });
        assert_eq!(s.eq.stats().poll_errors, 1);
    }
}

#[test]
fn poll_error_is_recorded_and_reaping_goes_on() {
    for mode in MODES {
        let s = setup(&EqOptions::new().reaper(mode), 16);
        let hold = s.m.hold_completions();
        let op = accepted(s.eq.read_at(&s.f, vec![0u8; 16], 0));
        assert!(hold.wait_held(1, LIMIT));
        s.m.fail_next("daos_eq_poll", -1003);
        if mode == Reaper::Caller {
            match s.eq.poll(ZERO) {
                Err(Error::Daos { op, .. }) => assert_eq!(op, "daos_eq_poll"),
                other => panic!("{other:?}"),
            }
        } else {
            assert!(until(|| s.eq.stats().poll_errors == 1));
        }
        assert_eq!(s.eq.stats().poll_errors, 1);
        drop(hold);
        assert_eq!(done(op.wait(T5)).result.unwrap(), 16);
        polls_never_wait(&s.m);
    }
}

#[test]
fn panicking_waker_does_not_strand_the_batch() {
    let s = setup(&caller(), 16);
    let mut ops: Vec<_> = (0..3)
        .map(|i| accepted(s.eq.read_at(&s.f, vec![0u8; 4], i * 4)))
        .collect();
    let bad = Counting::with(|| panic!("test action: the waker panics"));
    let good = [Counting::new(), Counting::new()];
    assert!(poll_once(&mut ops[0], &bad).is_pending());
    assert!(poll_once(&mut ops[1], &good[0]).is_pending());
    assert!(poll_once(&mut ops[2], &good[1]).is_pending());
    assert_eq!(s.eq.poll(ZERO).unwrap(), 3);
    assert_eq!((good[0].wakes(), good[1].wakes()), (1, 1));
    assert_eq!(s.eq.stats().waker_panics, 1);
    let d = reap(accepted(s.eq.read_at(&s.f, vec![0u8; 4], 0)));
    assert_eq!(d.result.unwrap(), 4);
    polls_never_wait(&s.m);
}

#[test]
fn waker_may_use_and_drop_the_queue() {
    for mode in MODES {
        let s = setup(&EqOptions::new().reaper(mode), 16);
        let slot = Arc::new(Mutex::new(Some(s.eq.clone())));
        let f = s.f.clone();
        let (tx, rx) = channel();
        let w = {
            let slot = slot.clone();
            Counting::with(move || {
                if let Some(eq) = slot.lock().unwrap().take() {
                    let _ = eq.stats();
                    let next = eq.read_at(&f, vec![0u8; 4], 0);
                    let _ = tx.send(next.ok());
                    drop(eq);
                }
            })
        };
        let Setup {
            m,
            dfs,
            f: file,
            eq,
        } = s;
        let hold = m.hold_completions();
        let mut op = accepted(eq.read_at(&file, vec![0u8; 4], 0));
        assert!(poll_once(&mut op, &w).is_pending());
        drop(hold);
        if mode == Reaper::Caller {
            let eq2 = eq.clone();
            drop(eq);
            assert_eq!(eq2.poll(T5).unwrap(), 1);
            drop(eq2);
        } else {
            drop(eq);
        }
        let next = rx.recv_timeout(T5).unwrap().expect("the waker's submit");
        drop(op);
        // The operation submitted by the waker keeps the queue until it is
        // reaped; in caller mode its wait reaps it.
        if mode == Reaper::Caller {
            assert_eq!(m.open_queues(), 1);
        }
        assert!(matches!(next.wait(T5), Waited::Done(_)));
        assert!(until(|| m.open_queues() == 0));
        assert_eq!(destroys(&m), 1);
        drop((dfs, file));
    }
}

#[test]
fn replaced_waker_may_reap_the_same_operation() {
    // A waker whose drop reaps the queue (caller mode).
    struct ReapOnDrop(Eq);
    impl std::task::Wake for ReapOnDrop {
        fn wake(self: Arc<Self>) {}
    }
    impl Drop for ReapOnDrop {
        fn drop(&mut self) {
            let _ = self.0.poll(ZERO);
        }
    }
    let s = setup(&caller(), 16);
    let hold = s.m.hold_completions();
    let mut op = s.eq.read_at(&s.f, vec![0u8; 16], 0).unwrap();
    let (tx, rx) = sync_channel(1);
    let t = std::thread::spawn(move || {
        let first = std::task::Waker::from(Arc::new(ReapOnDrop(s.eq.clone())));
        let mut cx = std::task::Context::from_waker(&first);
        let first_poll = std::future::Future::poll(std::pin::Pin::new(&mut op), &mut cx);
        assert!(first_poll.is_pending());
        // The operation holds the last reference of the first waker.
        drop(first);
        drop(hold);
        // The second poll replaces the waker; the drop of the first one
        // reaps this very operation.
        let second = Counting::new();
        let r = match poll_once(&mut op, &second) {
            Poll::Ready(r) => r,
            Poll::Pending => {
                assert_eq!(second.wakes(), 1);
                match poll_once(&mut op, &second) {
                    Poll::Ready(r) => r,
                    Poll::Pending => panic!("woken and still pending"),
                }
            }
        };
        tx.send(r.map(|d| d.result.ok())).unwrap();
        drop(s);
    });
    let r = rx.recv_timeout(T5).expect("the second poll returned");
    assert_eq!(r.unwrap(), Some(16));
    t.join().unwrap();
}

#[test]
fn dropped_operation_keeps_everything_until_completion() {
    for abandon in [false, true] {
        let s = setup(&caller(), 0);
        let hold = s.m.hold_completions();
        let f = s.dfs.create("/g").unwrap();
        let buf = TestBuf::new(vec![1u8; 8]);
        let c = buf.counts.clone();
        let op = accepted(s.eq.write_at(&f, buf, 0));
        if abandon {
            op.abandon();
        } else {
            drop(op);
        }
        let releases = s.m.calls("dfs_release");
        f.close().unwrap();
        assert_eq!(c.drops(), 0);
        assert_eq!(s.eq.abandoned(), 1);
        assert_eq!(s.m.stats().async_abandoned, 1);
        match s.dfs.close(ZERO) {
            Err(Error::Busy {
                async_in_flight: 1, ..
            }) => {}
            other => panic!("{other:?}"),
        }
        assert_eq!(s.m.calls("dfs_release"), releases);
        drop(hold);
        assert_eq!(s.eq.poll(T5).unwrap(), 1);
        assert_eq!(c.drops(), 1);
        assert_eq!(s.eq.abandoned(), 0);
        assert_eq!(s.m.stats().async_abandoned, 0);
        assert!(until(|| s.m.calls("dfs_release") == releases + 1));
        drop(s.f);
        s.dfs.close(T5).unwrap();
        polls_never_wait(&s.m);
    }
}

#[test]
fn panicking_buffer_drop_does_not_stop_reaping() {
    let s = setup(&caller(), 0);
    let buf = TestBuf::new(vec![1u8; 8]).on_drop(|| panic!("test action: the buffer panics"));
    drop(accepted(s.eq.write_at(&s.f, buf, 0)));
    assert_eq!(s.eq.poll(T5).unwrap(), 1);
    assert_eq!(s.eq.stats().drop_panics, 1);
    reap(accepted(s.eq.write_at(&s.f, vec![1u8; 8], 0)))
        .result
        .unwrap();
    polls_never_wait(&s.m);
}

/// The number of closes that drain the queue.
fn draining(eq: &Eq) -> usize {
    match eq.inner().lock().life {
        super::queue::Life::Draining(n) => n,
        _ => 0,
    }
}

#[test]
fn queue_close_waits_for_operations() {
    let s = setup(&EqOptions::new(), 0);
    let hold = s.m.hold_completions();
    let op = accepted(s.eq.write_at(&s.f, vec![1u8; 8], 0));
    // A submit while the close waits is Closed.
    let t0 = super::tests::still();
    let ctx = testing::context();
    let eq = s.eq.clone();
    let closer = std::thread::spawn(move || {
        testing::adopt(ctx);
        eq.close(Duration::from_secs(1))
    });
    assert!(until(|| draining(&s.eq) == 1));
    let r = refused(s.eq.write_at(&s.f, vec![1u8; 8], 0));
    assert!(matches!(r.error, Error::Closed), "{:?}", r.error);
    testing::set_clock(Some(t0 + Duration::from_secs(2)));
    match closer.join().unwrap() {
        Err(Error::Busy {
            async_in_flight: 1, ..
        }) => {}
        other => panic!("{other:?}"),
    }
    // Accepted again.
    let again = accepted(s.eq.write_at(&s.f, vec![1u8; 8], 8));
    drop(hold);
    s.eq.close(T5).unwrap();
    assert!(op.is_done() && again.is_done());
    assert_eq!(destroys(&s.m), 1);
    let r = refused(s.eq.write_at(&s.f, vec![1u8; 8], 0));
    assert!(matches!(r.error, Error::Closed));

    testing::set_clock(None);

    // Two closes with different deadlines and one held operation.
    let s = setup(&EqOptions::new(), 0);
    let t0 = super::tests::still();
    let hold = s.m.hold_completions();
    let op = accepted(s.eq.write_at(&s.f, vec![1u8; 8], 0));
    let (ea, eb) = (s.eq.clone(), s.eq.clone());
    let (ca, cb) = (testing::context(), testing::context());
    let short = std::thread::spawn(move || {
        testing::adopt(ca);
        ea.close(Duration::from_secs(10))
    });
    let long = std::thread::spawn(move || {
        testing::adopt(cb);
        eb.close(Duration::from_secs(20))
    });
    assert!(until(|| draining(&s.eq) == 2));
    assert!(matches!(
        refused(s.eq.write_at(&s.f, vec![1u8; 8], 0)).error,
        Error::Closed
    ));
    testing::set_clock(Some(t0 + Duration::from_secs(15)));
    assert!(short.join().unwrap().is_err());
    assert_eq!(draining(&s.eq), 1);
    assert!(matches!(
        refused(s.eq.write_at(&s.f, vec![1u8; 8], 0)).error,
        Error::Closed
    ));
    testing::set_clock(Some(t0 + Duration::from_secs(30)));
    assert!(long.join().unwrap().is_err());
    testing::set_clock(None);
    let again = accepted(s.eq.write_at(&s.f, vec![1u8; 8], 8));
    drop(hold);
    s.eq.close(T5).unwrap();
    assert!(op.is_done() && again.is_done());

    // Caller mode: the closer reaps during its drain.
    let s = setup(&caller(), 0);
    let op = accepted(s.eq.write_at(&s.f, vec![1u8; 8], 0));
    let me = std::thread::current().id();
    let threads = Arc::new(Mutex::new(Vec::new()));
    {
        let threads = threads.clone();
        hooks(&s.m).record("PollReturned", move |_| {
            threads.lock().unwrap().push(std::thread::current().id());
        });
    }
    s.eq.close(T5).unwrap();
    assert_eq!(*threads.lock().unwrap(), [me]);
    assert!(op.is_done());
    polls_never_wait(&s.m);
}

#[test]
fn close_waits_for_a_submit_in_progress() {
    let s = setup(&EqOptions::new(), 0);
    let (tx, rx) = signal();
    let (tx2, rx2) = signal();
    hooks(&s.m).set("SubmitReserved", stop_at(tx, rx2));
    let (eq, f) = (s.eq.clone(), s.f.clone());
    let t = std::thread::spawn(move || eq.write_at(&f, vec![1u8; 8], 0).map(|op| op.id()));
    wait(&rx);
    match s.eq.close(Duration::from_millis(30)) {
        Err(Error::Busy {
            async_in_flight: 1, ..
        }) => {}
        other => panic!("{other:?}"),
    }
    assert_eq!(destroys(&s.m), 0);
    tx2.send(()).unwrap();
    t.join().unwrap().unwrap();
    s.eq.close(T5).unwrap();
    assert_eq!(destroys(&s.m), 1);
}

/// The end of the process reads the count of calls and then looks at the
/// queues. A submit that ends between the two is seen in its queue, and one
/// that ends after both was counted.
#[test]
fn end_of_process_sees_a_submit_that_ends_meanwhile() {
    use crate::ending::{look, Seen};
    // The count is one of the process.
    let name = "eq::io_tests::end_of_process_sees_a_submit_that_ends_meanwhile";
    if crate::fork::testing::rerun_alone(name) {
        return;
    }
    let s = setup(&caller(), 0);
    let registry = s.m.registry();
    assert_eq!(look(registry, 0), Seen::Settled);
    let hold = s.m.hold_completions();
    // A submit that ends at `point` of a look, what that look saw, and the
    // operation with the counts of its buffer.
    let submit_until = |point: &'static str| {
        let (tx, rx) = signal();
        let (tx2, rx2) = signal();
        hooks(&s.m).set("SubmitReserved", stop_at(tx, rx2));
        let (eq, f) = (s.eq.clone(), s.f.clone());
        let buf = TestBuf::new(vec![1u8; 8]);
        let counts = Arc::clone(&buf.counts);
        let t = std::thread::spawn(move || accepted(eq.write_at(&f, buf, 0)));
        wait(&rx);
        let op = Arc::new(Mutex::new(None));
        let (op2, mut t) = (Arc::clone(&op), Some(t));
        hooks(&s.m).set(point, move |_| {
            tx2.send(()).unwrap();
            *op2.lock().unwrap() = Some(t.take().unwrap().join().unwrap());
        });
        let seen = look(registry, 0);
        let op = op.lock().unwrap().take().unwrap();
        (seen, op, counts)
    };
    let (seen, op, _) = submit_until("EndLooked");
    assert_eq!(seen, Seen::Busy);
    assert_eq!(look(registry, 0), Seen::Queued);
    hold.release_all();
    reap(op).result.unwrap();
    let (seen, mut op, counts) = submit_until("EndBetweenLooks");
    assert_eq!(seen, Seen::Queued);
    // The thread made for it takes the results in, and nothing of the user
    // runs: no waker, and no destructor of a buffer without an `Op`.
    let (w, w2) = (Counting::new(), Counting::new());
    assert!(poll_once(&mut op, &w).is_pending());
    drop(op);
    let mut alive = accepted(s.eq.write_at(&s.f, vec![2u8; 8], 8));
    assert!(poll_once(&mut alive, &w2).is_pending());
    let mut later = crate::eq::Later::default();
    crate::eq::drive(registry, &mut later);
    assert_eq!(look(registry, 0), Seen::Queued);
    hold.release_all();
    crate::eq::drive(registry, &mut later);
    assert_eq!(look(registry, 0), Seen::Settled);
    assert!(alive.is_done());
    assert_eq!((w.wakes(), w2.wakes(), counts.drops()), (0, 0, 0));
    // That happens when the held threads go on.
    later.run();
    assert_eq!((w.wakes(), w2.wakes(), counts.drops()), (1, 1, 1));
}

/// A queue whose only entries are stuck is not polled, and a poll that was
/// in progress is waited for at the end of the process.
#[test]
fn queue_with_only_stuck_entries_is_not_polled() {
    use crate::ending::Seen;
    for mode in MODES {
        let s = setup(&EqOptions::new().reaper(mode), 0);
        s.m.complete_inline(true);
        let pause = Arc::new(s.m.pause_next("daos_eq_poll"));
        // The operation completes in its submit, beside a poll in progress.
        let (tx, rx) = channel();
        {
            let (eq, pause) = (s.eq.clone(), Arc::clone(&pause));
            hooks(&s.m).set("SubmitTesting", move |_| {
                if mode == Reaper::Caller {
                    let eq = eq.clone();
                    tx.send(std::thread::spawn(move || eq.poll(ZERO))).unwrap();
                }
                assert!(pause.wait_entered(LIMIT));
            });
        }
        s.m.fail_next("daos_event_fini", -1012);
        let op = accepted(s.eq.write_at(&s.f, vec![1u8; 8], 0));
        assert!(op.is_done());
        assert_eq!(s.eq.stats().stuck, 1);
        let registry = s.m.registry();
        assert_eq!(crate::eq::look(registry), Seen::Busy);
        pause.release();
        if mode == Reaper::Caller {
            rx.recv().unwrap().join().unwrap().unwrap();
        }
        assert!(until(|| crate::eq::look(registry) == Seen::Settled));
        let polls = s.m.calls("daos_eq_poll");
        if mode == Reaper::Caller {
            s.eq.poll(Duration::from_millis(30)).unwrap();
        } else {
            std::thread::sleep(Duration::from_millis(30));
        }
        assert_eq!(s.m.calls("daos_eq_poll"), polls);
        // The next operation is polled for as before.
        s.m.complete_inline(false);
        reap(accepted(s.eq.write_at(&s.f, vec![1u8; 8], 0)))
            .result
            .unwrap();
        assert!(s.m.calls("daos_eq_poll") > polls);
        std::mem::forget(op);
    }
}

#[test]
fn mount_and_container_close_with_an_operation() {
    use crate::cont::{Container, ContainerOptions};
    let m = backend();
    let eq = Eq::new_mock(m.clone(), &caller()).unwrap();
    // The mount's own close.
    let dfs = Dfs::connect_mock(m.clone()).unwrap();
    let f = dfs.create("/f").unwrap();
    let hold = m.hold_completions();
    let op = accepted(eq.write_at(&f, vec![1u8; 8], 0));
    match dfs.close(ZERO) {
        Err(Error::Busy {
            async_in_flight: 1, ..
        }) => {}
        other => panic!("{other:?}"),
    }
    hold.release_all();
    reap(op).result.unwrap();
    drop(f);
    dfs.close(T5).unwrap();

    // A container with two mounts, the operation on the second.
    let c = Container::open_mock(m.clone(), &ContainerOptions::new("p", "c")).unwrap();
    let first = c.mount_dfs().unwrap();
    first.retire();
    let second = c.mount_dfs().unwrap();
    assert_ne!(first.generation(), second.generation());
    let f = second.create("/g").unwrap();
    let op = accepted(eq.write_at(&f, vec![1u8; 8], 0));
    let mounts = m.open_mounts();
    match c.close(ZERO) {
        Err(Error::Busy { .. }) => {}
        other => panic!("{other:?}"),
    }
    assert_eq!(m.open_mounts(), mounts);
    drop(hold);
    reap(op).result.unwrap();
    drop(f);
    drop((first, second));
    c.close(T5).unwrap();
    polls_never_wait(&m);
}

#[test]
fn last_handle_dropped_with_operations_in_flight() {
    // Thread mode: the operation completes and the queue is destroyed.
    let s = setup(&EqOptions::new(), 0);
    let hold = s.m.hold_completions();
    let op = accepted(s.eq.write_at(&s.f, vec![1u8; 8], 0));
    let inner = s.eq.inner().clone();
    drop(s.eq);
    assert!(inner.life() != super::queue::Life::Open);
    drop(hold);
    assert!(done(op.wait(T5)).result.is_ok());
    drop(inner);
    assert!(until(|| destroys(&s.m) == 1));

    // Caller mode: the wait completes it.
    let s = setup(&caller(), 0);
    let op = accepted(s.eq.write_at(&s.f, vec![1u8; 8], 0));
    let inner = s.eq.inner().clone();
    drop(s.eq);
    assert!(inner.life() != super::queue::Life::Open);
    drop(inner);
    assert!(done(op.wait(T5)).result.is_ok());
    assert!(until(|| destroys(&s.m) == 1));
}

#[test]
fn queue_statistics_follow_the_operations() {
    let s = setup(&caller().max_in_flight(3), 64);
    let t0 = super::tests::still();
    let hold = s.m.hold_completions();
    let a = accepted(s.eq.read_at(&s.f, vec![0u8; 10], 0));
    testing::set_clock(Some(t0 + Duration::from_secs(2)));
    let b = accepted(s.eq.write_at(&s.f, vec![0u8; 20], 0));
    testing::set_clock(Some(t0 + Duration::from_secs(5)));
    let st = s.eq.stats();
    assert_eq!(st.submitted, 2);
    assert_eq!(st.in_flight, 2);
    assert_eq!(st.in_flight_bytes, 30);
    assert_eq!(st.oldest_in_flight, Some(Duration::from_secs(5)));
    assert_eq!(s.m.stats().async_in_flight, 2);
    drop(b);
    assert_eq!(s.eq.stats().abandoned, 1);
    assert_eq!(s.m.stats().async_abandoned, 1);
    s.m.fail_completion("dfs_read", libc::EIO);
    let c = accepted(s.eq.read_at(&s.f, vec![0u8; 5], 0));
    let full = refused(s.eq.read_at(&s.f, vec![0u8; 5], 0));
    assert!(matches!(full.error, Error::QueueFull { max_in_flight: 3 }));
    let st = s.eq.stats();
    assert_eq!((st.submitted, st.rejected, st.queue_full), (3, 1, 1));
    assert_eq!(st.in_flight_bytes, 35);
    hold.release_all();
    drop(hold);
    assert_eq!(s.eq.poll(T5).unwrap(), 3);
    let st = s.eq.stats();
    assert_eq!(st.completed, 2);
    assert_eq!(st.failed, 1);
    assert_eq!(st.in_flight, 0);
    assert_eq!(st.in_flight_bytes, 0);
    assert_eq!(st.oldest_in_flight, None);
    assert_eq!(st.abandoned, 0);
    assert!(a.is_done() && c.is_done());
    let p = s.m.stats();
    assert_eq!(
        (p.async_in_flight, p.async_abandoned, p.queues_open),
        (0, 0, 1)
    );
    testing::set_clock(None);
    polls_never_wait(&s.m);
}

#[test]
fn operation_types_keep_their_auto_traits() {
    fn send_unpin<T: Send + Unpin>() {}
    send_unpin::<Op<usize, Vec<u8>>>();
    send_unpin::<Done<usize, Vec<u8>>>();
    send_unpin::<Rejected<Vec<u8>>>();
    send_unpin::<super::Timeout<usize, Vec<u8>>>();
    // Not Sync: a second `Op` method on another thread would race the
    // waker slot. Checked by the doc tests of `Op` and `Timeout`.
}

#[test]
fn test_beside_a_blocking_poll_is_counted() {
    let s = setup(&EqOptions::new().poll_slice(Duration::from_secs(10)), 32);
    let hold = s.m.hold_completions();
    // The queue's thread enters its poll and stays there: nothing completes.
    let pause = s.m.pause_next("daos_eq_poll");
    let a = accepted(s.eq.read_at(&s.f, vec![0u8; 16], 0));
    assert!(pause.wait_entered(LIMIT));
    // The first test may have met that poll already.
    let v = s.eq.stats().tests_beside_poll;
    assert!(v <= 1, "{v}");
    let b = accepted(s.eq.read_at(&s.f, vec![0u8; 16], 16));
    assert_eq!(s.eq.stats().tests_beside_poll, v + 1);
    // Each test counts, also a second one beside the same poll.
    let c = accepted(s.eq.read_at(&s.f, vec![0u8; 16], 0));
    assert_eq!(s.eq.stats().tests_beside_poll, v + 2);
    pause.release();
    hold.release_all();
    drop(hold);
    assert_eq!(done(a.wait(T5)).result.unwrap(), 16);
    assert_eq!(done(b.wait(T5)).result.unwrap(), 16);
    assert_eq!(done(c.wait(T5)).result.unwrap(), 16);
}

#[test]
fn poll_that_begins_during_the_test_is_counted() {
    let s = setup(&caller(), 32);
    let hold = s.m.hold_completions();
    let pause = Arc::new(s.m.pause_next("daos_eq_poll"));
    let (tx, rx) = channel();
    {
        let (eq, pause) = (s.eq.clone(), Arc::clone(&pause));
        // Between the first read of the epoch and the test: a poll of
        // another thread begins and waits inside the backend.
        hooks(&s.m).set("SubmitTesting", move |_| {
            let eq = eq.clone();
            tx.send(std::thread::spawn(move || eq.poll(T5))).unwrap();
            assert!(pause.wait_entered(LIMIT));
        });
    }
    let before = s.eq.stats().tests_beside_poll;
    let op = accepted(s.eq.read_at(&s.f, vec![0u8; 16], 0));
    assert_eq!(s.eq.stats().tests_beside_poll, before + 1);
    pause.release();
    hold.release_all();
    drop(hold);
    let t = rx.recv().unwrap();
    assert_eq!(t.join().unwrap().unwrap(), 1);
    assert_eq!(done(op.wait(T5)).result.unwrap(), 16);
}

#[test]
fn tests_without_a_blocking_poll_are_not_counted() {
    let submits = |s: &Setup| {
        for i in 0..100u64 {
            let op = accepted(s.eq.write_at(&s.f, vec![1u8; 8], i * 8));
            assert!(op.is_done());
        }
    };
    // Caller mode, no poll at all.
    let s = setup(&caller(), 0);
    s.m.complete_inline(true);
    submits(&s);
    assert_eq!(s.eq.stats().tests_beside_poll, 0);

    // Caller mode, a poll with a timeout of zero on another thread, inside
    // the backend while the test runs.
    let s = setup(&caller(), 0);
    s.m.complete_inline(true);
    let pause = Arc::new(s.m.pause_next("daos_eq_poll"));
    let (tx, rx) = channel();
    {
        let (eq, pause) = (s.eq.clone(), Arc::clone(&pause));
        hooks(&s.m).set("SubmitTesting", move |_| {
            let eq = eq.clone();
            tx.send(std::thread::spawn(move || eq.poll(ZERO))).unwrap();
            assert!(pause.wait_entered(LIMIT));
        });
    }
    let polls = s.m.calls("daos_eq_poll");
    let op = accepted(s.eq.write_at(&s.f, vec![1u8; 8], 0));
    assert!(op.is_done());
    assert_eq!(s.eq.stats().tests_beside_poll, 0);
    // The end of the process waits for the poll although nothing is in
    // flight.
    assert_eq!(crate::eq::look(s.m.registry()), crate::ending::Seen::Busy);
    pause.release();
    rx.recv().unwrap().join().unwrap().unwrap();
    assert_eq!(
        crate::eq::look(s.m.registry()),
        crate::ending::Seen::Settled
    );
    assert_eq!(s.m.calls("daos_eq_poll"), polls + 1);
    assert_eq!(s.eq.stats().tests_beside_poll, 0);

    // Thread mode, the queue's thread held before each of its polls.
    let s = setup(&EqOptions::new(), 0);
    s.m.complete_inline(true);
    let held = Arc::new(AtomicBool::new(true));
    {
        let held = Arc::clone(&held);
        hooks(&s.m).record("ReaperBeforePoll", move |_| {
            while held.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
        });
    }
    submits(&s);
    assert_eq!(s.m.calls("daos_eq_poll"), 0);
    held.store(false, Ordering::SeqCst);
    assert_eq!(s.eq.stats().tests_beside_poll, 0);
}

#[test]
fn kind_is_not_borrowed_again_while_the_library_has_it() {
    use super::block::Block;
    use super::file::FileRead;
    use super::obj::{
        ArrayReadOp, ArrayWriteOp, FetchSingleOp, KvGetOp, KvPutOp, KvRemoveOp, UpdateSingleOp,
    };
    use std::panic::{catch_unwind, AssertUnwindSafe};

    fn message(r: std::thread::Result<()>) -> String {
        let p = r.expect_err("a reference to the kind of a block in flight was given out");
        p.downcast_ref::<&str>()
            .map(|m| m.to_string())
            .or_else(|| p.downcast_ref::<String>().cloned())
            .unwrap_or_default()
    }

    for mode in MODES {
        // Completions held: a read in flight, its block taken from the table.
        let s = setup(&EqOptions::new().reaper(mode), 64);
        let hold = s.m.hold_completions();
        let r = accepted(s.eq.read_at(&s.f, vec![0u8; 16], 0));
        let b = {
            let g = s.eq.inner().lock();
            assert_eq!(g.table.len(), 1);
            g.table.values().next().unwrap().block.clone()
        };
        let kind = message(catch_unwind(AssertUnwindSafe(|| {
            // SAFETY: the check of the mark comes first and panics here,
            // before any reference to the kind is made.
            let _ = unsafe { Block::<FileRead<Vec<u8>>>::kind(&b) };
        })));
        assert_eq!(kind, "the kind is with the library");
        let parts = message(catch_unwind(AssertUnwindSafe(|| {
            // SAFETY: as above.
            let _ = unsafe { Block::<FileRead<Vec<u8>>>::parts(&b) };
        })));
        assert_eq!(parts, "the kind is with the library");
        drop(b);
        let w = accepted(s.eq.write_at(&s.f, vec![5u8; 8], 64));
        hold.release_all();
        drop(hold);
        let d = done(r.wait(T5));
        assert_eq!(d.result.unwrap(), 16);
        assert_eq!(d.buf, pattern(64, 7)[..16].to_vec());
        done(w.wait(T5)).result.unwrap();

        // Completions held and released from another thread.
        let hold = s.m.hold_completions();
        let r = accepted(s.eq.read_at(&s.f, vec![0u8; 8], 64));
        let w = accepted(s.eq.write_at(&s.f, vec![6u8; 8], 0));
        std::thread::spawn(move || {
            hold.release_all();
            drop(hold);
        })
        .join()
        .unwrap();
        let d = done(r.wait(T5));
        assert_eq!(d.result.unwrap(), 8);
        assert_eq!(d.buf, vec![5u8; 8]);
        done(w.wait(T5)).result.unwrap();

        // Completed inside the native call and published before submit returns.
        s.m.complete_inline(true);
        let r = accepted(s.eq.read_at(&s.f, vec![0u8; 8], 0));
        assert!(r.is_done());
        let w = accepted(s.eq.write_at(&s.f, vec![7u8; 8], 8));
        assert!(w.is_done());
        let d = done(r.wait(ZERO));
        assert_eq!(d.result.unwrap(), 8);
        assert_eq!(d.buf, vec![6u8; 8]);
        done(w.wait(ZERO)).result.unwrap();
        assert_eq!(s.eq.stats().failed, 0);
        assert_eq!(s.eq.in_flight(), 0);

        // The array kinds: held, released from another thread, inline.
        let a = super::obj_tests::asetup(&EqOptions::new().reaper(mode));
        let hold = a.m.hold_completions();
        let w = accepted(a.eq.array_write_at(&a.byte, 0, pattern(8, 2)));
        let b = {
            let g = a.eq.inner().lock();
            g.table.values().next().unwrap().block.clone()
        };
        let kind = message(catch_unwind(AssertUnwindSafe(|| {
            // SAFETY: as above.
            let _ = unsafe { Block::<ArrayWriteOp<Vec<u8>>>::kind(&b) };
        })));
        assert_eq!(kind, "the kind is with the library");
        drop(b);
        let r = accepted(a.eq.array_read_at(&a.cells, 0, vec![0u8; 16]));
        let b = {
            let g = a.eq.inner().lock();
            assert_eq!(g.table.len(), 2);
            g.table
                .values()
                .map(|e| e.block.clone())
                .find(|b| b.as_ptr() != w.block().unwrap().as_ptr())
                .unwrap()
        };
        let parts = message(catch_unwind(AssertUnwindSafe(|| {
            // SAFETY: as above.
            let _ = unsafe { Block::<ArrayReadOp<Vec<u8>>>::parts(&b) };
        })));
        assert_eq!(parts, "the kind is with the library");
        drop(b);
        hold.release_all();
        drop(hold);
        done(w.wait(T5)).result.unwrap();
        assert_eq!(done(r.wait(T5)).result.unwrap().counts(), None);
        let hold = a.m.hold_completions();
        let r = accepted(a.eq.array_read_at(&a.byte, 0, vec![0u8; 8]));
        std::thread::spawn(move || {
            hold.release_all();
            drop(hold);
        })
        .join()
        .unwrap();
        let d = done(r.wait(T5));
        assert_eq!(d.result.unwrap().counts().unwrap().cells_read, 8);
        assert_eq!(d.buf, pattern(8, 2));
        a.m.complete_inline(true);
        let w = accepted(a.eq.array_write_at(&a.cells, 0, vec![3u8; 8]));
        assert!(w.is_done());
        done(w.wait(ZERO)).result.unwrap();
        assert_eq!(a.eq.stats().failed, 0);
        assert_eq!(a.eq.in_flight(), 0);

        // The KV kinds: held, released from another thread, inline.
        let k = super::obj_tests::ksetup(&EqOptions::new().reaper(mode));
        let hold = k.m.hold_completions();
        let p = accepted(k.eq.kv_put(&k.kv, "k", pattern(6, 3)));
        let g = accepted(k.eq.kv_get(&k.kv, "k", vec![0u8; 8]));
        let rm = accepted(k.eq.kv_remove(&k.kv, "j"));
        let blocks: Vec<_> = {
            let t = k.eq.inner().lock();
            assert_eq!(t.table.len(), 3);
            t.table.values().map(|e| e.block.clone()).collect()
        };
        let of =
            |at: std::ptr::NonNull<_>| blocks.iter().find(|b| b.as_ptr() == at).unwrap().clone();
        let pb = of(p.block().unwrap().as_ptr());
        let gb = of(g.block().unwrap().as_ptr());
        let rb = of(rm.block().unwrap().as_ptr());
        drop(blocks);
        let kind = message(catch_unwind(AssertUnwindSafe(|| {
            // SAFETY: as above.
            let _ = unsafe { Block::<KvPutOp<Vec<u8>>>::kind(&pb) };
        })));
        assert_eq!(kind, "the kind is with the library");
        let parts = message(catch_unwind(AssertUnwindSafe(|| {
            // SAFETY: as above.
            let _ = unsafe { Block::<KvGetOp<Vec<u8>>>::parts(&gb) };
        })));
        assert_eq!(parts, "the kind is with the library");
        let kind = message(catch_unwind(AssertUnwindSafe(|| {
            // SAFETY: as above.
            let _ = unsafe { Block::<KvRemoveOp>::kind(&rb) };
        })));
        assert_eq!(kind, "the kind is with the library");
        drop((pb, gb, rb));
        std::thread::spawn(move || {
            hold.release_all();
            drop(hold);
        })
        .join()
        .unwrap();
        done(p.wait(T5)).result.unwrap();
        let d = done(g.wait(T5));
        assert_eq!(d.result.unwrap(), Some(6));
        assert_eq!(&d.buf[..6], &pattern(6, 3)[..]);
        done(rm.wait(T5)).result.unwrap();
        k.m.complete_inline(true);
        let g = accepted(k.eq.kv_get(&k.kv, "k", vec![0u8; 8]));
        assert!(g.is_done());
        assert_eq!(done(g.wait(ZERO)).result.unwrap(), Some(6));
        let rm = accepted(k.eq.kv_remove(&k.kv, "k"));
        assert!(rm.is_done());
        done(rm.wait(ZERO)).result.unwrap();
        assert_eq!(k.eq.stats().failed, 0);
        assert_eq!(k.eq.in_flight(), 0);

        // The single-value kinds: held, released from another thread,
        // inline.
        let v = super::obj_tests::ssetup(&EqOptions::new().reaper(mode));
        let hold = v.m.hold_completions();
        let u = accepted(v.eq.update_single(&v.hashed, b"dk", b"ak", pattern(6, 4)));
        let f = accepted(v.eq.fetch_single(&v.hashed, b"dk", b"ak", vec![0u8; 8]));
        let blocks: Vec<_> = {
            let t = v.eq.inner().lock();
            assert_eq!(t.table.len(), 2);
            t.table.values().map(|e| e.block.clone()).collect()
        };
        let of =
            |at: std::ptr::NonNull<_>| blocks.iter().find(|b| b.as_ptr() == at).unwrap().clone();
        let ub = of(u.block().unwrap().as_ptr());
        let fb = of(f.block().unwrap().as_ptr());
        drop(blocks);
        let kind = message(catch_unwind(AssertUnwindSafe(|| {
            // SAFETY: as above.
            let _ = unsafe { Block::<UpdateSingleOp<Vec<u8>>>::kind(&ub) };
        })));
        assert_eq!(kind, "the kind is with the library");
        let parts = message(catch_unwind(AssertUnwindSafe(|| {
            // SAFETY: as above.
            let _ = unsafe { Block::<FetchSingleOp<Vec<u8>>>::parts(&fb) };
        })));
        assert_eq!(parts, "the kind is with the library");
        let kind = message(catch_unwind(AssertUnwindSafe(|| {
            // SAFETY: as above.
            let _ = unsafe { Block::<FetchSingleOp<Vec<u8>>>::kind(&fb) };
        })));
        assert_eq!(kind, "the kind is with the library");
        drop((ub, fb));
        std::thread::spawn(move || {
            hold.release_all();
            drop(hold);
        })
        .join()
        .unwrap();
        done(u.wait(T5)).result.unwrap();
        let d = done(f.wait(T5));
        assert_eq!(d.result.unwrap(), Some(6));
        assert_eq!(&d.buf[..6], &pattern(6, 4)[..]);
        v.m.complete_inline(true);
        let f = accepted(v.eq.fetch_single(&v.hashed, b"dk", b"ak", Vec::new()));
        assert!(f.is_done());
        assert!(matches!(
            done(f.wait(ZERO)).result,
            Err(Error::BufferTooSmall { needed: 6, .. })
        ));
        let u = accepted(v.eq.update_single(&v.hashed, b"dk", b"ak", vec![9u8; 2]));
        assert!(u.is_done());
        done(u.wait(ZERO)).result.unwrap();
        // The size query alone ended in an error.
        assert_eq!(v.eq.stats().failed, 1);
        assert_eq!(v.eq.in_flight(), 0);
    }
}
