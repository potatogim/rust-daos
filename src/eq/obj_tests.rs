// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Cases of the operations on object handles: the array, key-value and
//! single-value kinds, the lease on the container gate and the closes that
//! the helper thread makes after an operation.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, Weak};
use std::task::Poll;
use std::time::Duration;

use super::buf::{IoBuf, IoBufMut};
use super::io_tests::{
    accepted, counts, done, minus, pattern, polls_never_wait, reap, refused, MODES, T5,
};
use super::testing::{poll_once, Counting, TestBuf};
use super::tests::{backend, caller, hooks, still, stop_at, until};
use super::{Eq, EqOptions, Op, Reaper, Waited};
use crate::array::{Array, ArrayCounts, ArrayRead};
use crate::conn::support::{signal, wait, work_listed, LIMIT, ZERO};
use crate::cont::{Container, ContainerOptions};
use crate::error::Error;
use crate::gate::testing::set_clock;
use crate::gate::Gated;
use crate::kv::Kv;
use crate::mock::MemDfs;
use crate::obj::{u64_key, ClassHints, Object, ObjectClass, ObjectType, OpenMode};
use crate::stats::IoCounts;
use crate::sys::api::Raw;

pub(crate) struct ASetup {
    pub(crate) m: Arc<MemDfs>,
    pub(crate) c: Container,
    /// A byte array: cells of one byte, counters on reads.
    pub(crate) byte: Arc<Array>,
    /// An array of 8-byte cells.
    pub(crate) cells: Arc<Array>,
    pub(crate) eq: Eq,
}

/// An array of `ty` with cells of `cell` bytes in `c`.
pub(crate) fn array(c: &Container, ty: ObjectType, cell: u64) -> Array {
    let oid = c
        .oid_allocator()
        .next(ty, ObjectClass::S1, ClassHints::default())
        .unwrap();
    match ty {
        ObjectType::Array => c.array_create(oid, cell, 64).unwrap(),
        _ => c
            .array_open_with_attr(oid, OpenMode::ReadWrite, cell, 64)
            .unwrap(),
    }
}

/// A backend, a container, a byte array, an array of 8-byte cells and a
/// queue.
pub(crate) fn asetup(options: &EqOptions) -> ASetup {
    let m = backend();
    let c = Container::open_mock(m.clone(), &ContainerOptions::new("p", "c")).unwrap();
    let byte = Arc::new(array(&c, ObjectType::ArrayByte, 1));
    let cells = Arc::new(array(&c, ObjectType::Array, 8));
    let eq = Eq::new_mock(m.clone(), options).unwrap();
    ASetup {
        m,
        c,
        byte,
        cells,
        eq,
    }
}

fn arr_io(m: &MemDfs) -> (IoCounts, IoCounts) {
    let s = m.stats().io;
    (s.array_read, s.array_write)
}

fn daos_code(e: &Error) -> (&'static str, i32) {
    match e {
        Error::Daos { op, code, .. } => (op, code.0),
        other => panic!("{other:?}"),
    }
}

/// The names of the threads that entered `op`, from the call log.
fn threads_of(m: &MemDfs, op: &str) -> Vec<Option<String>> {
    m.log_of(op)
        .into_iter()
        .filter(|l| l.returned.is_none())
        .map(|l| l.thread_name)
        .collect()
}

const HELPER: Option<&str> = Some("daos-helper");

fn all_on_the_helper(m: &MemDfs, op: &str, n: usize) {
    let t = threads_of(m, op);
    assert_eq!(t.len(), n, "{op}: {t:?}");
    assert!(t.iter().all(|t| t.as_deref() == HELPER), "{op}: {t:?}");
}

/// The wait of each operation of `array_io_matches_the_blocking_calls` and
/// `single_value_io_matches_the_blocking_calls`. Nothing holds their
/// completions, but under Miri the reaper of thread mode can take longer
/// than 5 s of real time to run.
#[cfg(not(miri))]
const WAIT: Duration = T5;
#[cfg(miri)]
const WAIT: Duration = Duration::from_secs(30);

/// Wait at most [`WAIT`] for `op` and take its result.
fn wait_done<T: std::fmt::Debug, B>(op: Op<T, B>) -> super::Done<T, B> {
    done(op.wait(WAIT))
}

#[test]
fn array_io_matches_the_blocking_calls() {
    for mode in MODES {
        let s = asetup(&EqOptions::new().reaper(mode));
        // A byte array: a write, a read of what was written, a read past
        // the end.
        done(accepted(s.eq.array_write_at(&s.byte, 0, pattern(100, 3))).wait(WAIT))
            .result
            .unwrap();
        for (index, len) in [(0u64, 100usize), (50, 100), (200, 16)] {
            let d =
                done(accepted(s.eq.array_read_at(&s.byte, index, vec![0xEEu8; len])).wait(WAIT));
            let got = d.result.unwrap();
            let mut b = vec![0xEEu8; len];
            let blocking = s.byte.read_at(None, index, &mut b).unwrap();
            assert_eq!(got, blocking, "{index} {len}");
            assert_eq!(d.buf, b, "{index} {len}");
            assert!(got.counts().is_some());
        }
        let d = done(accepted(s.eq.array_read_at(&s.byte, 50, vec![0u8; 100])).wait(WAIT));
        assert_eq!(
            d.result.unwrap().counts(),
            Some(ArrayCounts {
                cells_read: 50,
                short_read_cells: 50
            })
        );
        // An array of 8-byte cells: four cells at index 2.
        done(accepted(s.eq.array_write_at(&s.cells, 2, pattern(32, 9))).wait(WAIT))
            .result
            .unwrap();
        let d = done(accepted(s.eq.array_read_at(&s.cells, 0, vec![0xEEu8; 48])).wait(WAIT));
        let got = d.result.unwrap();
        let mut b = vec![0xEEu8; 48];
        let blocking = s.cells.read_at(None, 0, &mut b).unwrap();
        assert_eq!(got, blocking);
        assert_eq!(got.counts(), None);
        assert_eq!(d.buf, b);
        assert_eq!(&d.buf[16..48], &pattern(32, 9)[..]);
        assert_eq!(s.eq.stats().failed, 0);
        polls_never_wait(&s.m);
    }
}

#[test]
fn array_argument_rules() {
    let s = asetup(&caller().max_in_flight(1));
    let check = |eq: &Eq| {
        let freed = || eq.inner().freed.load(Ordering::SeqCst);
        let (inits, rejected, freed0) =
            (s.m.calls("daos_event_init"), eq.stats().rejected, freed());
        let r = refused(eq.array_read_at(&s.cells, 0, vec![0u8; 12]));
        assert!(
            matches!(
                r.error,
                Error::InvalidArgument("the buffer length must be a multiple of the cell size")
            ),
            "{:?}",
            r.error
        );
        assert_eq!(r.buf.len(), 12);
        let r = refused(eq.array_write_at(&s.cells, u64::MAX, vec![0u8; 16]));
        assert!(
            matches!(
                r.error,
                Error::InvalidArgument("a range overflows the index range")
            ),
            "{:?}",
            r.error
        );
        assert_eq!(r.buf.len(), 16);
        let r = refused(eq.array_read_at(&s.byte, u64::MAX, vec![0u8; 1]));
        assert!(
            matches!(r.error, Error::InvalidArgument(_)),
            "{:?}",
            r.error
        );
        let r = refused(eq.array_write_at(&s.cells, 1, vec![0u8; 7]));
        assert!(
            matches!(r.error, Error::InvalidArgument(_)),
            "{:?}",
            r.error
        );
        assert_eq!(eq.stats().rejected, rejected + 4);
        assert_eq!(s.m.calls("daos_event_init"), inits);
        assert_eq!(freed(), freed0);
    };
    check(&s.eq);
    let other = Eq::new_mock(s.m.clone(), &caller()).unwrap();
    other.close(T5).unwrap();
    check(&other);

    // Length 0: complete at once, no event and no slot (the one slot is
    // taken).
    let hold = s.m.hold_completions();
    let held = accepted(s.eq.array_write_at(&s.byte, 0, vec![1u8; 4]));
    let inits = s.m.calls("daos_event_init");
    let r = accepted(s.eq.array_read_at(&s.byte, 7, Vec::new()));
    assert!(r.is_done());
    assert_eq!(done(r.wait(ZERO)).result.unwrap(), ArrayRead::empty(true));
    assert_eq!(
        done(accepted(s.eq.array_read_at(&s.byte, 7, Vec::new())).wait(ZERO))
            .result
            .unwrap()
            .counts(),
        Some(ArrayCounts::default())
    );
    let r = accepted(s.eq.array_read_at(&s.cells, 3, Vec::new()));
    assert_eq!(done(r.wait(ZERO)).result.unwrap().counts(), None);
    done(accepted(s.eq.array_write_at(&s.cells, 3, Vec::new())).wait(ZERO))
        .result
        .unwrap();
    assert_eq!(s.m.calls("daos_event_init"), inits);
    assert_eq!(s.eq.in_flight(), 1);
    hold.release_all();
    reap(held).result.unwrap();
    // A closed queue, then a closed container.
    let r = refused(other.array_read_at(&s.byte, 0, Vec::new()));
    assert!(matches!(r.error, Error::Closed), "{:?}", r.error);
    s.c.close(ZERO).unwrap();
    let r = refused(s.eq.array_read_at(&s.byte, 0, Vec::new()));
    assert!(matches!(r.error, Error::Closed), "{:?}", r.error);
    let r = refused(s.eq.array_write_at(&s.cells, 0, Vec::new()));
    assert!(matches!(r.error, Error::Closed), "{:?}", r.error);
    polls_never_wait(&s.m);
}

#[test]
fn array_completion_errors() {
    let s = asetup(&caller());
    s.byte.write_at(None, 0, &pattern(16, 1)).unwrap();
    for op in ["daos_array_read", "daos_array_write"] {
        let failed = s.eq.stats().failed;
        s.m.fail_completion(op, -1005);
        let buf = vec![0u8; 16];
        let p = buf.as_ptr();
        let (e, back) = if op == "daos_array_read" {
            let d = reap(accepted(s.eq.array_read_at(&s.byte, 0, buf)));
            (d.result.unwrap_err(), d.buf)
        } else {
            let d = reap(accepted(s.eq.array_write_at(&s.byte, 0, buf)));
            (d.result.unwrap_err(), d.buf)
        };
        assert_eq!(back.as_ptr(), p);
        s.m.fail_next(op, -1005);
        let mut b = vec![0u8; 16];
        let blocking = if op == "daos_array_read" {
            s.byte.read_at(None, 0, &mut b).map(|_| ()).unwrap_err()
        } else {
            s.byte.write_at(None, 0, &b).unwrap_err()
        };
        assert_eq!(daos_code(&e), daos_code(&blocking));
        assert_eq!(daos_code(&e), (op, 1005));
        assert_eq!(e.class(), blocking.class());
        assert_eq!(e.scope(), blocking.scope());
        assert_eq!(s.eq.stats().failed, failed + 1);
    }
    assert_eq!(
        s.byte
            .read_at(None, 0, &mut [0u8; 16])
            .unwrap()
            .counts()
            .unwrap()
            .cells_read,
        16
    );
    polls_never_wait(&s.m);
}

/// The submit that `f` makes returns while its operation runs, with the
/// event of its block, initialised on the queue of `s`, in the call `name`.
fn carries_the_event<T: std::fmt::Debug, B>(
    m: &MemDfs,
    eq: &Eq,
    name: &str,
    f: impl FnOnce() -> Op<T, B>,
) -> Op<T, B> {
    let (in_flight, queued, launches) = (eq.in_flight(), m.queued_events().0, m.launches().len());
    let op = match f().wait(ZERO) {
        Waited::Pending(op) => op,
        other => panic!("{other:?}"),
    };
    assert_eq!(eq.in_flight(), in_flight + 1);
    assert_eq!(m.queued_events().0, queued + 1);
    let l = m.launches();
    assert_eq!(l.len(), launches + 1);
    let (op_name, ev, queue) = l.last().unwrap().clone();
    assert_eq!(op_name, name);
    assert_ne!(ev, 0);
    assert_eq!(ev, op.block().unwrap().at().ev() as usize);
    assert_eq!(queue, eq.inner().eqh().cookie);
    let init = m.log_of("daos_event_init");
    assert!(init.iter().any(|i| i.cookie == ev as u64), "{init:?}");
    op
}

#[test]
fn array_calls_carry_the_event_of_the_queue() {
    let s = asetup(&caller());
    let hold = s.m.hold_completions();
    let r = carries_the_event(&s.m, &s.eq, "daos_array_read", || {
        accepted(s.eq.array_read_at(&s.byte, 0, vec![0u8; 8]))
    });
    let w = carries_the_event(&s.m, &s.eq, "daos_array_write", || {
        accepted(s.eq.array_write_at(&s.byte, 0, vec![4u8; 8]))
    });
    s.m.fail_completion("daos_array_read", -1005);
    let failing = accepted(s.eq.array_read_at(&s.byte, 0, vec![0u8; 8]));
    hold.release_all();
    reap(r).result.unwrap();
    reap(w).result.unwrap();
    assert_eq!(
        daos_code(&reap(failing).result.unwrap_err()),
        ("daos_array_read", 1005)
    );
}

#[test]
fn array_error_after_partial_transfer() {
    let s = asetup(&caller());
    let old = pattern(8192, 1);
    s.byte.write_at(None, 0, &old).unwrap();
    let (rd0, _) = arr_io(&s.m);
    s.m.fail_after_partial("daos_array_read", 4096, -1005);
    let d = reap(accepted(s.eq.array_read_at(&s.byte, 0, vec![0u8; 8192])));
    assert_eq!(daos_code(&d.result.unwrap_err()), ("daos_array_read", 1005));
    let (rd1, wr1) = arr_io(&s.m);
    assert_eq!(minus(rd1, rd0), counts(1, 1, 8192, 0));
    s.m.fail_after_partial("daos_array_write", 4096, -1005);
    let new = pattern(8192, 2);
    let d = reap(accepted(s.eq.array_write_at(&s.byte, 0, new.clone())));
    assert_eq!(
        daos_code(&d.result.unwrap_err()),
        ("daos_array_write", 1005)
    );
    let (_, wr2) = arr_io(&s.m);
    assert_eq!(minus(wr2, wr1), counts(1, 1, 8192, 0));
    // The backend stores the leading bytes of a partial write.
    let mut b = vec![0u8; 8192];
    s.byte.read_at(None, 0, &mut b).unwrap();
    assert_eq!(&b[..4096], &new[..4096]);
    assert_eq!(&b[4096..], &old[4096..]);
}

#[test]
fn partial_failure_belongs_to_the_next_submitted_call() {
    let s = asetup(&caller());
    let old = pattern(64, 1);
    s.byte.write_at(None, 0, &old).unwrap();
    let hold = s.m.hold_completions();
    // Writes: the first is submitted before the failure is set.
    let (a, b) = (pattern(32, 2), pattern(32, 3));
    let first = accepted(s.eq.array_write_at(&s.byte, 0, a.clone()));
    s.m.fail_after_partial("daos_array_write", 8, -1005);
    let second = accepted(s.eq.array_write_at(&s.byte, 32, b.clone()));
    // Reads, held as well, submitted the same way.
    let r1 = accepted(s.eq.array_read_at(&s.byte, 0, vec![0u8; 16]));
    s.m.fail_after_partial("daos_array_read", 8, -1005);
    let r2 = accepted(s.eq.array_read_at(&s.byte, 0, vec![0u8; 16]));
    hold.release_all();
    reap(first).result.unwrap();
    assert_eq!(
        daos_code(&reap(second).result.unwrap_err()),
        ("daos_array_write", 1005)
    );
    reap(r1).result.unwrap();
    assert_eq!(
        daos_code(&reap(r2).result.unwrap_err()),
        ("daos_array_read", 1005)
    );
    let mut got = vec![0u8; 64];
    s.byte.read_at(None, 0, &mut got).unwrap();
    assert_eq!(&got[..32], &a[..]);
    assert_eq!(&got[32..40], &b[..8]);
    assert_eq!(&got[40..], &old[40..]);
}

#[test]
fn object_operation_keeps_its_container_busy() {
    let s = asetup(&caller());
    let hold = s.m.hold_completions();
    let op = accepted(s.eq.array_write_at(&s.byte, 0, vec![1u8; 8]));
    assert_eq!(s.c.conn.gate().leases(), 1);
    match s.c.close(ZERO) {
        Err(Error::Busy {
            async_in_flight: 1, ..
        }) => {}
        other => panic!("{other:?}"),
    }
    assert_eq!(s.m.calls("daos_cont_close"), 0);
    s.byte.write_at(None, 8, b"ab").unwrap();
    hold.release_all();
    reap(op).result.unwrap();
    assert_eq!(s.c.conn.gate().leases(), 0);
    s.c.close(ZERO).unwrap();
    assert_eq!(s.m.calls("daos_cont_close"), 1);
}

/// One array of its own, an operation held on it, and the array closed.
fn closed_while_held(mode: Reaper, fail: Option<i32>) -> (ASetup, Op<(), Vec<u8>>) {
    let s = asetup(&EqOptions::new().reaper(mode));
    let a = array(&s.c, ObjectType::ArrayByte, 1);
    let hold = s.m.hold_completions();
    let op = accepted(s.eq.array_write_at(&a, 0, vec![1u8; 8]));
    a.close().unwrap();
    assert_eq!(s.m.calls("daos_array_close"), 0);
    if let Some(rc) = fail {
        s.m.fail_next("daos_array_close", rc);
    }
    hold.release_all();
    (s, op)
}

#[test]
fn closed_handle_is_closed_by_the_helper() {
    for mode in MODES {
        let (s, op) = closed_while_held(mode, None);
        done(op.wait(T5)).result.unwrap();
        assert!(until(|| s.m.calls("daos_array_close") == 1));
        assert!(until(|| s.m.stats().deferred_pending == 0));
        all_on_the_helper(&s.m, "daos_array_close", 1);
        assert_eq!(s.m.stats().deferred_release_errors, 0);
        assert_eq!(s.m.open_object_handles(), 2);
    }
}

#[test]
fn failed_deferred_close_is_counted() {
    for mode in MODES {
        // Each case has a backend of its own, so the one failure counts 1;
        // in thread mode the helper may count it before the wait returns.
        let (s, op) = closed_while_held(mode, Some(-1003));
        done(op.wait(T5)).result.unwrap();
        assert!(until(|| s.m.stats().deferred_release_errors == 1));
        assert!(until(|| s.m.stats().deferred_pending == 0));
        assert_eq!(s.m.stats().deferred_release_errors, 1);
        all_on_the_helper(&s.m, "daos_array_close", 1);
    }
}

/// A backend with a container, one array and a queue, where the container
/// and the array are dropped while one write on the array is held.
fn dropped_while_held(options: &EqOptions) -> (Arc<MemDfs>, Eq, Op<(), Vec<u8>>) {
    let m = backend();
    let c = Container::open_mock(m.clone(), &ContainerOptions::new("p", "c")).unwrap();
    let a = array(&c, ObjectType::ArrayByte, 1);
    let eq = Eq::new_mock(m.clone(), options).unwrap();
    let hold = m.hold_completions();
    let op = accepted(eq.array_write_at(&a, 0, vec![2u8; 8]));
    drop(a);
    drop(c);
    assert_eq!(m.calls("daos_array_close"), 0);
    assert_eq!(m.calls("daos_cont_close"), 0);
    hold.release_all();
    (m, eq, op)
}

#[test]
fn last_container_reference_is_closed_by_the_helper() {
    let m = backend();
    let c = Container::open_mock(m.clone(), &ContainerOptions::new("p", "c")).unwrap();
    let a = array(&c, ObjectType::ArrayByte, 1);
    let eq = Eq::new_mock(m.clone(), &caller()).unwrap();
    let weak: Weak<MemDfs> = Arc::downgrade(&m);
    let at = Arc::new(Mutex::new(0usize));
    {
        let at = at.clone();
        hooks(&m).set("AfterObjects", move |_| {
            let m = weak.upgrade().unwrap();
            // The helper ran the object work: this thread now holds the
            // last reference to the container.
            assert!(until(
                || m.calls("daos_array_close") == 1 && m.stats().deferred_pending == 0
            ));
            assert_eq!(m.calls("daos_cont_close"), 0);
            *at.lock().unwrap() += 1;
        });
    }
    let hold = m.hold_completions();
    let op = accepted(eq.array_write_at(&a, 0, vec![2u8; 8]));
    drop(a);
    drop(c);
    hold.release_all();
    done(op.wait(T5)).result.unwrap();
    assert_eq!(*at.lock().unwrap(), 1);
    assert!(until(|| m.calls("daos_cont_close") == 1));
    assert!(until(|| m.stats().deferred_pending == 0));
    all_on_the_helper(&m, "daos_array_close", 1);
    all_on_the_helper(&m, "daos_cont_close", 1);
    assert_eq!(m.open_container_handles(), 0);
}

#[test]
fn container_closes_with_the_object_work() {
    for mode in MODES {
        for _ in 0..100 {
            let (m, _eq, op) = dropped_while_held(&EqOptions::new().reaper(mode));
            done(op.wait(T5)).result.unwrap();
            assert!(until(
                || m.calls("daos_cont_close") == 1 && m.stats().deferred_pending == 0
            ));
            all_on_the_helper(&m, "daos_array_close", 1);
            all_on_the_helper(&m, "daos_cont_close", 1);
            assert_eq!(m.open_container_handles(), 0);
        }
    }
}

#[test]
fn refused_helper_keeps_object_work_listed() {
    let s = asetup(&caller());
    let a = array(&s.c, ObjectType::ArrayByte, 1);
    let hold = s.m.hold_completions();
    let op = accepted(s.eq.array_write_at(&a, 0, vec![1u8; 8]));
    a.close().unwrap();
    s.m.registry().helper_fails.store(1, Ordering::SeqCst);
    hold.release_all();
    reap(op).result.unwrap();
    assert_eq!(work_listed(&s.m), ["object"]);
    assert_eq!(s.m.stats().deferred_pending, 1);
    assert_eq!(s.m.calls("daos_array_close"), 0);
    // The next item asks again and the helper runs both.
    let b = array(&s.c, ObjectType::ArrayByte, 1);
    let hold = s.m.hold_completions();
    let op = accepted(s.eq.array_write_at(&b, 0, vec![1u8; 8]));
    b.close().unwrap();
    hold.release_all();
    reap(op).result.unwrap();
    assert!(until(|| s.m.calls("daos_array_close") == 2));
    assert!(until(|| s.m.stats().deferred_pending == 0));
    all_on_the_helper(&s.m, "daos_array_close", 2);
    assert!(work_listed(&s.m).is_empty());
}

#[test]
fn no_handle_from_a_completion_marks_the_connection() {
    let s = asetup(&caller());
    assert!(!s.c.conn.native.own_suspect());
    s.m.fail_completion("daos_array_write", -1002);
    let d = reap(accepted(s.eq.array_write_at(&s.byte, 0, vec![1u8; 8])));
    assert!(d.result.unwrap_err().is_no_handle());
    assert!(s.c.conn.native.own_suspect());

    let s = asetup(&caller());
    s.m.fail_next("daos_array_write", -1002);
    let r = refused(s.eq.array_write_at(&s.byte, 0, vec![1u8; 8]));
    assert!(r.error.is_no_handle(), "{:?}", r.error);
    assert!(s.c.conn.native.own_suspect());
}

#[test]
fn never_launched_object_call_gives_everything_back() {
    let s = asetup(&caller());
    s.m.fail_next("daos_array_write", -1009);
    let buf = vec![1u8; 8];
    let p = buf.as_ptr();
    let r = refused(s.eq.array_write_at(&s.byte, 0, buf));
    assert_eq!(daos_code(&r.error), ("daos_array_write", 1009));
    assert_eq!(r.buf.as_ptr(), p);
    assert_eq!(s.m.calls("daos_event_init"), s.m.calls("daos_event_fini"));
    assert!(s.eq.inner().lock().table.is_empty());
    assert_eq!(s.c.conn.gate().leases(), 0);
    s.c.close(ZERO).unwrap();
}

#[test]
fn unlaunched_object_event_is_claimed() {
    for mode in MODES {
        let s = asetup(&EqOptions::new().reaper(mode));
        s.m.leave_unlaunched("daos_array_read", -1005);
        let op = accepted(s.eq.array_read_at(&s.byte, 0, vec![0u8; 4]));
        assert!(op.is_done());
        let d = done(op.wait(ZERO));
        assert_eq!(daos_code(&d.result.unwrap_err()), ("daos_array_read", 1005));
        assert_eq!(s.m.calls("daos_event_fini"), 1);
        if mode == Reaper::Caller {
            assert_eq!(s.m.calls("daos_eq_poll"), 0);
        }
    }
}

#[test]
fn array_counters_count_each_operation_once() {
    let s = asetup(&caller());
    s.byte.write_at(None, 0, &pattern(16, 1)).unwrap();
    // Each case through the queue and then blocking: the same figures.
    type Case<'a> = (&'a str, IoCounts, IoCounts, Box<dyn Fn(bool) + 'a>);
    let cases: Vec<Case<'_>> = vec![
        (
            "a write",
            counts(0, 0, 0, 0),
            counts(1, 0, 16, 16),
            Box::new(|queue| {
                if queue {
                    reap(accepted(s.eq.array_write_at(&s.byte, 0, pattern(16, 1))))
                        .result
                        .unwrap();
                } else {
                    s.byte.write_at(None, 0, &pattern(16, 1)).unwrap();
                }
            }),
        ),
        (
            "a short read",
            counts(1, 0, 32, 32),
            counts(0, 0, 0, 0),
            Box::new(|queue| {
                let r = if queue {
                    reap(accepted(s.eq.array_read_at(&s.byte, 0, vec![0u8; 32])))
                        .result
                        .unwrap()
                } else {
                    s.byte.read_at(None, 0, &mut [0u8; 32]).unwrap()
                };
                assert_eq!(r.counts().unwrap().short_read_cells, 16);
            }),
        ),
        (
            "a failed completion",
            counts(1, 1, 32, 0),
            counts(0, 0, 0, 0),
            Box::new(|queue| {
                if queue {
                    s.m.fail_completion("daos_array_read", -1005);
                    reap(accepted(s.eq.array_read_at(&s.byte, 0, vec![0u8; 32])))
                        .result
                        .unwrap_err();
                } else {
                    s.m.fail_next("daos_array_read", -1005);
                    s.byte.read_at(None, 0, &mut [0u8; 32]).unwrap_err();
                }
            }),
        ),
        (
            "a non-zero return",
            counts(0, 0, 0, 0),
            counts(1, 1, 8, 0),
            Box::new(|queue| {
                s.m.fail_next("daos_array_write", -1005);
                if queue {
                    refused(s.eq.array_write_at(&s.byte, 0, vec![0u8; 8]));
                } else {
                    s.byte.write_at(None, 0, &[0u8; 8]).unwrap_err();
                }
            }),
        ),
        (
            "a refused length",
            counts(0, 0, 0, 0),
            counts(0, 0, 0, 0),
            Box::new(|queue| {
                if queue {
                    refused(s.eq.array_read_at(&s.cells, 0, vec![0u8; 12]));
                } else {
                    s.cells.read_at(None, 0, &mut [0u8; 12]).unwrap_err();
                }
            }),
        ),
        (
            "a zero length",
            counts(0, 0, 0, 0),
            counts(0, 0, 0, 0),
            Box::new(|queue| {
                if queue {
                    reap(accepted(s.eq.array_write_at(&s.byte, 3, Vec::new())))
                        .result
                        .unwrap();
                } else {
                    s.byte.write_at(None, 3, &[]).unwrap();
                }
            }),
        ),
    ];
    for (what, read, write, run) in &cases {
        for queue in [true, false] {
            let (rd0, wr0) = arr_io(&s.m);
            run(queue);
            let (rd1, wr1) = arr_io(&s.m);
            assert_eq!(minus(rd1, rd0), *read, "{what} queue={queue}");
            assert_eq!(minus(wr1, wr0), *write, "{what} queue={queue}");
        }
    }
    polls_never_wait(&s.m);
}

/// An array write on another thread, stopped at the test point `at`.
fn stopped_array_submit(
    s: &ASetup,
    at: &'static str,
) -> (
    std::sync::mpsc::SyncSender<()>,
    std::thread::JoinHandle<Op<(), Vec<u8>>>,
) {
    let (tx, rx) = signal();
    let (tx2, rx2) = signal();
    hooks(&s.m).set(at, stop_at(tx, rx2));
    let (eq, a) = (s.eq.clone(), s.byte.clone());
    let t = std::thread::spawn(move || accepted(eq.array_write_at(&a, 0, vec![4u8; 8])));
    wait(&rx);
    (tx2, t)
}

#[test]
fn finalise_orders_of_an_object_operation() {
    // a: a poll pass claims before the submitter's event test.
    let s = asetup(&caller());
    let (go, t) = stopped_array_submit(&s, "SubmitCalled");
    assert_eq!(s.eq.poll(ZERO).unwrap(), 0);
    assert_eq!(s.m.calls("daos_event_fini"), 0);
    go.send(()).unwrap();
    let op = t.join().unwrap();
    assert!(op.is_done());
    assert_eq!(s.m.calls("daos_event_fini"), 1);
    assert_eq!(s.eq.stats().claimed_at_submit, 0);
    reap(op).result.unwrap();

    // b: between the test and the submit bit.
    let s = asetup(&caller());
    let (go, t) = stopped_array_submit(&s, "SubmitTested");
    assert_eq!(s.eq.poll(ZERO).unwrap(), 0);
    assert_eq!(s.m.calls("daos_event_fini"), 0);
    go.send(()).unwrap();
    let op = t.join().unwrap();
    assert!(op.is_done());
    assert_eq!(s.m.calls("daos_event_fini"), 1);
    reap(op).result.unwrap();

    // c: the future was polled once, then a poll pass finalises.
    let s = asetup(&caller());
    let mut op = accepted(s.eq.array_write_at(&s.byte, 0, vec![4u8; 8]));
    let w = Counting::new();
    assert!(poll_once(&mut op, &w).is_pending());
    assert_eq!(s.eq.poll(ZERO).unwrap(), 1);
    assert_eq!(w.wakes(), 1);
    assert!(matches!(poll_once(&mut op, &w), Poll::Ready(Ok(_))));
    assert_eq!(s.m.calls("daos_event_fini"), 1);

    // d: the submitter's test claims; a later poll returns nothing.
    let s = asetup(&caller());
    s.m.complete_inline(true);
    let mut op = accepted(s.eq.array_write_at(&s.byte, 0, vec![4u8; 8]));
    assert_eq!(s.eq.stats().claimed_at_submit, 1);
    assert_eq!(s.eq.poll(ZERO).unwrap(), 0);
    let w = Counting::new();
    assert!(matches!(poll_once(&mut op, &w), Poll::Ready(Ok(_))));
    assert_eq!(w.wakes(), 0);
    assert_eq!(s.m.calls("daos_event_fini"), 1);

    // e: the native call completed the event and has not returned; a poll
    // pass returns the event meanwhile.
    let s = asetup(&caller());
    s.m.complete_inline(true);
    let pause = s.m.pause_next("daos_array_write after launch");
    let (eq, a) = (s.eq.clone(), s.byte.clone());
    let t = std::thread::spawn(move || accepted(eq.array_write_at(&a, 0, vec![4u8; 8])));
    assert!(pause.wait_entered(LIMIT));
    assert_eq!(s.eq.poll(ZERO).unwrap(), 0);
    assert_eq!(s.m.calls("daos_event_fini"), 0);
    assert_eq!(s.c.conn.gate().leases(), 1);
    pause.release();
    let op = t.join().unwrap();
    assert!(op.is_done());
    assert_eq!(s.m.calls("daos_event_fini"), 1);
    assert_eq!(s.c.conn.gate().leases(), 0);
    reap(op).result.unwrap();
    polls_never_wait(&s.m);

    // f: a poll pass claims after the submit bit while the submitter is
    // stopped there; the pass finalises and the submitter does not.
    let s = asetup(&caller());
    let (go, t) = stopped_array_submit(&s, "SubmitBit");
    assert_eq!(s.eq.poll(ZERO).unwrap(), 1);
    assert_eq!(s.m.calls("daos_event_fini"), 1);
    go.send(()).unwrap();
    let op = t.join().unwrap();
    assert!(op.is_done());
    assert_eq!(s.m.calls("daos_event_fini"), 1);
    reap(op).result.unwrap();
}

#[test]
fn close_all_with_an_object_operation_in_flight() {
    let m = backend();
    let c = Container::open_mock(m.clone(), &ContainerOptions::new("p", "c")).unwrap();
    let a = array(&c, ObjectType::ArrayByte, 1);
    let eq = Eq::new_mock(m.clone(), &caller()).unwrap();
    let hold = m.hold_completions();
    let op = accepted(eq.array_write_at(&a, 0, vec![1u8; 8]));
    // The clock stands still, and the deadline passes when an item is
    // looked at a second time: every item was tried once, whatever the
    // speed of the run.
    let base = still();
    {
        let seen = Arc::new(Mutex::new((Vec::new(), false)));
        hooks(&m).record("BeforeItemStart", move |i| {
            let i = *i.downcast_ref::<usize>().unwrap();
            let mut g = seen.lock().unwrap();
            let (looked, moved) = &mut *g;
            if !*moved && looked.contains(&i) {
                *moved = true;
                set_clock(Some(base + Duration::from_secs(3600)));
            }
            looked.push(i);
        });
    }
    let r = m.close_all(T5);
    set_clock(None);
    assert!(r.timed_out, "{r:?}");
    assert_eq!(r.remaining.containers, 1, "{r:?}");
    // The container item ended Busy because of the operation.
    assert!(
        matches!(
            r.first_error,
            Some(Error::Busy {
                async_in_flight: 1,
                ..
            })
        ),
        "{r:?}"
    );
    match c.close(ZERO) {
        Err(Error::Busy {
            async_in_flight: 1, ..
        }) => {}
        other => panic!("{other:?}"),
    }
    assert!(!c.is_closed());
    assert_eq!(m.calls("daos_cont_close"), 0);
    hold.release_all();
    reap(op).result.unwrap();
    let r = m.close_all(T5);
    assert!(r.first_error.is_none(), "{r:?}");
    assert!(c.is_closed());
    assert_eq!(m.calls("daos_cont_close"), 1);
    drop((a, c, eq));

    // The handle and the container are dropped while an operation is held
    // and the helper cannot start. The listed object item keeps the
    // container alive, so the first pass of `close_all` closes the array
    // handle and then the container; its work step then takes the one
    // remaining item.
    let m = backend();
    let c = Container::open_mock(m.clone(), &ContainerOptions::new("p", "c")).unwrap();
    let a = array(&c, ObjectType::ArrayByte, 1);
    let eq = Eq::new_mock(m.clone(), &caller()).unwrap();
    let hold = m.hold_completions();
    let op = accepted(eq.array_write_at(&a, 0, vec![1u8; 8]));
    drop(a);
    drop(c);
    m.registry().helper_fails.store(1, Ordering::SeqCst);
    hold.release_all();
    reap(op).result.unwrap();
    assert_eq!(work_listed(&m), ["object"]);
    assert_eq!(m.stats().deferred_pending, 1);
    assert_eq!(m.calls("daos_array_close"), 0);
    assert_eq!(m.calls("daos_cont_close"), 0);
    // At each taken work item: the closes of the handle and the container
    // so far.
    let taken = Arc::new(Mutex::new(Vec::new()));
    {
        let taken = taken.clone();
        let weak = Arc::downgrade(&m);
        hooks(&m).record("WorkTaken", move |_| {
            let m = weak.upgrade().unwrap();
            let closes = (m.calls("daos_array_close"), m.calls("daos_cont_close"));
            taken.lock().unwrap().push(closes);
        });
    }
    let r = m.close_all(T5);
    assert!(r.first_error.is_none(), "{r:?}");
    assert!(!r.timed_out, "{r:?}");
    assert_eq!(*taken.lock().unwrap(), [(1, 1)]);
    assert!(work_listed(&m).is_empty());
    assert_eq!(m.stats().deferred_pending, 0);
    assert_eq!(m.calls("daos_array_close"), 1);
    assert_eq!(m.calls("daos_cont_close"), 1);
    assert_eq!(m.open_container_handles(), 0);
}

// -- Key-value kinds ---------------------------------------------------------

pub(crate) struct KSetup {
    pub(crate) m: Arc<MemDfs>,
    pub(crate) c: Container,
    pub(crate) kv: Arc<Kv>,
    pub(crate) eq: Eq,
}

/// A KV object of `c`.
fn kv_of(c: &Container) -> Kv {
    let oid = c
        .oid_allocator()
        .next(ObjectType::KvHashed, ObjectClass::S1, ClassHints::default())
        .unwrap();
    c.kv(oid, OpenMode::ReadWrite).unwrap()
}

/// A backend, a container, a KV object and a queue.
pub(crate) fn ksetup(options: &EqOptions) -> KSetup {
    let m = backend();
    let c = Container::open_mock(m.clone(), &ContainerOptions::new("p", "c")).unwrap();
    let kv = Arc::new(kv_of(&c));
    let eq = Eq::new_mock(m.clone(), options).unwrap();
    KSetup { m, c, kv, eq }
}

/// An empty destination whose pointer method must not be called.
struct NoPointer;

// SAFETY: length 0; the pointer methods panic.
unsafe impl IoBuf for NoPointer {
    fn stable_ptr(&self) -> *const u8 {
        panic!("stable_ptr of an empty destination")
    }
    fn len(&self) -> usize {
        0
    }
}

// SAFETY: as above.
unsafe impl IoBufMut for NoPointer {
    fn stable_mut_ptr(&mut self) -> *mut u8 {
        panic!("stable_mut_ptr of an empty destination")
    }
}

const KV_OPS: [&str; 3] = ["daos_kv_get", "daos_kv_put", "daos_kv_remove"];

/// The result of each KV kind through the queue, after `prepare`, with a
/// destination of 8 bytes for the get; the buffer of the get and the put
/// comes back with it.
fn kv_each(s: &KSetup, op: &str) -> crate::error::Result<()> {
    match op {
        "daos_kv_get" => {
            let d = reap(accepted(s.eq.kv_get(&s.kv, "k", vec![0u8; 8])));
            assert_eq!(d.buf.len(), 8);
            d.result.map(|_| ())
        }
        "daos_kv_put" => {
            let d = reap(accepted(s.eq.kv_put(&s.kv, "k", vec![1u8; 4])));
            assert_eq!(d.buf, vec![1u8; 4]);
            d.result
        }
        _ => reap(accepted(s.eq.kv_remove(&s.kv, "k"))).result,
    }
}

/// The same call, blocking.
fn kv_blocking(s: &KSetup, op: &str) -> crate::error::Result<()> {
    match op {
        "daos_kv_get" => s.kv.get_into(None, "k", &mut [0u8; 8]).map(|_| ()),
        "daos_kv_put" => s.kv.put(None, "k", &[1u8; 4]),
        _ => s.kv.remove(None, "k"),
    }
}

#[test]
fn kv_get_matches_the_blocking_call() {
    let too_small = |needed| -> crate::error::Result<Option<usize>> {
        Err(Error::BufferTooSmall {
            op: "daos_kv_get",
            needed,
        })
    };
    for mode in MODES {
        let s = ksetup(&EqOptions::new().reaper(mode));
        let value = pattern(8, 4);
        s.kv.put(None, "k", &value).unwrap();
        // Key, length of the destination, the expected result.
        let table = [
            ("missing", 16, Ok(None)),
            ("k", 16, Ok(Some(8))),
            ("k", 8, Ok(Some(8))),
            ("k", 4, too_small(8)),
            ("k", 0, too_small(8)),
            ("missing", 0, Ok(None)),
        ];
        for (key, cap, want) in table {
            let d = done(accepted(s.eq.kv_get(&s.kv, key, vec![0xEEu8; cap])).wait(T5));
            let mut b = vec![0xEEu8; cap];
            let blocking = s.kv.get_into(None, key, &mut b);
            let (got, twin) = (format!("{:?}", d.result), format!("{blocking:?}"));
            assert_eq!(got, format!("{want:?}"), "{key} {cap}");
            assert_eq!(got, twin, "{key} {cap}");
            assert_eq!(d.buf, b, "{key} {cap}");
            if want.as_ref().is_ok_and(|w| w.is_some()) {
                assert_eq!(&d.buf[..8], &value[..]);
            }
        }
        // An empty destination asks for the size without a pointer call.
        for (key, want) in [("k", too_small(8)), ("missing", Ok(None))] {
            let d = done(accepted(s.eq.kv_get(&s.kv, key, NoPointer)).wait(T5));
            assert_eq!(format!("{:?}", d.result), format!("{want:?}"), "{key}");
        }
        polls_never_wait(&s.m);
    }
}

#[test]
fn kv_get_mapping_covers_every_answer_of_the_library() {
    use crate::kv::get_result;
    let s = ksetup(&caller());
    let n = &s.c.conn.native;
    let too_small = |needed| Error::BufferTooSmall {
        op: "daos_kv_get",
        needed,
    };
    let show = |r: crate::error::Result<Option<usize>>| format!("{r:?}");
    // 0 with a size above the destination: what DAOS may answer, which the
    // test backends never do (they return DER_REC2BIG).
    assert_eq!(show(get_result(n, 0, 9, Some(4))), show(Err(too_small(9))));
    assert_eq!(
        show(get_result(n, -2013, 9, Some(4))),
        show(Err(too_small(9)))
    );
    assert_eq!(
        show(get_result(n, -2013, 3, Some(4))),
        show(Err(too_small(0)))
    );
    assert_eq!(show(get_result(n, 0, 4, Some(4))), show(Ok(Some(4))));
    assert_eq!(show(get_result(n, 0, 0, Some(4))), show(Ok(None)));
    // A size query.
    assert_eq!(show(get_result(n, 0, 0, None)), show(Ok(None)));
    assert_eq!(show(get_result(n, 0, 7, None)), show(Err(too_small(7))));
    assert_eq!(
        daos_code(&get_result(n, -1005, 0, None).unwrap_err()),
        ("daos_kv_get", 1005)
    );
    assert!(!n.own_suspect());
    assert!(get_result(n, -1002, 0, Some(4)).unwrap_err().is_no_handle());
    assert!(n.own_suspect());
}

#[test]
fn kv_put_and_remove_match_the_blocking_calls() {
    let s = ksetup(&caller().max_in_flight(1));
    reap(accepted(s.eq.kv_put(&s.kv, "a", pattern(5, 1))))
        .result
        .unwrap();
    assert_eq!(s.kv.get(None, "a").unwrap(), Some(pattern(5, 1)));
    // An overwrite with a shorter value.
    reap(accepted(s.eq.kv_put(&s.kv, "a", pattern(3, 2))))
        .result
        .unwrap();
    assert_eq!(s.kv.get(None, "a").unwrap(), Some(pattern(3, 2)));
    reap(accepted(s.eq.kv_remove(&s.kv, "a"))).result.unwrap();
    assert_eq!(s.kv.get(None, "a").unwrap(), None);
    // A remove of a missing key gives what the blocking remove gives.
    let queued = reap(accepted(s.eq.kv_remove(&s.kv, "a"))).result;
    let blocking = s.kv.remove(None, "a");
    assert_eq!(format!("{queued:?}"), format!("{blocking:?}"));
    assert!(queued.is_ok());
    // A remove takes the one slot and no bytes.
    let hold = s.m.hold_completions();
    let op = accepted(s.eq.kv_remove(&s.kv, "b"));
    assert_eq!(s.eq.in_flight(), 1);
    assert_eq!(s.eq.stats().in_flight_bytes, 0);
    let r = refused(s.eq.kv_remove(&s.kv, "c"));
    assert!(
        matches!(r.error, Error::QueueFull { max_in_flight: 1 }),
        "{:?}",
        r.error
    );
    hold.release_all();
    reap(op).result.unwrap();
    assert_eq!(s.eq.stats().failed, 0);
}

#[test]
fn kv_operations_leave_the_io_counters_alone() {
    let s = ksetup(&caller());
    let before = s.m.stats().io;
    reap(accepted(s.eq.kv_put(&s.kv, "k", pattern(6, 1))))
        .result
        .unwrap();
    reap(accepted(s.eq.kv_get(&s.kv, "k", vec![0u8; 6])))
        .result
        .unwrap();
    reap(accepted(s.eq.kv_get(&s.kv, "k", Vec::new())))
        .result
        .unwrap_err();
    reap(accepted(s.eq.kv_remove(&s.kv, "k"))).result.unwrap();
    s.m.fail_completion("daos_kv_remove", -1005);
    reap(accepted(s.eq.kv_remove(&s.kv, "k")))
        .result
        .unwrap_err();
    s.m.fail_next("daos_kv_remove", -1005);
    refused(s.eq.kv_remove(&s.kv, "k"));
    let after = s.m.stats().io;
    assert_eq!(
        (after.file_read, after.file_write),
        (before.file_read, before.file_write)
    );
    assert_eq!(
        (after.array_read, after.array_write),
        (before.array_read, before.array_write)
    );
}

#[test]
fn kv_argument_rules() {
    let s = ksetup(&caller());
    let other = Eq::new_mock(s.m.clone(), &caller()).unwrap();
    other.close(T5).unwrap();
    for eq in [&s.eq, &other] {
        let natives = || KV_OPS.map(|op| s.m.calls(op));
        let (inits, queued, rejected, calls) = (
            s.m.calls("daos_event_init"),
            s.m.queued_events(),
            eq.stats().rejected,
            natives(),
        );
        let text = |e: &Error| match e {
            Error::InvalidArgument(t) => *t,
            other => panic!("{other:?}"),
        };
        for (key, want) in [
            ("", "keys must not be empty"),
            ("a\0b", "keys must not contain NUL"),
        ] {
            let before = eq.stats().rejected;
            let r = refused(eq.kv_get(&s.kv, key, vec![0u8; 4]));
            assert_eq!(text(&r.error), want);
            assert_eq!(r.buf.len(), 4);
            assert_eq!(eq.stats().rejected, before + 1, "kv_get {key:?}");
            let r = refused(eq.kv_put(&s.kv, key, vec![1u8; 3]));
            assert_eq!(text(&r.error), want);
            assert_eq!(r.buf.len(), 3);
            assert_eq!(eq.stats().rejected, before + 2, "kv_put {key:?}");
            let r = refused(eq.kv_remove(&s.kv, key));
            assert_eq!(text(&r.error), want);
            assert_eq!(eq.stats().rejected, before + 3, "kv_remove {key:?}");
            // The blocking calls refuse with the same text.
            assert_eq!(text(&s.kv.remove(None, key).unwrap_err()), want);
        }
        let before = eq.stats().rejected;
        let r = refused(eq.kv_put(&s.kv, "k", Vec::new()));
        assert_eq!(eq.stats().rejected, before + 1, "kv_put of an empty value");
        assert_eq!(text(&r.error), text(&s.kv.put(None, "k", &[]).unwrap_err()));
        assert_eq!(eq.stats().rejected, rejected + 7);
        assert_eq!(s.m.calls("daos_event_init"), inits);
        assert_eq!(s.m.queued_events(), queued);
        assert_eq!(natives(), calls);
    }
    // A closed queue with good arguments.
    let r = refused(other.kv_remove(&s.kv, "k"));
    assert!(matches!(r.error, Error::Closed), "{:?}", r.error);
}

#[test]
fn kv_completion_errors() {
    let s = ksetup(&caller());
    s.kv.put(None, "k", &pattern(8, 1)).unwrap();
    for op in KV_OPS {
        let failed = s.eq.stats().failed;
        s.m.fail_completion(op, -1005);
        let e = kv_each(&s, op).unwrap_err();
        s.m.fail_next(op, -1005);
        let blocking = kv_blocking(&s, op).unwrap_err();
        assert_eq!(daos_code(&e), (op, 1005));
        assert_eq!(daos_code(&e), daos_code(&blocking));
        assert_eq!(e.class(), blocking.class());
        assert_eq!(e.scope(), blocking.scope());
        assert_eq!(s.eq.stats().failed, failed + 1, "{op}");
        // A call the library never launched with the error on its event.
        s.m.leave_unlaunched(op, -1005);
        assert_eq!(daos_code(&kv_each(&s, op).unwrap_err()), (op, 1005));
    }
    // DER_REC2BIG on a read with a buffer.
    s.m.fail_completion("daos_kv_get", -2013);
    let d = reap(accepted(s.eq.kv_get(&s.kv, "k", vec![0u8; 4])));
    s.m.fail_next("daos_kv_get", -2013);
    let blocking = s.kv.get_into(None, "k", &mut [0u8; 4]);
    assert!(
        matches!(
            d.result,
            Err(Error::BufferTooSmall {
                op: "daos_kv_get",
                ..
            })
        ),
        "{:?}",
        d.result
    );
    assert_eq!(format!("{:?}", d.result), format!("{blocking:?}"));
    assert_eq!(d.buf.len(), 4);
    polls_never_wait(&s.m);
}

#[test]
fn kv_calls_carry_the_event_of_the_queue() {
    let s = ksetup(&caller());
    s.kv.put(None, "k", &pattern(4, 1)).unwrap();
    let hold = s.m.hold_completions();
    let g = carries_the_event(&s.m, &s.eq, "daos_kv_get", || {
        accepted(s.eq.kv_get(&s.kv, "k", vec![0u8; 8]))
    });
    let q = carries_the_event(&s.m, &s.eq, "daos_kv_get", || {
        accepted(s.eq.kv_get(&s.kv, "k", Vec::new()))
    });
    let p = carries_the_event(&s.m, &s.eq, "daos_kv_put", || {
        accepted(s.eq.kv_put(&s.kv, "j", vec![2u8; 3]))
    });
    let r = carries_the_event(&s.m, &s.eq, "daos_kv_remove", || {
        accepted(s.eq.kv_remove(&s.kv, "j"))
    });
    s.m.fail_completion("daos_kv_remove", -1005);
    let failing = accepted(s.eq.kv_remove(&s.kv, "j"));
    hold.release_all();
    assert_eq!(reap(g).result.unwrap(), Some(4));
    assert!(matches!(
        reap(q).result,
        Err(Error::BufferTooSmall { needed: 4, .. })
    ));
    reap(p).result.unwrap();
    reap(r).result.unwrap();
    assert_eq!(
        daos_code(&reap(failing).result.unwrap_err()),
        ("daos_kv_remove", 1005)
    );
}

#[test]
fn kv_failure_belongs_to_the_next_submitted_call() {
    for op in KV_OPS {
        let s = ksetup(&caller());
        s.kv.put(None, "k", &pattern(4, 1)).unwrap();
        let hold = s.m.hold_completions();
        // The first is submitted before the failure is set.
        if op == "daos_kv_get" {
            let first = accepted(s.eq.kv_get(&s.kv, "k", vec![0u8; 8]));
            s.m.fail_completion(op, -1005);
            let second = accepted(s.eq.kv_get(&s.kv, "k", vec![0u8; 8]));
            hold.release_all();
            assert_eq!(reap(first).result.unwrap(), Some(4));
            assert_eq!(daos_code(&reap(second).result.unwrap_err()), (op, 1005));
        } else if op == "daos_kv_put" {
            let first = accepted(s.eq.kv_put(&s.kv, "a", vec![3u8; 2]));
            s.m.fail_completion(op, -1005);
            let second = accepted(s.eq.kv_put(&s.kv, "b", vec![3u8; 2]));
            hold.release_all();
            reap(first).result.unwrap();
            assert_eq!(daos_code(&reap(second).result.unwrap_err()), (op, 1005));
            assert_eq!(s.kv.get(None, "a").unwrap(), Some(vec![3u8; 2]));
            assert_eq!(s.kv.get(None, "b").unwrap(), None);
        } else {
            let first = accepted(s.eq.kv_remove(&s.kv, "k"));
            s.m.fail_completion(op, -1005);
            let second = accepted(s.eq.kv_remove(&s.kv, "k"));
            hold.release_all();
            reap(first).result.unwrap();
            assert_eq!(daos_code(&reap(second).result.unwrap_err()), (op, 1005));
            assert_eq!(s.kv.get(None, "k").unwrap(), None);
        }
    }
}

#[test]
fn kv_no_handle_marks_the_connection() {
    for op in KV_OPS {
        let s = ksetup(&caller());
        s.m.fail_completion(op, -1002);
        assert!(kv_each(&s, op).unwrap_err().is_no_handle());
        assert!(s.c.conn.native.own_suspect(), "{op}: completion");

        let s = ksetup(&caller());
        s.m.fail_next(op, -1002);
        let e = match op {
            "daos_kv_get" => refused(s.eq.kv_get(&s.kv, "k", vec![0u8; 8])).error,
            "daos_kv_put" => refused(s.eq.kv_put(&s.kv, "k", vec![1u8; 4])).error,
            _ => refused(s.eq.kv_remove(&s.kv, "k")).error,
        };
        assert!(e.is_no_handle(), "{e:?}");
        assert!(s.c.conn.native.own_suspect(), "{op}: refused call");
    }
}

#[test]
fn kv_never_launched_gives_everything_back() {
    for op in KV_OPS {
        let s = ksetup(&caller());
        s.m.fail_next(op, -1009);
        let e = match op {
            "daos_kv_get" => {
                let buf = vec![0u8; 8];
                let p = buf.as_ptr();
                let r = refused(s.eq.kv_get(&s.kv, "k", buf));
                assert_eq!(r.buf.as_ptr(), p);
                r.error
            }
            "daos_kv_put" => {
                let buf = vec![1u8; 4];
                let p = buf.as_ptr();
                let r = refused(s.eq.kv_put(&s.kv, "k", buf));
                assert_eq!(r.buf.as_ptr(), p);
                r.error
            }
            _ => refused(s.eq.kv_remove(&s.kv, "k")).error,
        };
        assert_eq!(daos_code(&e), (op, 1009));
        assert_eq!(s.m.calls("daos_event_init"), s.m.calls("daos_event_fini"));
        assert!(s.eq.inner().lock().table.is_empty());
        assert_eq!(s.c.conn.gate().leases(), 0);
        s.c.close(ZERO).unwrap();
    }
}

#[test]
fn closed_kv_handle_is_closed_by_the_helper() {
    for mode in MODES {
        let s = ksetup(&EqOptions::new().reaper(mode));
        let kv = kv_of(&s.c);
        let hold = s.m.hold_completions();
        let op = accepted(s.eq.kv_put(&kv, "k", vec![1u8; 4]));
        kv.close().unwrap();
        assert_eq!(s.m.calls("daos_kv_close"), 0);
        hold.release_all();
        done(op.wait(T5)).result.unwrap();
        assert!(until(|| s.m.calls("daos_kv_close") == 1));
        assert!(until(|| s.m.stats().deferred_pending == 0));
        all_on_the_helper(&s.m, "daos_kv_close", 1);
        assert_eq!(s.m.stats().deferred_release_errors, 0);
    }
}

/// A get submitted from a function that returns: the key string of the
/// caller is gone before the operation runs.
fn get_with_a_key_of_its_own(s: &KSetup, key: String) -> Op<Option<usize>, Vec<u8>> {
    let op = accepted(s.eq.kv_get(&s.kv, &key, vec![0u8; 8]));
    drop(key);
    op
}

#[test]
fn kv_key_outlives_the_submit() {
    let s = ksetup(&caller());
    s.kv.put(None, "alpha", &pattern(3, 1)).unwrap();
    s.kv.put(None, "beta", &pattern(5, 2)).unwrap();
    let hold = s.m.hold_completions();
    let op = get_with_a_key_of_its_own(&s, String::from("beta"));
    // Memory the key used may be taken by another string now.
    let other = String::from("alpha");
    hold.release_all();
    let d = reap(op);
    assert_eq!(d.result.unwrap(), Some(5));
    assert_eq!(&d.buf[..5], &pattern(5, 2)[..]);
    drop(other);
}

#[test]
fn kv_submit_and_completion_without_a_common_lock() {
    let s = ksetup(&caller());
    s.kv.put(None, "k", &pattern(6, 3)).unwrap();
    let outside = s.m.complete_outside();
    for _ in 0..20 {
        let d = reap(accepted(s.eq.kv_get(&s.kv, "k", vec![0u8; 8])));
        assert_eq!(d.result.unwrap(), Some(6));
        assert_eq!(&d.buf[..6], &pattern(6, 3)[..]);
    }
    drop(outside);
    assert_eq!(s.eq.stats().failed, 0);
}

#[test]
fn kv_buffer_methods_are_called_once() {
    let s = ksetup(&caller());
    s.kv.put(None, "k", &pattern(4, 1)).unwrap();
    let b = TestBuf::new(vec![0u8; 8]);
    let c = b.counts.clone();
    let d = reap(accepted(s.eq.kv_get(&s.kv, "k", b)));
    assert_eq!(d.result.unwrap(), Some(4));
    assert_eq!(c.get(), (1, 1, 0));
    let b = TestBuf::new(Vec::new());
    let c = b.counts.clone();
    reap(accepted(s.eq.kv_get(&s.kv, "k", b)))
        .result
        .unwrap_err();
    assert_eq!(c.get(), (1, 0, 0));
}

// -- Single-value kinds ------------------------------------------------------

pub(crate) struct SSetup {
    pub(crate) m: Arc<MemDfs>,
    pub(crate) c: Container,
    /// Hashed keys.
    pub(crate) hashed: Arc<Object>,
    /// Integer dkeys.
    pub(crate) int: Arc<Object>,
    pub(crate) eq: Eq,
}

/// An object of `ty` in `c`.
fn object_of(c: &Container, ty: ObjectType) -> Object {
    let oid = c
        .oid_allocator()
        .next(ty, ObjectClass::S1, ClassHints::default())
        .unwrap();
    c.object(oid, OpenMode::ReadWrite).unwrap()
}

/// A backend, a container, a `MultiHashed` and a `DkeyUint64` object and a
/// queue.
pub(crate) fn ssetup(options: &EqOptions) -> SSetup {
    let m = backend();
    let c = Container::open_mock(m.clone(), &ContainerOptions::new("p", "c")).unwrap();
    let hashed = Arc::new(object_of(&c, ObjectType::MultiHashed));
    let int = Arc::new(object_of(&c, ObjectType::DkeyUint64));
    let eq = Eq::new_mock(m.clone(), options).unwrap();
    SSetup {
        m,
        c,
        hashed,
        int,
        eq,
    }
}

/// The dkey of the tests on `o`: 8 bytes when its dkeys are integers.
fn dk(o: &Object) -> Vec<u8> {
    if o.key_types().0 {
        u64_key(7).to_vec()
    } else {
        b"dk".to_vec()
    }
}

const SINGLE_OPS: [&str; 2] = ["daos_obj_fetch", "daos_obj_update"];

/// The result of each single-value kind through the queue on the hashed
/// object, with a destination of 8 bytes for the fetch; the buffer comes
/// back with it.
fn single_each(s: &SSetup, op: &str) -> crate::error::Result<()> {
    if op == "daos_obj_fetch" {
        let d = reap(accepted(s.eq.fetch_single(
            &s.hashed,
            b"dk",
            b"ak",
            vec![0u8; 8],
        )));
        assert_eq!(d.buf.len(), 8);
        d.result.map(|_| ())
    } else {
        let d = reap(accepted(s.eq.update_single(
            &s.hashed,
            b"dk",
            b"ak",
            vec![1u8; 4],
        )));
        assert_eq!(d.buf, vec![1u8; 4]);
        d.result
    }
}

/// The same call, blocking.
fn single_blocking(s: &SSetup, op: &str) -> crate::error::Result<()> {
    if op == "daos_obj_fetch" {
        s.hashed
            .get_single(None, b"dk", b"ak", &mut [0u8; 8])
            .map(|_| ())
    } else {
        s.hashed.put_single(None, b"dk", b"ak", &[1u8; 4])
    }
}

fn too_small(needed: u64) -> crate::error::Result<Option<usize>> {
    Err(Error::BufferTooSmall {
        op: "daos_obj_fetch",
        needed,
    })
}

#[test]
fn single_value_io_matches_the_blocking_calls() {
    for mode in MODES {
        let s = ssetup(&EqOptions::new().reaper(mode));
        // Each object gets values of its own seeds.
        for (o, seed) in [(&s.hashed, 10u8), (&s.int, 20)] {
            let d = dk(o);
            let value = pattern(8, seed);
            let r = wait_done(accepted(s.eq.update_single(o, &d, b"ak", value.clone())));
            r.result.unwrap();
            assert_eq!(r.buf, value);
            assert_eq!(
                o.get_single_vec(None, &d, b"ak").unwrap(),
                Some(value.clone())
            );
            // Akey, length of the destination, the expected result.
            let table = [
                (&b"missing"[..], 16, Ok(None)),
                (b"ak", 16, Ok(Some(8))),
                (b"ak", 8, Ok(Some(8))),
                (b"ak", 4, too_small(8)),
                (b"ak", 0, too_small(8)),
                (b"missing", 0, Ok(None)),
            ];
            for (akey, cap, want) in table {
                let r = s.eq.fetch_single(o, &d, akey, vec![0xEEu8; cap]);
                let got = done(accepted(r).wait(WAIT));
                let mut b = vec![0xEEu8; cap];
                let blocking = o.get_single(None, &d, akey, &mut b);
                let (g, twin) = (format!("{:?}", got.result), format!("{blocking:?}"));
                assert_eq!(g, format!("{want:?}"), "{akey:?} {cap}");
                assert_eq!(g, twin, "{akey:?} {cap}");
                assert_eq!(got.buf, b, "{akey:?} {cap}");
                if want.as_ref().is_ok_and(|w| w.is_some()) {
                    assert_eq!(&got.buf[..8], &value[..]);
                }
            }
            // An overwrite with a shorter value, through the queue and
            // blocking: the same stored value and the same result.
            let short = pattern(3, seed + 1);
            let q = wait_done(accepted(s.eq.update_single(o, &d, b"ak", short.clone())));
            q.result.unwrap();
            assert_eq!(
                o.get_single_vec(None, &d, b"ak").unwrap(),
                Some(short.clone())
            );
            let blocking = o.put_single(None, &d, b"other", &short);
            assert!(blocking.is_ok());
            let other = pattern(5, seed + 2);
            let q = wait_done(accepted(s.eq.update_single(o, &d, b"other", other.clone())));
            assert_eq!(format!("{:?}", q.result), format!("{blocking:?}"));
            assert_eq!(o.get_single_vec(None, &d, b"other").unwrap(), Some(other));
        }
        // Each object holds its own value under its dkey: an update that
        // reached the other object would show here.
        let h = s.hashed.get_single_vec(None, b"dk", b"ak").unwrap();
        let i = s.int.get_single_vec(None, &u64_key(7), b"ak").unwrap();
        assert_eq!(h, Some(pattern(3, 11)));
        assert_eq!(i, Some(pattern(3, 21)));
        assert_ne!(h, i);
        polls_never_wait(&s.m);
    }
}

#[test]
fn empty_fetch_asks_for_the_size_without_buffers() {
    let s = ssetup(&caller());
    s.hashed
        .put_single(None, b"dk", b"ak", &pattern(5000, 1))
        .unwrap();
    for (akey, want) in [(&b"ak"[..], too_small(5000)), (b"missing", Ok(None))] {
        let calls = s.m.calls("daos_obj_fetch");
        let op = accepted(s.eq.fetch_single(&s.hashed, b"dk", akey, NoPointer));
        let seen = s.m.last_fetch().unwrap();
        assert_eq!(s.m.calls("daos_obj_fetch"), calls + 1);
        assert!(seen.sgls_null, "{akey:?}: {seen:?}");
        assert_ne!(seen.ev, 0, "{akey:?}");
        let d = done(op.wait(T5));
        assert_eq!(format!("{:?}", d.result), format!("{want:?}"), "{akey:?}");
        let blocking = s.hashed.get_single(None, b"dk", akey, &mut []);
        assert_eq!(format!("{:?}", d.result), format!("{blocking:?}"));
    }
    polls_never_wait(&s.m);
}

#[test]
fn single_value_mapping_covers_every_answer_of_the_library() {
    use crate::obj::single_result;
    let s = ssetup(&caller());
    let n = &s.c.conn.native;
    let show = |r: crate::error::Result<Option<usize>>| format!("{r:?}");
    // 0 with a size above the destination: what DAOS may answer, which the
    // test backends never do (they return DER_REC2BIG).
    assert_eq!(show(single_result(n, 0, 9, Some(4))), show(too_small(9)));
    assert_eq!(
        show(single_result(n, -2013, 9, Some(4))),
        show(too_small(9))
    );
    assert_eq!(
        show(single_result(n, -2013, 3, Some(4))),
        show(too_small(0))
    );
    assert_eq!(show(single_result(n, 0, 4, Some(4))), show(Ok(Some(4))));
    assert_eq!(show(single_result(n, 0, 0, Some(4))), show(Ok(None)));
    // A size query.
    assert_eq!(show(single_result(n, 0, 0, None)), show(Ok(None)));
    assert_eq!(show(single_result(n, 0, 7, None)), show(too_small(7)));
    assert_eq!(show(single_result(n, -2013, 7, None)), show(too_small(0)));
    assert_eq!(
        daos_code(&single_result(n, -1005, 0, None).unwrap_err()),
        ("daos_obj_fetch", 1005)
    );
    assert!(!n.own_suspect());
    assert!(single_result(n, -1002, 0, Some(4))
        .unwrap_err()
        .is_no_handle());
    assert!(n.own_suspect());
}

#[test]
fn single_value_operations_leave_the_io_counters_alone() {
    let s = ssetup(&caller());
    let before = s.m.stats().io;
    reap(accepted(s.eq.update_single(
        &s.hashed,
        b"dk",
        b"ak",
        pattern(6, 1),
    )))
    .result
    .unwrap();
    reap(accepted(s.eq.fetch_single(
        &s.hashed,
        b"dk",
        b"ak",
        vec![0u8; 6],
    )))
    .result
    .unwrap();
    reap(accepted(s.eq.fetch_single(
        &s.hashed,
        b"dk",
        b"ak",
        Vec::new(),
    )))
    .result
    .unwrap_err();
    s.m.fail_completion("daos_obj_update", -1005);
    reap(accepted(s.eq.update_single(
        &s.hashed,
        b"dk",
        b"ak",
        vec![1u8; 2],
    )))
    .result
    .unwrap_err();
    s.m.fail_next("daos_obj_fetch", -1005);
    refused(s.eq.fetch_single(&s.hashed, b"dk", b"ak", vec![0u8; 2]));
    let after = s.m.stats().io;
    assert_eq!(
        (after.file_read, after.file_write),
        (before.file_read, before.file_write)
    );
    assert_eq!(
        (after.array_read, after.array_write),
        (before.array_read, before.array_write)
    );
}

#[test]
fn single_value_argument_rules() {
    let s = ssetup(&caller());
    let other = Eq::new_mock(s.m.clone(), &caller()).unwrap();
    other.close(T5).unwrap();
    let seven = [7u8; 7];
    for eq in [&s.eq, &other] {
        let natives = || SINGLE_OPS.map(|op| s.m.calls(op));
        let (inits, queued, rejected, calls) = (
            s.m.calls("daos_event_init"),
            s.m.queued_events(),
            eq.stats().rejected,
            natives(),
        );
        let text = |e: &Error| match e {
            Error::InvalidArgument(t) => *t,
            other => panic!("{other:?}"),
        };
        // Object, dkey, akey, length of the value (0 for an empty one).
        let cases: [(&Object, &[u8], &[u8], usize); 6] = [
            (&s.int, &seven, b"ak", 4),
            (&s.int, b"", b"ak", 4),
            (&s.hashed, b"dk", b"", 4),
            (&s.hashed, b"dk", b"ak", 0),
            // The order of the blocking update: the dkey, the value, the
            // akey.
            (&s.int, &seven, b"ak", 0),
            (&s.hashed, b"dk", b"", 0),
        ];
        for (i, (o, d, a, len)) in cases.into_iter().enumerate() {
            let before = eq.stats().rejected;
            let r = refused(eq.update_single(o, d, a, vec![1u8; len]));
            assert_eq!(r.buf.len(), len, "case {i}");
            let blocking = o.put_single(None, d, a, &[1u8; 4][..len]).unwrap_err();
            assert_eq!(text(&r.error), text(&blocking), "case {i}");
            assert_eq!(eq.stats().rejected, before + 1, "update case {i}");
            if len > 0 {
                let r = refused(eq.fetch_single(o, d, a, vec![0u8; 3]));
                assert_eq!(r.buf.len(), 3, "case {i}");
                let blocking = o.get_single(None, d, a, &mut [0u8; 3]).unwrap_err();
                assert_eq!(text(&r.error), text(&blocking), "case {i}");
                assert_eq!(eq.stats().rejected, before + 2, "fetch case {i}");
            }
        }
        assert_eq!(
            text(&refused(eq.fetch_single(&s.int, &seven, b"ak", NoPointer)).error),
            "keys of integer-keyed object types are 8 bytes (u64_key)"
        );
        assert_eq!(
            text(&refused(eq.update_single(&s.hashed, b"dk", b"ak", Vec::new())).error),
            "a single value must not be empty (use punch_akeys)"
        );
        assert_eq!(eq.stats().rejected, rejected + 11);
        assert_eq!(s.m.calls("daos_event_init"), inits);
        assert_eq!(s.m.queued_events(), queued);
        assert_eq!(natives(), calls);
    }
    // A closed queue with good arguments.
    let r = refused(other.fetch_single(&s.hashed, b"dk", b"ak", vec![0u8; 3]));
    assert!(matches!(r.error, Error::Closed), "{:?}", r.error);
}

#[test]
fn single_value_completion_errors() {
    let s = ssetup(&caller());
    s.hashed
        .put_single(None, b"dk", b"ak", &pattern(8, 1))
        .unwrap();
    for op in SINGLE_OPS {
        let failed = s.eq.stats().failed;
        s.m.fail_completion(op, -1005);
        let e = single_each(&s, op).unwrap_err();
        s.m.fail_next(op, -1005);
        let blocking = single_blocking(&s, op).unwrap_err();
        assert_eq!(daos_code(&e), (op, 1005));
        assert_eq!(daos_code(&e), daos_code(&blocking));
        assert_eq!(e.class(), blocking.class());
        assert_eq!(e.scope(), blocking.scope());
        assert_eq!(s.eq.stats().failed, failed + 1, "{op}");
        // A call the library never launched with the error on its event.
        s.m.leave_unlaunched(op, -1005);
        assert_eq!(daos_code(&single_each(&s, op).unwrap_err()), (op, 1005));
    }
    // The failed update stored nothing.
    assert_eq!(
        s.hashed.get_single_vec(None, b"dk", b"ak").unwrap(),
        Some(pattern(8, 1))
    );
    // DER_REC2BIG on a fetch with a buffer.
    s.m.fail_completion("daos_obj_fetch", -2013);
    let d = reap(accepted(s.eq.fetch_single(
        &s.hashed,
        b"dk",
        b"ak",
        vec![0u8; 4],
    )));
    s.m.fail_next("daos_obj_fetch", -2013);
    let blocking = s.hashed.get_single(None, b"dk", b"ak", &mut [0u8; 4]);
    assert!(
        matches!(
            d.result,
            Err(Error::BufferTooSmall {
                op: "daos_obj_fetch",
                ..
            })
        ),
        "{:?}",
        d.result
    );
    assert_eq!(format!("{:?}", d.result), format!("{blocking:?}"));
    assert_eq!(d.buf.len(), 4);
    polls_never_wait(&s.m);
}

#[test]
fn single_value_calls_carry_the_event_of_the_queue() {
    let s = ssetup(&caller());
    s.hashed
        .put_single(None, b"dk", b"ak", &pattern(4, 1))
        .unwrap();
    let hold = s.m.hold_completions();
    let f = carries_the_event(&s.m, &s.eq, "daos_obj_fetch", || {
        accepted(s.eq.fetch_single(&s.hashed, b"dk", b"ak", vec![0u8; 8]))
    });
    let q = carries_the_event(&s.m, &s.eq, "daos_obj_fetch", || {
        accepted(s.eq.fetch_single(&s.hashed, b"dk", b"ak", Vec::new()))
    });
    let u = carries_the_event(&s.m, &s.eq, "daos_obj_update", || {
        accepted(s.eq.update_single(&s.hashed, b"dk", b"other", vec![2u8; 3]))
    });
    s.m.fail_completion("daos_obj_update", -1005);
    let failing = accepted(s.eq.update_single(&s.hashed, b"dk", b"third", vec![2u8; 3]));
    hold.release_all();
    let d = reap(f);
    assert_eq!(d.result.unwrap(), Some(4));
    assert_eq!(&d.buf[..4], &pattern(4, 1)[..]);
    assert!(matches!(
        reap(q).result,
        Err(Error::BufferTooSmall { needed: 4, .. })
    ));
    reap(u).result.unwrap();
    assert_eq!(
        daos_code(&reap(failing).result.unwrap_err()),
        ("daos_obj_update", 1005)
    );
    assert_eq!(
        s.hashed.get_single_vec(None, b"dk", b"other").unwrap(),
        Some(vec![2u8; 3])
    );
    assert_eq!(
        s.hashed.get_single_vec(None, b"dk", b"third").unwrap(),
        None
    );
}

#[test]
fn single_value_failure_belongs_to_the_next_submitted_call() {
    for op in SINGLE_OPS {
        let s = ssetup(&caller());
        s.hashed
            .put_single(None, b"dk", b"ak", &pattern(4, 1))
            .unwrap();
        let hold = s.m.hold_completions();
        // The first is submitted before the failure is set.
        if op == "daos_obj_fetch" {
            let first = accepted(s.eq.fetch_single(&s.hashed, b"dk", b"ak", vec![0u8; 8]));
            s.m.fail_completion(op, -1005);
            let second = accepted(s.eq.fetch_single(&s.hashed, b"dk", b"ak", vec![0u8; 8]));
            hold.release_all();
            let d = reap(first);
            assert_eq!(d.result.unwrap(), Some(4));
            assert_eq!(&d.buf[..4], &pattern(4, 1)[..]);
            assert_eq!(daos_code(&reap(second).result.unwrap_err()), (op, 1005));
        } else {
            let first = accepted(s.eq.update_single(&s.hashed, b"dk", b"a", vec![3u8; 2]));
            s.m.fail_completion(op, -1005);
            let second = accepted(s.eq.update_single(&s.hashed, b"dk", b"b", vec![3u8; 2]));
            hold.release_all();
            reap(first).result.unwrap();
            assert_eq!(daos_code(&reap(second).result.unwrap_err()), (op, 1005));
            assert_eq!(
                s.hashed.get_single_vec(None, b"dk", b"a").unwrap(),
                Some(vec![3u8; 2])
            );
            assert_eq!(s.hashed.get_single_vec(None, b"dk", b"b").unwrap(), None);
        }
    }
}

#[test]
fn single_value_no_handle_marks_the_connection() {
    for op in SINGLE_OPS {
        let s = ssetup(&caller());
        s.m.fail_completion(op, -1002);
        assert!(single_each(&s, op).unwrap_err().is_no_handle());
        assert!(s.c.conn.native.own_suspect(), "{op}: completion");

        let s = ssetup(&caller());
        s.m.fail_next(op, -1002);
        let e = if op == "daos_obj_fetch" {
            refused(s.eq.fetch_single(&s.hashed, b"dk", b"ak", vec![0u8; 8])).error
        } else {
            refused(s.eq.update_single(&s.hashed, b"dk", b"ak", vec![1u8; 4])).error
        };
        assert!(e.is_no_handle(), "{e:?}");
        assert!(s.c.conn.native.own_suspect(), "{op}: refused call");
    }
}

#[test]
fn single_value_never_launched_gives_everything_back() {
    for op in SINGLE_OPS {
        let s = ssetup(&caller());
        s.m.fail_next(op, -1009);
        let e = if op == "daos_obj_fetch" {
            let buf = vec![0u8; 8];
            let p = buf.as_ptr();
            let r = refused(s.eq.fetch_single(&s.hashed, b"dk", b"ak", buf));
            assert_eq!(r.buf.as_ptr(), p);
            // The refused call is the one the backend noted.
            let seen = s.m.last_fetch().unwrap();
            assert!(seen.ev != 0 && !seen.sgls_null, "{seen:?}");
            r.error
        } else {
            let buf = vec![1u8; 4];
            let p = buf.as_ptr();
            let r = refused(s.eq.update_single(&s.hashed, b"dk", b"ak", buf));
            assert_eq!(r.buf.as_ptr(), p);
            r.error
        };
        assert_eq!(daos_code(&e), (op, 1009));
        assert_eq!(s.m.calls("daos_event_init"), s.m.calls("daos_event_fini"));
        assert!(s.eq.inner().lock().table.is_empty());
        assert_eq!(s.c.conn.gate().leases(), 0);
        s.c.close(ZERO).unwrap();
    }
}

#[test]
fn closed_object_handle_is_closed_by_the_helper() {
    for mode in MODES {
        let s = ssetup(&EqOptions::new().reaper(mode));
        let o = object_of(&s.c, ObjectType::MultiHashed);
        let hold = s.m.hold_completions();
        let op = accepted(s.eq.update_single(&o, b"dk", b"ak", vec![1u8; 4]));
        let closes = s.m.calls("daos_obj_close");
        o.close().unwrap();
        assert_eq!(s.m.calls("daos_obj_close"), closes);
        hold.release_all();
        done(op.wait(T5)).result.unwrap();
        assert!(until(|| s.m.calls("daos_obj_close") == closes + 1));
        assert!(until(|| s.m.stats().deferred_pending == 0));
        all_on_the_helper(&s.m, "daos_obj_close", 1);
        assert_eq!(s.m.stats().deferred_release_errors, 0);
    }
}

/// A fetch submitted from a function that returns: the key vectors of the
/// caller are gone before the operation runs.
fn fetch_with_keys_of_its_own(
    s: &SSetup,
    dkey: Vec<u8>,
    akey: Vec<u8>,
) -> Op<Option<usize>, Vec<u8>> {
    let op = accepted(s.eq.fetch_single(&s.hashed, &dkey, &akey, vec![0u8; 8]));
    drop((dkey, akey));
    op
}

#[test]
fn single_value_keys_outlive_the_submit() {
    let s = ssetup(&caller());
    s.hashed
        .put_single(None, b"alpha", b"one", &pattern(3, 1))
        .unwrap();
    s.hashed
        .put_single(None, b"beta", b"two", &pattern(5, 2))
        .unwrap();
    let hold = s.m.hold_completions();
    let op = fetch_with_keys_of_its_own(&s, b"beta".to_vec(), b"two".to_vec());
    // Memory the keys used may be taken by other vectors now.
    let others = (b"alpha".to_vec(), b"one".to_vec());
    hold.release_all();
    let d = reap(op);
    assert_eq!(d.result.unwrap(), Some(5));
    assert_eq!(&d.buf[..5], &pattern(5, 2)[..]);
    drop(others);
}

#[test]
fn integer_key_is_kept_as_an_integer() {
    use super::obj::FetchSingleOp;
    use crate::obj::OwnedKey;
    let s = ssetup(&caller());
    let key = u64_key(0x0102_0304_0506_0708);
    match s.int.owned_key(&key, true).unwrap() {
        OwnedKey::U64(v) => assert_eq!(v, 0x0102_0304_0506_0708),
        other => panic!("{other:?}"),
    }
    match s.hashed.owned_key(&key, true).unwrap() {
        OwnedKey::Bytes(b) => assert_eq!(b, key),
        other => panic!("{other:?}"),
    }
    s.int.put_single(None, &key, b"ak", &pattern(4, 3)).unwrap();
    // The caller's key at an odd address.
    let mut odd = [0u8; 9];
    odd[1..].copy_from_slice(&key);
    let hold = s.m.hold_completions();
    let op = accepted(s.eq.fetch_single(&s.int, &odd[1..], b"ak", vec![0u8; 8]));
    let seen = s.m.last_fetch().unwrap();
    // SAFETY: the block of a `fetch_single` into a `Vec<u8>`; its
    // completion is held, so the library only reads the dkey meanwhile.
    let at = unsafe { FetchSingleOp::<Vec<u8>>::int_dkey_at(&op.block().unwrap()) };
    // The library got the address of the integer in the block of this
    // submit, not of a copy.
    assert_eq!(seen.dkey, at);
    assert_eq!(at % 8, 0);
    assert_ne!(at, odd[1..].as_ptr() as usize);
    let block = op.block().unwrap().as_ptr().as_ptr() as usize;
    assert!(at > block, "the integer lies inside the block");
    hold.release_all();
    let d = reap(op);
    assert_eq!(d.result.unwrap(), Some(4));
    assert_eq!(&d.buf[..4], &pattern(4, 3)[..]);
}

#[test]
fn single_value_submit_and_completion_without_a_common_lock() {
    let s = ssetup(&caller());
    s.hashed
        .put_single(None, b"dk", b"ak", &pattern(6, 3))
        .unwrap();
    let outside = s.m.complete_outside();
    for _ in 0..20 {
        let d = reap(accepted(s.eq.fetch_single(
            &s.hashed,
            b"dk",
            b"ak",
            vec![0u8; 8],
        )));
        assert_eq!(d.result.unwrap(), Some(6));
        assert_eq!(&d.buf[..6], &pattern(6, 3)[..]);
    }
    drop(outside);
    assert_eq!(s.eq.stats().failed, 0);
}

#[test]
fn single_value_buffer_methods_are_called_once() {
    let s = ssetup(&caller());
    s.hashed
        .put_single(None, b"dk", b"ak", &pattern(4, 1))
        .unwrap();
    let b = TestBuf::new(vec![0u8; 8]);
    let c = b.counts.clone();
    let d = reap(accepted(s.eq.fetch_single(&s.hashed, b"dk", b"ak", b)));
    assert_eq!(d.result.unwrap(), Some(4));
    assert_eq!(c.get(), (1, 1, 0));
    let b = TestBuf::new(Vec::new());
    let c = b.counts.clone();
    reap(accepted(s.eq.fetch_single(&s.hashed, b"dk", b"ak", b)))
        .result
        .unwrap_err();
    assert_eq!(c.get(), (1, 0, 0));
    let b = TestBuf::new(vec![5u8; 4]);
    let c = b.counts.clone();
    reap(accepted(s.eq.update_single(&s.hashed, b"dk", b"ak", b)))
        .result
        .unwrap();
    assert_eq!(c.get(), (1, 1, 0));
}

/// The nine kinds of `mixed_kinds_share_one_queue`.
#[derive(Clone, Copy, Debug)]
enum Mixed {
    FileRead,
    FileWrite,
    ArrayRead,
    ArrayWrite,
    KvGet,
    KvPut,
    KvRemove,
    Fetch,
    Update,
}

const MIXED: [Mixed; 9] = [
    Mixed::FileRead,
    Mixed::FileWrite,
    Mixed::ArrayRead,
    Mixed::ArrayWrite,
    Mixed::KvGet,
    Mixed::KvPut,
    Mixed::KvRemove,
    Mixed::Fetch,
    Mixed::Update,
];

/// The operations of one batch of `mixed_kinds_share_one_queue`, each a
/// wait and the check of its result.
struct Batch {
    hold: crate::mock::CompletionHold,
    pending: Vec<Box<dyn FnOnce()>>,
    full: u64,
}

impl Batch {
    /// Let the held operations complete, in the order of the backend, and
    /// check each, the newest first.
    fn drain(&mut self) {
        let n = self.pending.len();
        assert!(self.hold.wait_held(n, T5), "{n} operations held");
        assert_eq!(self.hold.release_all(), n);
        for check in self.pending.drain(..).rev() {
            check();
        }
    }

    /// Submit with `buf`; on `QueueFull` take the buffer back, complete the
    /// batch and submit again with that buffer.
    fn submit<T: std::fmt::Debug + 'static, B: std::fmt::Debug + PartialEq + Clone + 'static>(
        &mut self,
        buf: B,
        call: impl Fn(B) -> super::Submit<T, B>,
        check: impl FnOnce(super::Done<T, B>) + 'static,
    ) {
        let mut buf = buf;
        loop {
            let kept = buf.clone();
            match call(buf) {
                Ok(op) => {
                    self.pending
                        .push(Box::new(move || check(done(op.wait(MIXED_WAIT)))));
                    return;
                }
                Err(r) => {
                    assert!(
                        matches!(r.error, Error::QueueFull { max_in_flight: 8 }),
                        "{:?}",
                        r.error
                    );
                    assert_eq!(self.pending.len(), 8);
                    assert_eq!(r.buf, kept);
                    self.full += 1;
                    buf = r.buf;
                    self.drain();
                }
            }
        }
    }
}

/// The operations of `mixed_kinds_share_one_queue`: 200, and under Miri
/// three of each kind, since a batch of thread mode takes about 30 s of
/// real time there.
#[cfg(not(miri))]
const MIXED_OPS: usize = 200;
#[cfg(miri)]
const MIXED_OPS: usize = 27;

/// The wait of each operation of `mixed_kinds_share_one_queue`.
#[cfg(not(miri))]
const MIXED_WAIT: Duration = T5;
#[cfg(miri)]
const MIXED_WAIT: Duration = Duration::from_secs(300);

/// A shuffle of `n` operations, each kind of [`MIXED`] in turn, from `seed`.
fn mixed_order(n: usize, seed: u64) -> Vec<Mixed> {
    let mut v: Vec<Mixed> = (0..n).map(|i| MIXED[i % MIXED.len()]).collect();
    let mut x = seed | 1;
    for i in (1..n).rev() {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        v.swap(i, (x % (i as u64 + 1)) as usize);
    }
    v
}

/// Operations of the seven object kinds and the two file kinds in a
/// shuffled order on one queue of each mode that admits 8 at a time. The
/// completions of each batch are held until the queue is full, then let go
/// to complete in a shuffled order at one poll. Each refusal gives the
/// buffer back and is submitted again with it after its batch; each result
/// and each buffer is checked, then what the writes left.
#[test]
fn mixed_kinds_share_one_queue() {
    const OPS: usize = MIXED_OPS;
    const SIZE: usize = 16;
    for (mode, seed) in [(Reaper::Thread, 0x5eed_u64), (Reaper::Caller, 0xfeed)] {
        let m = backend();
        m.complete_order(crate::mock::CompletionOrder::Random(seed));
        let dfs = crate::Dfs::connect_mock(m.clone()).unwrap();
        let fr = dfs.create("/r").unwrap();
        let fw = dfs.create("/w").unwrap();
        let c = Container::open_mock(m.clone(), &ContainerOptions::new("p", "c")).unwrap();
        let arr = array(&c, ObjectType::ArrayByte, 1);
        let kv = kv_of(&c);
        let o = object_of(&c, ObjectType::MultiHashed);
        let order = mixed_order(OPS, seed);
        let val = |i: usize| pattern(SIZE, i as u8);
        let at = |i: usize| (i * SIZE) as u64;
        // What the reads, the fetches and the removes find.
        for (i, kind) in order.iter().enumerate() {
            match kind {
                Mixed::FileRead => fr.write_all_at(&val(i), at(i)).unwrap(),
                Mixed::ArrayRead => arr.write_at(None, at(i), &val(i)).unwrap(),
                Mixed::KvGet => kv.put(None, &format!("g{i}"), &val(i)).unwrap(),
                Mixed::KvRemove => kv.put(None, &format!("r{i}"), &val(i)).unwrap(),
                Mixed::Fetch => o
                    .put_single(None, format!("g{i}").as_bytes(), b"a", &val(i))
                    .unwrap(),
                _ => {}
            }
        }
        let eq = Eq::new_mock(m.clone(), &EqOptions::new().reaper(mode).max_in_flight(8)).unwrap();
        let mut b = Batch {
            hold: m.hold_completions(),
            pending: Vec::new(),
            full: 0,
        };
        for (i, kind) in order.iter().enumerate() {
            let want = val(i);
            let tag = format!("{mode:?} {kind:?} {i}");
            match kind {
                Mixed::FileRead => b.submit(
                    vec![0u8; SIZE],
                    |buf| eq.read_at(&fr, buf, at(i)),
                    move |d| {
                        assert_eq!(d.result.unwrap(), SIZE, "{tag}");
                        assert_eq!(d.buf, want, "{tag}");
                    },
                ),
                Mixed::FileWrite => b.submit(
                    want.clone(),
                    |buf| eq.write_at(&fw, buf, at(i)),
                    move |d| {
                        d.result.unwrap();
                        assert_eq!(d.buf, want, "{tag}");
                    },
                ),
                Mixed::ArrayRead => b.submit(
                    vec![0u8; SIZE],
                    |buf| eq.array_read_at(&arr, at(i), buf),
                    move |d| {
                        let got = d.result.unwrap();
                        assert_eq!(
                            got.counts(),
                            Some(crate::array::ArrayCounts {
                                cells_read: SIZE as u64,
                                short_read_cells: 0
                            }),
                            "{tag}"
                        );
                        assert_eq!(d.buf, want, "{tag}");
                    },
                ),
                Mixed::ArrayWrite => b.submit(
                    want.clone(),
                    |buf| eq.array_write_at(&arr, at(i), buf),
                    move |d| {
                        d.result.unwrap();
                        assert_eq!(d.buf, want, "{tag}");
                    },
                ),
                Mixed::KvGet => b.submit(
                    vec![0u8; SIZE],
                    |buf| eq.kv_get(&kv, &format!("g{i}"), buf),
                    move |d| {
                        assert_eq!(d.result.unwrap(), Some(SIZE), "{tag}");
                        assert_eq!(d.buf, want, "{tag}");
                    },
                ),
                Mixed::KvPut => b.submit(
                    want.clone(),
                    |buf| eq.kv_put(&kv, &format!("p{i}"), buf),
                    move |d| {
                        d.result.unwrap();
                        assert_eq!(d.buf, want, "{tag}");
                    },
                ),
                Mixed::KvRemove => b.submit(
                    (),
                    |()| eq.kv_remove(&kv, &format!("r{i}")),
                    move |d| d.result.unwrap_or_else(|e| panic!("{tag}: {e}")),
                ),
                Mixed::Fetch => b.submit(
                    vec![0u8; SIZE],
                    |buf| eq.fetch_single(&o, format!("g{i}").as_bytes(), b"a", buf),
                    move |d| {
                        assert_eq!(d.result.unwrap(), Some(SIZE), "{tag}");
                        assert_eq!(d.buf, want, "{tag}");
                    },
                ),
                Mixed::Update => b.submit(
                    want.clone(),
                    |buf| eq.update_single(&o, format!("u{i}").as_bytes(), b"a", buf),
                    move |d| {
                        d.result.unwrap();
                        assert_eq!(d.buf, want, "{tag}");
                    },
                ),
            }
        }
        b.drain();
        // Nothing completes before its batch is let go, so the queue is
        // full at every ninth submit: 8 operations and one refusal each.
        assert_eq!(b.full, (OPS as u64 - 1) / 8, "{mode:?}: refusals");
        let s = eq.stats();
        assert_eq!(s.submitted, OPS as u64, "{mode:?}");
        assert_eq!(s.completed, OPS as u64, "{mode:?}");
        assert_eq!(s.failed, 0, "{mode:?}");
        assert_eq!(s.queue_full, b.full, "{mode:?}");
        assert_eq!(s.rejected, b.full, "{mode:?}");
        assert_eq!(eq.in_flight(), 0, "{mode:?}");
        // What the writes, the puts, the updates and the removes left.
        for (i, kind) in order.iter().enumerate() {
            let mut got = vec![0u8; SIZE];
            match kind {
                Mixed::FileWrite => fw.read_exact_at(&mut got, at(i)).unwrap(),
                Mixed::ArrayWrite => {
                    arr.read_at(None, at(i), &mut got).unwrap();
                }
                Mixed::KvPut => got = kv.get(None, &format!("p{i}")).unwrap().unwrap(),
                Mixed::KvRemove => {
                    assert_eq!(kv.get(None, &format!("r{i}")).unwrap(), None, "{i}");
                    continue;
                }
                Mixed::Update => {
                    got = o
                        .get_single_vec(None, format!("u{i}").as_bytes(), b"a")
                        .unwrap()
                        .unwrap()
                }
                _ => continue,
            }
            assert_eq!(got, val(i), "{mode:?} {kind:?} {i}");
        }
        drop(b);
        eq.close(T5).unwrap();
    }
}
