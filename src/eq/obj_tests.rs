// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Cases of the operations on object handles: the array kinds, the lease on
//! the container gate and the closes that the helper thread makes after an
//! operation.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, Weak};
use std::task::Poll;
use std::time::Duration;

use super::io_tests::{
    accepted, counts, done, minus, pattern, polls_never_wait, reap, refused, MODES, T5,
};
use super::testing::{poll_once, Counting};
use super::tests::{backend, caller, hooks, still, stop_at, until};
use super::{Eq, EqOptions, Op, Reaper, Waited};
use crate::array::{Array, ArrayCounts, ArrayRead};
use crate::conn::support::{signal, wait, work_listed, LIMIT, ZERO};
use crate::cont::{Container, ContainerOptions};
use crate::error::Error;
use crate::gate::testing::set_clock;
use crate::gate::Gated;
use crate::mock::MemDfs;
use crate::obj::{ClassHints, ObjectClass, ObjectType, OpenMode};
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

/// The wait of each operation of `array_io_matches_the_blocking_calls`.
/// Nothing holds its completions, but under Miri the reaper of thread mode
/// can take longer than 5 s of real time to run.
#[cfg(not(miri))]
const WAIT: Duration = T5;
#[cfg(miri)]
const WAIT: Duration = Duration::from_secs(30);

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
fn carries_the_event<T: std::fmt::Debug>(
    s: &ASetup,
    name: &str,
    f: impl FnOnce() -> Op<T, Vec<u8>>,
) -> Op<T, Vec<u8>> {
    let (in_flight, queued, launches) = (
        s.eq.in_flight(),
        s.m.queued_events().0,
        s.m.launches().len(),
    );
    let op = match f().wait(ZERO) {
        Waited::Pending(op) => op,
        other => panic!("{other:?}"),
    };
    assert_eq!(s.eq.in_flight(), in_flight + 1);
    assert_eq!(s.m.queued_events().0, queued + 1);
    let l = s.m.launches();
    assert_eq!(l.len(), launches + 1);
    let (op_name, ev, queue) = l.last().unwrap().clone();
    assert_eq!(op_name, name);
    assert_ne!(ev, 0);
    assert_eq!(ev, op.block().unwrap().at().ev() as usize);
    assert_eq!(queue, s.eq.inner().eqh().cookie);
    let init = s.m.log_of("daos_event_init");
    assert!(init.iter().any(|i| i.cookie == ev as u64), "{init:?}");
    op
}

#[test]
fn array_calls_carry_the_event_of_the_queue() {
    let s = asetup(&caller());
    let hold = s.m.hold_completions();
    let r = carries_the_event(&s, "daos_array_read", || {
        accepted(s.eq.array_read_at(&s.byte, 0, vec![0u8; 8]))
    });
    let w = carries_the_event(&s, "daos_array_write", || {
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
