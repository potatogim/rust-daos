// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Cases that keep blocks and queues on purpose: a failed
//! `daos_event_fini`, and a queue in caller mode that nobody polls again.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use super::io_tests::{setup, Setup};
use super::testing::{poll_once, Counting, TestBuf};
use super::tests::{caller, destroys, held, hooks, until};
use super::{EqOptions, Reaper, Waited};
use crate::conn::support::ZERO;
use crate::error::Error;
use crate::sys::api::Raw;

const T5: Duration = Duration::from_secs(5);
const SHORT: Duration = Duration::from_millis(30);

fn is_fini_error(e: &Error) -> bool {
    matches!(
        e,
        Error::Daos {
            op: "daos_event_fini",
            ..
        }
    )
}

#[test]
fn failed_fini_keeps_the_event_and_the_queue() {
    // A completion whose fini fails: woken once, the fini error; a wait on
    // a second one is Lost.
    let s = setup(&caller(), 16);
    let ba = TestBuf::new(vec![0u8; 8]);
    let ca = ba.counts.clone();
    let mut op = s.eq.read_at(&s.f, ba, 0).unwrap();
    let w = Counting::new();
    assert!(poll_once(&mut op, &w).is_pending());
    s.m.fail_next("daos_event_fini", -1012);
    // Finalised with the fini error.
    assert_eq!(s.eq.poll(T5).unwrap(), 1);
    assert_eq!(w.wakes(), 1);
    match poll_once(&mut op, &w) {
        Poll::Ready(Err(e)) => assert!(is_fini_error(&e), "{e:?}"),
        other => panic!("{other:?}"),
    }
    let bb = TestBuf::new(vec![0u8; 8]);
    let cb = bb.counts.clone();
    let op2 = s.eq.read_at(&s.f, bb, 0).unwrap();
    s.m.fail_next("daos_event_fini", -1012);
    match op2.wait(T5) {
        Waited::Lost(e) => assert!(is_fini_error(&e), "{e:?}"),
        other => panic!("{other:?}"),
    }
    let st = s.eq.stats();
    assert_eq!((st.fini_errors, st.stuck, st.in_flight), (2, 2, 2));
    assert_eq!(s.eq.in_flight(), 2);
    drop(op);
    assert_eq!((ca.drops(), cb.drops()), (0, 0));
    assert!(matches!(s.dfs.close(ZERO), Err(Error::Busy { .. })));
    assert!(matches!(s.eq.close(ZERO), Err(Error::Busy { .. })));
    assert_eq!(destroys(&s.m), 0);
    assert_eq!(held(&s.m), 1);

    // Unlaunched, with the fini failing.
    let s = setup(&caller(), 16);
    s.m.leave_unlaunched("dfs_read", libc::EIO);
    s.m.fail_next("daos_event_fini", -1012);
    let b = TestBuf::new(vec![0u8; 8]);
    let c = b.counts.clone();
    let op = s.eq.read_at(&s.f, b, 0).unwrap();
    assert!(op.is_done());
    assert!(matches!(op.wait(ZERO), Waited::Lost(ref e) if is_fini_error(e)));
    assert_eq!(s.eq.stats().stuck, 1);
    assert_eq!(c.drops(), 0);
    assert!(matches!(s.eq.close(ZERO), Err(Error::Busy { .. })));
    assert_eq!(destroys(&s.m), 0);

    // The native call refused, then the fini fails.
    let s = setup(&caller(), 16);
    s.m.fail_next("dfs_read", libc::EIO);
    s.m.fail_next("daos_event_fini", -1012);
    let b = TestBuf::new(vec![0u8; 8]);
    let c = b.counts.clone();
    let op = s.eq.read_at(&s.f, b, 0).unwrap();
    assert!(op.is_done());
    assert!(matches!(op.wait(ZERO), Waited::Lost(ref e) if is_fini_error(e)));
    let st = s.eq.stats();
    assert_eq!((st.stuck, st.in_flight), (1, 1));
    assert_eq!(c.drops(), 0);

    // Abandoned before the failed fini, and another abandoned after it.
    let s = setup(&caller(), 16);
    let hold = s.m.hold_completions();
    let b = TestBuf::new(vec![0u8; 8]);
    let c = b.counts.clone();
    drop(s.eq.read_at(&s.f, b, 0).unwrap());
    let bb = TestBuf::new(vec![0u8; 8]);
    let cb = bb.counts.clone();
    let late = s.eq.read_at(&s.f, bb, 0).unwrap();
    drop(hold);
    s.m.fail_nth("daos_event_fini", 0, -1012, 2);
    assert_eq!(s.eq.poll(T5).unwrap(), 2);
    assert!(late.is_done());
    drop(late);
    let st = s.eq.stats();
    assert_eq!((st.stuck, st.abandoned), (2, 1));
    assert_eq!((c.drops(), cb.drops()), (0, 0));
}

#[test]
fn stuck_queue_outlives_every_handle() {
    for mode in [Reaper::Thread, Reaper::Caller] {
        let s = setup(&EqOptions::new().reaper(mode), 16);
        let left = Arc::new(AtomicBool::new(false));
        {
            let left = left.clone();
            hooks(&s.m).record("ReaperLeaves", move |_| left.store(true, Ordering::SeqCst));
        }
        s.m.fail_next("daos_event_fini", -1012);
        let b = TestBuf::new(vec![0u8; 8]);
        let c = b.counts.clone();
        let op = s.eq.read_at(&s.f, b, 0).unwrap();
        assert!(matches!(op.wait(T5), Waited::Lost(_)));
        let Setup { m, dfs, f, eq } = s;
        drop((eq, f, dfs));
        assert_eq!(held(&m), 1);
        assert_eq!(c.drops(), 0);
        assert_eq!(destroys(&m), 0);
        assert_eq!(m.stats().queues_open, 1);
        if mode == Reaper::Thread {
            assert!(until(|| left.load(Ordering::SeqCst)));
        }
        assert_eq!(m.close_all(SHORT).remaining.queues, 1);
        assert_eq!(m.close_all(ZERO).remaining.queues, 1);
        assert_eq!(destroys(&m), 0);
    }
}

#[test]
fn caller_queue_dropped_with_an_abandoned_operation() {
    let s = setup(&caller(), 16);
    let hold = s.m.hold_completions();
    let b = TestBuf::new(vec![0u8; 16]);
    let c = b.counts.clone();
    drop(s.eq.read_at(&s.f, b, 0).unwrap());
    let inner = s.eq.inner().clone();
    let eqh = inner.eqh();
    let Setup { m, dfs, f, eq } = s;
    drop(eq);
    assert_eq!(inner.life(), super::queue::Life::Closed);
    drop(inner);
    assert_eq!(held(&m), 1);
    let st = m.stats();
    assert_eq!((st.queues_open, st.async_abandoned), (1, 1));
    assert_eq!(destroys(&m), 0);
    assert_eq!(m.close_all(SHORT).remaining.queues, 1);
    assert_eq!(m.close_all(ZERO).remaining.queues, 1);
    // The completion writes into the block, which is still allocated.
    drop(hold);
    let mut out = [std::ptr::null_mut(); 4];
    // SAFETY: an array of 4 entries; the queue exists.
    let n = unsafe { m.daos_eq_poll(eqh, 0, 0, 4, out.as_mut_ptr()) };
    assert_eq!(n, 1);
    assert_eq!(c.drops(), 0);
    assert_eq!(destroys(&m), 0);
    drop((f, dfs));
}

#[test]
fn stuck_operation_ends_a_timeout_as_lost() {
    let s = setup(&caller(), 16);
    // A Timeout whose operation's fini fails is Lost.
    let ba = TestBuf::new(vec![0u8; 8]);
    let ca = ba.counts.clone();
    let mut t = s.eq.read_at(&s.f, ba, 0).unwrap().timeout(T5);
    let w = Counting::new();
    assert!(poll_once(&mut t, &w).is_pending());
    s.m.fail_next("daos_event_fini", -1012);
    assert_eq!(s.eq.poll(T5).unwrap(), 1);
    assert_eq!(w.wakes(), 1);
    match poll_once(&mut t, &w) {
        Poll::Ready(Waited::Lost(e)) => assert!(is_fini_error(&e), "{e:?}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(s.eq.inner().timer_entries(), 0);
    drop(t);
    // A Timeout dropped on a stuck operation runs no buffer destructor.
    let bb = TestBuf::new(vec![0u8; 8]);
    let cb = bb.counts.clone();
    let t = s.eq.read_at(&s.f, bb, 0).unwrap().timeout(T5);
    s.m.fail_next("daos_event_fini", -1012);
    assert_eq!(s.eq.poll(T5).unwrap(), 1);
    drop(t);
    assert_eq!(s.eq.inner().timer_entries(), 0);
    assert_eq!(s.eq.stats().stuck, 2);
    assert_eq!((ca.drops(), cb.drops()), (0, 0));
}

#[test]
fn never_launched_object_call_with_a_failed_fini() {
    let s = super::obj_tests::asetup(&caller());
    let b = TestBuf::new(vec![1u8; 8]);
    let c = b.counts.clone();
    let submitted = s.eq.stats().submitted;
    s.m.fail_next("daos_array_write", -1009);
    s.m.fail_next("daos_event_fini", -1012);
    let op = match s.eq.array_write_at(&s.byte, 0, b) {
        Ok(op) => op,
        Err(r) => panic!("{:?}", r.error),
    };
    match op.wait(T5) {
        Waited::Lost(e) => assert!(is_fini_error(&e), "{e:?}"),
        other => panic!("{other:?}"),
    }
    let st = s.eq.stats();
    assert_eq!(st.submitted, submitted + 1);
    assert_eq!(st.stuck, 1);
    assert!(
        matches!(s.c.close(ZERO), Err(Error::Busy { .. })),
        "the stuck event keeps its container"
    );
    assert_eq!(c.drops(), 0);
}

/// The error of an accepted operation that ends as `Lost`.
fn lost<T: std::fmt::Debug, B>(s: super::Submit<T, B>) -> Error {
    match s {
        Ok(op) => match op.wait(T5) {
            Waited::Lost(e) => e,
            other => panic!("{other:?}"),
        },
        Err(r) => panic!("{:?}", r.error),
    }
}

#[test]
fn no_handle_refusal_with_a_failed_fini_marks_the_connection() {
    for read in [false, true] {
        let s = super::obj_tests::asetup(&caller());
        assert!(!s.c.conn.native.own_suspect());
        let call = if read {
            "daos_array_read"
        } else {
            "daos_array_write"
        };
        s.m.fail_next(call, -1002);
        s.m.fail_next("daos_event_fini", -1012);
        let b = TestBuf::new(vec![1u8; 8]);
        let c = b.counts.clone();
        let e = if read {
            lost(s.eq.array_read_at(&s.byte, 0, b))
        } else {
            lost(s.eq.array_write_at(&s.byte, 0, b))
        };
        assert!(is_fini_error(&e), "{e:?}");
        assert!(s.c.conn.native.own_suspect(), "{call}");
        assert_eq!(s.eq.stats().stuck, 1);
        assert_eq!(c.drops(), 0);
    }
}

#[test]
fn stuck_object_event_keeps_its_container() {
    let s = super::obj_tests::asetup(&caller());
    let op = s.eq.array_write_at(&s.byte, 0, vec![1u8; 8]).unwrap();
    s.m.fail_next("daos_event_fini", -1012);
    match op.wait(T5) {
        Waited::Lost(e) => assert!(is_fini_error(&e), "{e:?}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(s.eq.stats().stuck, 1);
    for _ in 0..2 {
        match s.c.close(ZERO) {
            Err(Error::Busy {
                async_in_flight: 1, ..
            }) => {}
            other => panic!("{other:?}"),
        }
    }
}

/// One KV call `op` through the queue of `s`, with a buffer that counts its
/// drops for the get and the put.
fn kv_submit_lost(s: &super::obj_tests::KSetup, op: &str, b: TestBuf) -> Error {
    match op {
        "daos_kv_get" => lost(s.eq.kv_get(&s.kv, "k", b)),
        "daos_kv_put" => lost(s.eq.kv_put(&s.kv, "k", b)),
        _ => {
            drop(b);
            lost(s.eq.kv_remove(&s.kv, "k"))
        }
    }
}

#[test]
fn kv_never_launched_with_a_failed_fini() {
    for op in ["daos_kv_put", "daos_kv_remove"] {
        let s = super::obj_tests::ksetup(&caller());
        let b = TestBuf::new(vec![1u8; 8]);
        let c = b.counts.clone();
        let submitted = s.eq.stats().submitted;
        s.m.fail_next(op, -1009);
        s.m.fail_next("daos_event_fini", -1012);
        let e = kv_submit_lost(&s, op, b);
        assert!(is_fini_error(&e), "{e:?}");
        let st = s.eq.stats();
        assert_eq!(st.submitted, submitted + 1, "{op}");
        assert_eq!(st.stuck, 1, "{op}");
        assert!(
            matches!(s.c.close(ZERO), Err(Error::Busy { .. })),
            "the stuck event keeps its container"
        );
        if op == "daos_kv_put" {
            assert_eq!(c.drops(), 0);
        }
    }
}

#[test]
fn kv_no_handle_refusal_with_a_failed_fini_marks_the_connection() {
    for op in ["daos_kv_get", "daos_kv_put", "daos_kv_remove"] {
        let s = super::obj_tests::ksetup(&caller());
        assert!(!s.c.conn.native.own_suspect());
        s.m.fail_next(op, -1002);
        s.m.fail_next("daos_event_fini", -1012);
        let b = TestBuf::new(vec![1u8; 8]);
        let c = b.counts.clone();
        let e = kv_submit_lost(&s, op, b);
        assert!(is_fini_error(&e), "{e:?}");
        assert!(s.c.conn.native.own_suspect(), "{op}");
        assert_eq!(s.eq.stats().stuck, 1);
        if op != "daos_kv_remove" {
            assert_eq!(c.drops(), 0);
        }
    }
}

/// One single-value call `op` through the queue of `s`, with a buffer that
/// counts its drops.
fn single_submit_lost(s: &super::obj_tests::SSetup, op: &str, b: TestBuf) -> Error {
    if op == "daos_obj_fetch" {
        lost(s.eq.fetch_single(&s.hashed, b"dk", b"ak", b))
    } else {
        lost(s.eq.update_single(&s.hashed, b"dk", b"ak", b))
    }
}

#[test]
fn single_value_never_launched_with_a_failed_fini() {
    let s = super::obj_tests::ssetup(&caller());
    let b = TestBuf::new(vec![1u8; 8]);
    let c = b.counts.clone();
    let submitted = s.eq.stats().submitted;
    s.m.fail_next("daos_obj_update", -1009);
    s.m.fail_next("daos_event_fini", -1012);
    let e = single_submit_lost(&s, "daos_obj_update", b);
    assert!(is_fini_error(&e), "{e:?}");
    let st = s.eq.stats();
    assert_eq!(st.submitted, submitted + 1);
    assert_eq!(st.stuck, 1);
    assert!(
        matches!(s.c.close(ZERO), Err(Error::Busy { .. })),
        "the stuck event keeps its container"
    );
    assert_eq!(c.drops(), 0);
}

#[test]
fn single_value_no_handle_refusal_with_a_failed_fini_marks_the_connection() {
    for op in ["daos_obj_fetch", "daos_obj_update"] {
        let s = super::obj_tests::ssetup(&caller());
        assert!(!s.c.conn.native.own_suspect());
        s.m.fail_next(op, -1002);
        s.m.fail_next("daos_event_fini", -1012);
        let b = TestBuf::new(vec![1u8; 8]);
        let c = b.counts.clone();
        let e = single_submit_lost(&s, op, b);
        assert!(is_fini_error(&e), "{e:?}");
        assert!(s.c.conn.native.own_suspect(), "{op}");
        assert_eq!(s.eq.stats().stuck, 1);
        assert_eq!(c.drops(), 0);
    }
}
