// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! `close_all` and `shutdown` with queues that have operations.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::io_tests::{pattern, polls_never_wait, setup};
use super::testing::{poll_once, Counting, TestBuf};
use super::tests::{
    backend, call_waiting, caller, hooks, paused_creation, still, stop_at, submitted,
};
use super::{Eq, EqOptions};
use crate::conn::support::{signal, wait, LIMIT, ZERO};
use crate::cont::{Container, ContainerOptions};
use crate::error::Error;
use crate::gate::testing;
use crate::sys::api::Raw;
use crate::Dfs;

const T5: Duration = Duration::from_secs(5);
const HOUR: Duration = Duration::from_secs(3600);

const SEVEN: [&str; 7] = [
    "daos_eq_create",
    "daos_eq_destroy",
    "daos_eq_poll",
    "daos_eq_query",
    "daos_event_init",
    "daos_event_fini",
    "daos_event_test",
];

fn seven(m: &crate::mock::MemDfs) -> u64 {
    SEVEN.iter().map(|op| m.calls(op)).sum()
}

fn shutting_down<B>(r: Result<super::Op<impl Sized, B>, super::Rejected<B>>) -> B {
    match r {
        Err(r) if matches!(r.error, Error::ShuttingDown) => r.buf,
        Err(r) => panic!("{:?}", r.error),
        Ok(_) => panic!("accepted"),
    }
}

#[test]
fn shutdown_refuses_submits_from_its_first_step() {
    let s = setup(&caller(), 16);
    let (pause, creation) = paused_creation(&s.m, caller());
    let call = call_waiting(&s.m, T5, true);
    let buf = pattern(8, 1);
    let p = buf.as_ptr();
    let back = shutting_down(s.eq.write_at(&s.f, buf, 0));
    assert_eq!(back.as_ptr(), p);
    shutting_down(s.eq.read_at(&s.f, Vec::new(), 0));
    pause.release();
    let _ = creation.join().unwrap();
    let _ = call.join().unwrap();
}

#[test]
fn all_queues_close_for_submits_together() {
    let m = backend();
    let dfs = Dfs::connect_mock(m.clone()).unwrap();
    let f = Arc::new(dfs.create("/f").unwrap());
    let queues: Vec<Eq> = (0..16)
        .map(|_| Eq::new_mock(m.clone(), &caller()).unwrap())
        .collect();
    // Stopped after the store of the flag, before the pass.
    let (tx, rx) = signal();
    let (tx2, rx2) = signal();
    hooks(&m).set("SubmitsClosed", stop_at(tx, rx2));
    let m2 = m.clone();
    let call = std::thread::spawn(move || m2.close_all(ZERO));
    wait(&rx);
    for q in &queues {
        shutting_down(q.write_at(&f, vec![1u8; 4], 0));
    }
    tx2.send(()).unwrap();
    let _ = call.join().unwrap();

    // A submit on queue 7 read the flag clear and holds the queue's mutex
    // before its reservation; the pass waits for it there.
    let index = {
        let lists = m.registry().deferred.queues();
        lists
            .live
            .iter()
            .position(|w| w.as_ptr() == Arc::as_ptr(queues[7].inner()))
            .unwrap()
    };
    let (tx, rx) = signal();
    let (tx2, rx2) = signal();
    hooks(&m).set("SubmitChecked", stop_at(tx, rx2));
    let (q7, f7) = (queues[7].clone(), f.clone());
    let submit = std::thread::spawn(move || q7.write_at(&f7, vec![1u8; 4], 0).ok());
    wait(&rx);
    let at = Arc::new(Mutex::new(Vec::new()));
    {
        let at = at.clone();
        hooks(&m).record("QueuePass", move |i| {
            at.lock().unwrap().push(*i.downcast_ref::<usize>().unwrap());
        });
    }
    let seen = Arc::new(AtomicUsize::new(usize::MAX));
    {
        let (seen, inner) = (seen.clone(), queues[7].inner().clone());
        hooks(&m).set("QueuesPassed", move |_| {
            let s = inner.lock();
            seen.store(s.reservations + s.table.len(), Ordering::SeqCst);
        });
    }
    let m2 = m.clone();
    let call = std::thread::spawn(move || m2.shutdown(ZERO));
    assert!(super::tests::until(|| at
        .lock()
        .unwrap()
        .last()
        .is_some_and(|i| *i == index)));
    std::thread::sleep(Duration::from_millis(5));
    assert_eq!(*at.lock().unwrap().last().unwrap(), index);
    tx2.send(()).unwrap();
    let op = submit.join().unwrap().unwrap();
    let _ = call.join().unwrap();
    assert_eq!(seen.load(Ordering::SeqCst), 1);
    assert!(matches!(op.wait(T5), super::Waited::Done(_)));
}

#[test]
fn close_all_reopens_submits_and_shutdown_does_not() {
    let s = setup(&EqOptions::new(), 0);
    let _ = s.m.close_all(T5);
    let dfs = Dfs::connect_mock(s.m.clone()).unwrap();
    let f = dfs.create("/g").unwrap();
    let op = s.eq.write_at(&f, vec![1u8; 4], 0).unwrap();
    assert!(matches!(op.wait(T5), super::Waited::Done(_)));
    drop(f);
    let _ = s.m.shutdown(T5);
    shutting_down(s.eq.write_at(&s.f, vec![1u8; 4], 0));
    s.eq.close(T5).unwrap();
    assert_eq!(s.m.calls("daos_eq_destroy"), 1);
}

#[test]
fn busy_queue_shows_through_its_mount() {
    let m = backend();
    let base = still();
    let ca = Container::open_mock(m.clone(), &ContainerOptions::new("pool-a", "cont-a")).unwrap();
    let cb = Container::open_mock(m.clone(), &ContainerOptions::new("pool-b", "cont-b")).unwrap();
    let m1 = ca.mount_dfs().unwrap();
    let f = m1.create("/f").unwrap();
    let a = Eq::new_mock(m.clone(), &caller()).unwrap();
    let b = Eq::new_mock(m.clone(), &caller()).unwrap();
    let hold = m.hold_completions();
    let op = a.write_at(&f, vec![1u8; 4], 0).unwrap();
    let seen = Arc::new(AtomicUsize::new(0));
    {
        let seen = seen.clone();
        hooks(&m).record("BeforeItemStart", move |_| {
            if seen.fetch_add(1, Ordering::SeqCst) + 1 == 5 {
                testing::set_clock(Some(base + HOUR));
            }
        });
    }
    let (destroys, polls) = (m.calls("daos_eq_destroy"), m.calls("daos_eq_poll"));
    let r = m.close_all(T5);
    assert!(r.timed_out, "{r:?}");
    assert_eq!(r.remaining.mounts, 1, "{r:?}");
    assert_eq!(r.remaining.containers, 1, "{r:?}");
    assert_eq!(r.remaining.queues, 2, "{r:?}");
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
    assert!(cb.is_closed());
    assert_eq!(
        (m.calls("daos_eq_destroy"), m.calls("daos_eq_poll")),
        (destroys, polls)
    );
    testing::set_clock(None);
    drop(hold);
    assert!(matches!(op.wait(T5), super::Waited::Done(_)));
    drop((f, m1, a, b, ca));
}

/// Blocks while `armed` is set.
fn park_while(armed: &AtomicBool) {
    while armed.load(Ordering::SeqCst) {
        std::thread::park_timeout(Duration::from_millis(1));
    }
}

#[test]
fn close_all_runs_no_user_code() {
    let s = setup(&caller(), 16);
    let armed = Arc::new(AtomicBool::new(true));
    let ran = Arc::new(AtomicUsize::new(0));
    let waker = {
        let (armed, ran) = (armed.clone(), ran.clone());
        Counting::with(move || {
            ran.fetch_add(1, Ordering::SeqCst);
            park_while(&armed);
        })
    };
    let mut op = s.eq.read_at(&s.f, vec![0u8; 4], 0).unwrap();
    assert!(poll_once(&mut op, &waker).is_pending());
    let buf = {
        let (armed, ran) = (armed.clone(), ran.clone());
        TestBuf::new(vec![0u8; 4]).on_drop(move || {
            ran.fetch_add(1, Ordering::SeqCst);
            park_while(&armed);
        })
    };
    let c = buf.counts.clone();
    drop(s.eq.read_at(&s.f, buf, 0).unwrap());
    let polls = s.m.calls("daos_eq_poll");
    let r = s.m.close_all(Duration::from_millis(30));
    assert!(r.timed_out, "{r:?}");
    assert_eq!(s.m.calls("daos_eq_poll"), polls);
    assert_eq!(waker.wakes(), 0);
    assert_eq!(c.drops(), 0);
    assert_eq!(ran.load(Ordering::SeqCst), 0);
    armed.store(false, Ordering::SeqCst);
    assert_eq!(s.eq.poll(T5).unwrap(), 2);
    assert_eq!((waker.wakes(), c.drops()), (1, 1));
    assert!(op.is_done());
    polls_never_wait(&s.m);
}

#[test]
fn zero_timeout_only_reports() {
    let m = backend();
    let c = Container::open_mock(m.clone(), &ContainerOptions::new("p", "c")).unwrap();
    let d = c.mount_dfs().unwrap();
    let f = d.create("/f").unwrap();
    let idle = Eq::new_mock(m.clone(), &caller()).unwrap();
    let busy = Eq::new_mock(m.clone(), &caller()).unwrap();
    let hold = m.hold_completions();
    let op = busy.write_at(&f, vec![1u8; 4], 0).unwrap();
    let (calls, jobs, in_flight) = (seven(&m), submitted(&m), busy.in_flight());
    let r = m.close_all(ZERO);
    assert_eq!(seven(&m), calls);
    assert_eq!(submitted(&m), jobs);
    assert_eq!(busy.in_flight(), in_flight);
    assert!(!idle.is_closed() && !busy.is_closed());
    assert_eq!(r.remaining.queues, 2, "{r:?}");
    assert_eq!(r.remaining.mounts, 1, "{r:?}");
    assert!(r.timed_out && r.first_error.is_none(), "{r:?}");
    drop(hold);
    assert!(matches!(op.wait(T5), super::Waited::Done(_)));
    let _ = LIMIT;
    polls_never_wait(&m);
}
