// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Cases of the queue: creation, close, destroy and the registry lists.

use std::sync::atomic::Ordering;
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use super::queue::Life;
use super::{Eq, EqOptions, Reaper};
use crate::conn::support::{signal, wait, LIMIT, ZERO};
use crate::cont::{Container, ContainerOptions};
use crate::error::Error;
use crate::gate::testing;
use crate::mock::MemDfs;
use crate::sys::api::Raw;
use crate::Dfs;

const T5: Duration = Duration::from_secs(5);
const HOUR: Duration = Duration::from_secs(3600);

pub(crate) fn backend() -> Arc<MemDfs> {
    testing::clear();
    Arc::new(MemDfs::new())
}

pub(crate) fn caller() -> EqOptions {
    EqOptions::new().reaper(Reaper::Caller)
}

pub(crate) fn hooks(m: &MemDfs) -> &crate::conn::Hooks {
    &m.registry().hooks
}

pub(crate) fn submitted(m: &MemDfs) -> u64 {
    m.registry()
        .helper_made()
        .map_or(0, |h| h.stats().submitted.load(Ordering::SeqCst))
}

fn start_calls(m: &MemDfs) -> u64 {
    m.registry()
        .helper_made()
        .map_or(0, |h| h.stats().start_calls.load(Ordering::SeqCst))
}

pub(crate) fn orphans(m: &MemDfs) -> usize {
    m.registry().deferred.queues().orphans.len()
}

pub(crate) fn held(m: &MemDfs) -> usize {
    m.registry().deferred.queues().held.len()
}

pub(crate) fn destroys(m: &MemDfs) -> u64 {
    m.calls("daos_eq_destroy")
}

/// Wait until `f` holds, up to `LIMIT`.
pub(crate) fn until(f: impl Fn() -> bool) -> bool {
    let end = Instant::now() + LIMIT;
    while !f() {
        if Instant::now() >= end {
            return false;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    true
}

/// Give the helper a job of the test that captures nothing of the backend
/// and wait until it starts: the jobs queued before it have ended.
pub(crate) fn helper_reached(m: &MemDfs) {
    let (tx, rx) = sync_channel(1);
    let helper = m.registry().helper(m.stamp()).unwrap();
    assert!(helper
        .submit(Box::new(move || {
            let _ = tx.send(());
        }))
        .is_ok());
    wait(&rx);
}

/// A hook that signals `tx` and waits for `rx`.
pub(crate) fn stop_at(
    tx: SyncSender<()>,
    rx: Receiver<()>,
) -> impl FnMut(&dyn std::any::Any) + Send {
    move |_| {
        tx.send(()).unwrap();
        wait(&rx);
    }
}

/// A hook that signals `tx` once.
pub(crate) fn tell(tx: SyncSender<()>) -> impl FnMut(&dyn std::any::Any) + Send {
    move |_| {
        let _ = tx.try_send(());
    }
}

/// The events of the hooks a case reads, in order.
fn event_log(m: &MemDfs) -> Arc<Mutex<Vec<String>>> {
    let log = Arc::new(Mutex::new(Vec::new()));
    let h = hooks(m);
    {
        let log = log.clone();
        h.record("HelperItemStarted", move |a| {
            let (g, pass) = *a.downcast_ref::<(u64, u8)>().unwrap();
            log.lock().unwrap().push(format!("start {g} {pass}"));
        });
    }
    {
        let log = log.clone();
        h.record("AdmissionReopened", move |_| {
            log.lock().unwrap().push("reopened".into());
        });
    }
    {
        let log = log.clone();
        h.record("QueueDestroyCall", move |_| {
            log.lock().unwrap().push("destroy".into());
        });
    }
    {
        let log = log.clone();
        h.record("WorkTaken", move |_| {
            log.lock().unwrap().push("work".into());
        });
    }
    log
}

fn position(log: &[String], what: &str) -> usize {
    log.iter()
        .position(|l| l == what)
        .unwrap_or_else(|| panic!("{what} not in {log:?}"))
}

/// The first try of container `c` precedes the destroy, which follows the
/// reopening of admission.
fn destroy_after_the_call(log: &[String], c: &Container) {
    let first = position(log, &format!("start {} 1", c.generation()));
    let destroy = position(log, "destroy");
    let reopened = position(log, "reopened");
    assert!(first < destroy && reopened < destroy, "{log:?}");
}

/// A creation on another thread, paused inside `daos_eq_create`.
pub(crate) fn paused_creation(
    m: &Arc<MemDfs>,
    options: EqOptions,
) -> (crate::mock::PauseHandle, JoinHandle<Result<(), Error>>) {
    let pause = m.pause_next("daos_eq_create");
    let m2 = m.clone();
    let t = std::thread::spawn(move || Eq::new_mock(m2, &options).map(drop));
    assert!(pause.wait_entered(LIMIT));
    (pause, t)
}

/// A `close_all(timeout)` on another thread that shares this thread's
/// clock; returns once it waits for creations.
pub(crate) fn call_waiting(
    m: &Arc<MemDfs>,
    timeout: Duration,
    terminal: bool,
) -> JoinHandle<crate::CloseReport> {
    let (tx, rx) = signal();
    hooks(m).set("WaitingForCreations", tell(tx));
    let m2 = m.clone();
    let ctx = testing::context();
    let t = std::thread::spawn(move || {
        testing::adopt(ctx);
        if terminal {
            m2.shutdown(timeout)
        } else {
            m2.close_all(timeout)
        }
    });
    wait(&rx);
    t
}

/// Stand the clock of this thread still; returns the instant.
pub(crate) fn still() -> Instant {
    let t = Instant::now();
    testing::set_clock(Some(t));
    t
}

fn is_shutting_down(r: &Result<(), Error>) -> bool {
    matches!(r, Err(Error::ShuttingDown))
}

#[test]
fn options_are_validated() {
    let m = backend();
    #[allow(unused_mut)]
    let mut bad = vec![
        EqOptions::new().max_in_flight(0),
        EqOptions::new().reap_batch(0),
        EqOptions::new().poll_slice(Duration::ZERO),
        EqOptions::new().poll_slice(Duration::from_nanos(999)),
        EqOptions::new().poll_slice(Duration::MAX),
        EqOptions::new().thread_name("a\0b"),
    ];
    // A batch that does not fit the native count exists only where usize
    // is wider than u32.
    #[cfg(not(any(target_pointer_width = "16", target_pointer_width = "32")))]
    bad.push(EqOptions::new().reap_batch(u32::MAX as usize + 1));
    for o in bad {
        match Eq::new_mock(m.clone(), &o) {
            Err(Error::InvalidArgument(_)) => {}
            other => panic!("{o:?}: {other:?}"),
        }
    }
    assert_eq!(m.calls("daos_eq_create"), 0);
    let ok = EqOptions::new()
        .max_in_flight(1)
        .reap_batch(u32::MAX as usize)
        .poll_slice(Duration::from_micros(1))
        .thread_name("q");
    let eq = Eq::new_mock(m.clone(), &ok).unwrap();
    eq.close(T5).unwrap();
}

#[test]
fn bad_options_leave_the_backend_alone() {
    let m = backend();
    let r = Eq::new_mock(m.clone(), &EqOptions::new().max_in_flight(0));
    assert!(matches!(r, Err(Error::InvalidArgument(_))), "{r:?}");
    assert_eq!(m.calls("daos_init"), 0);
    assert_eq!(m.calls("dfs_init"), 0);
}

#[test]
fn queue_is_created_and_destroyed_once() {
    for mode in [Reaper::Thread, Reaper::Caller] {
        let m = backend();
        let threads = Arc::new(Mutex::new(Vec::new()));
        {
            let threads = threads.clone();
            hooks(&m).record("QueueDestroyCall", move |_| {
                let name = std::thread::current().name().map(str::to_string);
                threads.lock().unwrap().push(name);
            });
        }
        let eq = Eq::new_mock(m.clone(), &EqOptions::new().reaper(mode)).unwrap();
        assert_eq!(m.open_queues(), 1);
        assert_eq!(m.stats().queues_open, 1);
        let clone = eq.clone();
        eq.close(T5).unwrap();
        assert!(eq.is_closed() && clone.is_closed());
        assert_eq!(m.open_queues(), 0);
        assert_eq!(m.stats().queues_open, 0);
        assert_eq!(m.destroy_flags(), [0]);
        assert_eq!(*threads.lock().unwrap(), [Some("daos-helper".to_string())]);
        clone.close(T5).unwrap();
        eq.close(T5).unwrap();
        drop((eq, clone));
        assert_eq!(destroys(&m), 1);

        // Zero time: closed for good at once, destroyed afterwards.
        let second = Eq::new_mock(m.clone(), &EqOptions::new().reaper(mode)).unwrap();
        let _ = second.close(ZERO);
        assert!(second.is_closed());
        assert_eq!(second.inner().life(), Life::Closed);
        second.close(T5).unwrap();
        assert_eq!(destroys(&m), 2);
        assert_eq!(m.open_queues(), 0);
    }
}

#[test]
fn last_handle_drop_destroys_the_queue() {
    for mode in [Reaper::Thread, Reaper::Caller] {
        let m = backend();
        let eq = Eq::new_mock(m.clone(), &EqOptions::new().reaper(mode)).unwrap();
        let clone = eq.clone();
        drop(eq);
        assert_eq!(destroys(&m), 0);
        assert!(!clone.is_closed());
        drop(clone);
        assert!(until(|| destroys(&m) == 1 && m.stats().queues_open == 0));
        assert!(until(|| held(&m) == 0));
        assert_eq!(m.open_queues(), 0);
        assert_eq!(m.calls("daos_eq_poll"), 0);
    }
}

#[test]
fn idle_reaper_makes_no_native_call() {
    let m = backend();
    let idle = Arc::new(Mutex::new(0usize));
    {
        let idle = idle.clone();
        hooks(&m).record("ReaperIdle", move |_| *idle.lock().unwrap() += 1);
    }
    let eq = Eq::new_mock(m.clone(), &EqOptions::new()).unwrap();
    assert!(until(|| *idle.lock().unwrap() >= 1));
    // Wake it: it looks again and reports idle again.
    eq.inner().cv.notify_all();
    assert!(until(|| {
        eq.inner().cv.notify_all();
        *idle.lock().unwrap() >= 2
    }));
    assert_eq!(m.calls("daos_eq_poll"), 0);
    eq.close(T5).unwrap();
    assert_eq!(m.calls("daos_eq_poll"), 0);
}

#[test]
fn poll_needs_caller_mode() {
    let m = backend();
    let eq = Eq::new_mock(m.clone(), &EqOptions::new()).unwrap();
    assert!(matches!(eq.poll(ZERO), Err(Error::InvalidArgument(_))));
    let eq2 = Eq::new_mock(m.clone(), &caller()).unwrap();
    let calls = m.calls_total();
    let t = Instant::now();
    assert_eq!(eq2.poll(HOUR).unwrap(), 0);
    assert!(t.elapsed() < LIMIT);
    assert_eq!(m.calls_total(), calls);
}

#[test]
fn creation_errors() {
    let m = backend();
    m.fail_next("daos_eq_create", -1005);
    match Eq::new_mock(m.clone(), &EqOptions::new()) {
        Err(Error::Daos { op, .. }) => assert_eq!(op, "daos_eq_create"),
        other => panic!("{other:?}"),
    }
    assert_eq!(m.stats().queues_open, 0);
    assert_eq!(orphans(&m), 0);
    assert!(m
        .registry()
        .deferred
        .queues()
        .live
        .iter()
        .all(|w| w.strong_count() == 0));

    m.set_missing(Some(crate::sys::api::Group::Eq));
    assert!(matches!(
        Eq::new_mock(m.clone(), &EqOptions::new()),
        Err(Error::MissingSymbol { .. })
    ));
    let dfs = Dfs::connect_mock(m.clone()).unwrap();
    dfs.write("/f", b"x").unwrap();
    assert_eq!(dfs.read("/f").unwrap(), b"x");
    m.set_missing(None);

    super::reap::testing::fail_next_thread();
    match Eq::new_mock(m.clone(), &EqOptions::new()) {
        Err(Error::Unsupported { what }) => assert_eq!(what, "the event queue thread"),
        other => panic!("{other:?}"),
    }
    assert!(until(|| destroys(&m) == 1 && orphans(&m) == 0));
    assert_eq!(m.stats().queues_open, 0);
    assert_eq!(m.open_queues(), 0);
}

#[test]
fn queue_creation_and_admission() {
    let m = backend();
    m.shutdown(T5);
    assert!(matches!(
        Eq::new_mock(m.clone(), &EqOptions::new()),
        Err(Error::ShuttingDown)
    ));
    assert_eq!(m.calls("daos_eq_create"), 0);

    let m = backend();
    let seen = Arc::new(Mutex::new(None));
    {
        let seen = seen.clone();
        let w = Arc::downgrade(&m);
        hooks(&m).set("AfterSnapshot", move |_| {
            let m = w.upgrade().unwrap();
            *seen.lock().unwrap() = Some(orphans(&m));
        });
    }
    let (pause, creator) = paused_creation(&m, caller());
    let call = call_waiting(&m, T5, false);
    pause.release();
    assert!(is_shutting_down(&creator.join().unwrap()));
    let r = call.join().unwrap();
    assert_eq!(*seen.lock().unwrap(), Some(1));
    assert_eq!(r.remaining.queues, 1, "{r:?}");
    assert!(until(|| destroys(&m) == 1 && m.stats().queues_open == 0));
    assert_eq!(orphans(&m), 0);
    // The one job was the orphan job of the leaving call.
    assert_eq!(submitted(&m), 1);
}

#[test]
fn failed_creation_is_cleaned_up_after_the_call() {
    // a: caller mode; the creation fails while the call waits for it.
    {
        let m = backend();
        let c = Container::open_mock(m.clone(), &ContainerOptions::new("p", "c")).unwrap();
        let log = event_log(&m);
        let (pause, creator) = paused_creation(&m, caller());
        let call = call_waiting(&m, T5, false);
        pause.release();
        assert!(is_shutting_down(&creator.join().unwrap()));
        call.join().unwrap();
        assert!(until(|| destroys(&m) == 1 && orphans(&m) == 0));
        assert_eq!(m.stats().queues_open, 0);
        destroy_after_the_call(&log.lock().unwrap(), &c);
        // The job of the call and the orphan job of the leaving call.
        assert_eq!(submitted(&m), 2);
    }
    // b: close_all(ZERO) stopped after its snapshot; listed work exists.
    {
        let m = backend();
        let log = event_log(&m);
        let c = Container::open_mock(m.clone(), &ContainerOptions::new("p", "c")).unwrap();
        let d = c.mount_dfs().unwrap();
        m.registry().helper_fails.store(2, Ordering::SeqCst);
        for name in ["/a", "/b"] {
            let f = d.create(name).unwrap();
            let u = f.begin_use().unwrap();
            f.close().unwrap();
            drop(u);
        }
        assert_eq!(m.stats().deferred_pending, 2);
        let (pause, creator) = paused_creation(&m, caller());
        let (at_tx, at_rx) = signal();
        let (go_tx, go_rx) = signal();
        hooks(&m).set("AfterSnapshot", stop_at(at_tx, go_rx));
        let m2 = m.clone();
        let call = std::thread::spawn(move || m2.close_all(ZERO));
        wait(&at_rx);
        pause.release();
        assert!(is_shutting_down(&creator.join().unwrap()));
        go_tx.send(()).unwrap();
        call.join().unwrap();
        let releases = m.calls("dfs_release");
        let umounts = m.calls("dfs_umount");
        assert!(until(|| destroys(&m) == 1 && orphans(&m) == 0));
        helper_reached(&m);
        assert_eq!(m.stats().queues_open, 0);
        assert!(!log.lock().unwrap().contains(&"work".to_string()));
        assert_eq!(m.calls("dfs_release"), releases);
        assert_eq!(m.calls("dfs_umount"), umounts);
        assert_eq!(m.stats().deferred_pending, 2);
        drop((d, c));
        // The listed work goes with a later close of everything.
        let r = m.close_all(T5);
        assert!(r.first_error.is_none() && !r.timed_out, "{r:?}");
        assert_eq!(m.stats().deferred_pending, 0);
    }
    // c: two overlapping calls.
    {
        let m = backend();
        let (pause, creator) = paused_creation(&m, caller());
        let first = call_waiting(&m, T5, false);
        let second = call_waiting(&m, T5, false);
        let (at_tx, at_rx) = signal();
        let (go_tx, go_rx) = signal();
        // The first call to arrive is held; the second finds the other hook.
        hooks(&m).set("AfterSnapshot", stop_at(at_tx, go_rx));
        hooks(&m).set("AfterSnapshot", |_| {});
        pause.release();
        assert!(is_shutting_down(&creator.join().unwrap()));
        wait(&at_rx);
        // One call is held; the other leaves.
        let mut calls = vec![first, second];
        let left = loop {
            if let Some(i) = calls.iter().position(|t| t.is_finished()) {
                break calls.remove(i);
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        left.join().unwrap();
        assert_eq!(destroys(&m), 0);
        assert_eq!(submitted(&m), 0);
        assert_eq!(orphans(&m), 1);
        go_tx.send(()).unwrap();
        calls.pop().unwrap().join().unwrap();
        assert!(until(|| destroys(&m) == 1 && orphans(&m) == 0));
        assert_eq!(submitted(&m), 1);
    }
    // d: thread mode; the reaper of the queue ends while the call runs.
    {
        let m = backend();
        let c = Container::open_mock(m.clone(), &ContainerOptions::new("p", "c")).unwrap();
        let log = event_log(&m);
        let (left_tx, left_rx) = signal();
        hooks(&m).set("ReaperLeft", tell(left_tx));
        let (pause, creator) = paused_creation(&m, EqOptions::new());
        let (at_tx, at_rx) = signal();
        let (go_tx, go_rx) = signal();
        hooks(&m).set("AfterSnapshot", stop_at(at_tx, go_rx));
        let call = call_waiting(&m, T5, false);
        pause.release();
        assert!(is_shutting_down(&creator.join().unwrap()));
        wait(&at_rx);
        wait(&left_rx);
        assert_eq!(destroys(&m), 0);
        assert_eq!(submitted(&m), 0);
        assert_eq!(orphans(&m), 1);
        go_tx.send(()).unwrap();
        call.join().unwrap();
        assert!(until(|| destroys(&m) == 1 && orphans(&m) == 0));
        assert_eq!(m.stats().queues_open, 0);
        destroy_after_the_call(&log.lock().unwrap(), &c);
    }
    // e: two cleanup jobs run with the queue listed and a call running.
    {
        let m = backend();
        let c = Container::open_mock(m.clone(), &ContainerOptions::new("p", "c")).unwrap();
        let d = c.mount_dfs().unwrap();
        let log = event_log(&m);
        let f1 = d.create("/a").unwrap();
        let u1 = f1.begin_use().unwrap();
        f1.close().unwrap();
        let release = m.pause_next("dfs_release");
        drop(u1);
        assert!(release.wait_entered(LIMIT));
        let f2 = d.create("/b").unwrap();
        let u2 = f2.begin_use().unwrap();
        f2.close().unwrap();
        drop(u2);
        let (pause, creator) = paused_creation(&m, caller());
        let (at_tx, at_rx) = signal();
        let (go_tx, go_rx) = signal();
        hooks(&m).set("AfterSnapshot", stop_at(at_tx, go_rx));
        let call = call_waiting(&m, T5, false);
        pause.release();
        assert!(is_shutting_down(&creator.join().unwrap()));
        wait(&at_rx);
        release.release();
        helper_reached(&m);
        assert_eq!(destroys(&m), 0);
        assert_eq!(orphans(&m), 1);
        go_tx.send(()).unwrap();
        call.join().unwrap();
        assert!(until(|| destroys(&m) == 1 && orphans(&m) == 0));
        assert_eq!(m.stats().queues_open, 0);
        destroy_after_the_call(&log.lock().unwrap(), &c);
        drop(d);
    }
}

#[test]
fn refused_orphan_request_is_tried_again() {
    let m = backend();
    let (pause, creator) = paused_creation(&m, caller());
    let (at_tx, at_rx) = signal();
    let (go_tx, go_rx) = signal();
    hooks(&m).set("AfterSnapshot", stop_at(at_tx, go_rx));
    let call = call_waiting(&m, T5, true);
    m.registry().helper_fails.store(1, Ordering::SeqCst);
    pause.release();
    assert!(is_shutting_down(&creator.join().unwrap()));
    wait(&at_rx);
    assert_eq!(start_calls(&m), 0);
    go_tx.send(()).unwrap();
    call.join().unwrap();
    assert_eq!(start_calls(&m), 1);
    assert_eq!(destroys(&m), 0);
    assert_eq!(orphans(&m), 1);
    assert_eq!(m.stats().queues_open, 1);
    let r = m.shutdown(T5);
    assert!(r.first_error.is_none(), "{r:?}");
    assert!(until(|| destroys(&m) == 1 && orphans(&m) == 0));
    assert_eq!(m.stats().queues_open, 0);
    assert_eq!(submitted(&m), 1);
    helper_reached(&m);
    let weak = Arc::downgrade(&m);
    drop(m);
    assert!(weak.upgrade().is_none());
}

#[test]
fn orphan_destroys_start_one_at_a_time() {
    let m = backend();
    let log = event_log(&m);
    let (pause_a, a) = paused_creation(&m, caller());
    let (pause_b, b) = paused_creation(&m, caller());
    let destroy = m.pause_next("daos_eq_destroy");
    let call = call_waiting(&m, T5, false);
    pause_a.release();
    pause_b.release();
    assert!(is_shutting_down(&a.join().unwrap()));
    assert!(is_shutting_down(&b.join().unwrap()));
    call.join().unwrap();
    assert!(destroy.wait_entered(LIMIT));
    assert_eq!(orphans(&m), 2);
    let c = Container::open_mock(m.clone(), &ContainerOptions::new("p", "c")).unwrap();
    let m2 = m.clone();
    let second = std::thread::spawn(move || m2.close_all(T5));
    assert!(until(|| submitted(&m) == 2));
    destroy.release();
    second.join().unwrap();
    assert!(until(|| destroys(&m) == 2 && orphans(&m) == 0));
    assert_eq!(m.stats().queues_open, 0);
    let log = log.lock().unwrap().clone();
    let first_try = position(&log, &format!("start {} 1", c.generation()));
    let destroys_at: Vec<usize> = log
        .iter()
        .enumerate()
        .filter(|(_, l)| *l == "destroy")
        .map(|(i, _)| i)
        .collect();
    assert_eq!(destroys_at.len(), 2, "{log:?}");
    assert!(first_try < destroys_at[1], "{log:?}");
    let reopened = log.iter().rposition(|l| l == "reopened").unwrap();
    assert!(reopened < destroys_at[1], "{log:?}");
}

#[test]
fn failed_creation_without_a_running_call() {
    let m = backend();
    super::reap::testing::fail_next_thread();
    assert!(matches!(
        Eq::new_mock(m.clone(), &EqOptions::new()),
        Err(Error::Unsupported { .. })
    ));
    assert!(until(|| destroys(&m) == 1 && orphans(&m) == 0));
    assert_eq!(submitted(&m), 1);

    let m = backend();
    let (pause, creator) = paused_creation(&m, caller());
    let r = m.close_all(ZERO);
    assert_eq!(r.remaining.queues, 0, "{r:?}");
    assert_eq!(r.pending_creations, 1);
    assert!(r.timed_out && r.first_error.is_none());
    let helper = m.registry().helper(m.stamp()).unwrap();
    let hold = helper.hold_queue_elsewhere();
    pause.release();
    assert!(until(|| orphans(&m) == 1));
    assert_eq!(m.stats().queues_open, 1);
    assert_eq!(destroys(&m), 0);
    drop(hold);
    assert!(is_shutting_down(&creator.join().unwrap()));
    assert!(until(|| destroys(&m) == 1 && orphans(&m) == 0));
    assert_eq!(m.stats().queues_open, 0);
}

#[test]
fn concurrent_closes_reopen_only_once_all_gave_up() {
    let m = backend();
    let base = still();
    let eq = Eq::new_mock(m.clone(), &caller()).unwrap();
    eq.inner().reserve();
    let closer = |t: Duration| {
        let eq = eq.clone();
        let ctx = testing::context();
        std::thread::spawn(move || {
            testing::adopt(ctx);
            eq.close(t)
        })
    };
    let short = closer(T5);
    let long = closer(2 * T5);
    assert!(until(|| eq.inner().life() == Life::Draining(2)));
    testing::set_clock(Some(base + T5 + Duration::from_millis(1)));
    match short.join().unwrap() {
        Err(Error::Busy {
            async_in_flight, ..
        }) => assert_eq!(async_in_flight, 1),
        other => panic!("{other:?}"),
    }
    assert_eq!(eq.inner().life(), Life::Draining(1));
    testing::set_clock(Some(base + HOUR));
    match long.join().unwrap() {
        Err(Error::Busy {
            async_in_flight, ..
        }) => assert_eq!(async_in_flight, 1),
        other => panic!("{other:?}"),
    }
    assert_eq!(eq.inner().life(), Life::Open);
    assert!(!eq.is_closed());

    // The reservation goes while both wait: both close.
    let a = closer(T5);
    let b = closer(2 * T5);
    assert!(until(|| eq.inner().life() == Life::Draining(2)));
    eq.inner().unreserve();
    a.join().unwrap().unwrap();
    b.join().unwrap().unwrap();
    assert!(eq.is_closed());
    assert_eq!(destroys(&m), 1);
}

#[test]
fn destroy_outcomes() {
    let m = backend();
    let eq = Eq::new_mock(m.clone(), &caller()).unwrap();
    m.fail_next("daos_eq_destroy", -1003);
    let failed = |r: Result<(), Error>| {
        matches!(
            r,
            Err(Error::Daos {
                op: "daos_eq_destroy",
                ..
            })
        )
    };
    assert!(failed(eq.close(T5)));
    assert!(eq.is_closed());
    assert_eq!(m.stats().queues_leaked, 1);
    assert_eq!(m.stats().queues_open, 1);
    assert!(failed(eq.close(T5)));
    assert_eq!(destroys(&m), 1);
    assert_eq!(m.close_all(ZERO).remaining.queues, 1);
    drop(eq);
    assert_eq!(m.close_all(ZERO).remaining.queues, 1);
    helper_reached(&m);
    assert_eq!(destroys(&m), 1);

    // The same figure while the destroy runs, failing and succeeding.
    for fails in [true, false] {
        let m = backend();
        let eq = Eq::new_mock(m.clone(), &caller()).unwrap();
        let pause = m.pause_next("daos_eq_destroy");
        if fails {
            m.fail_next("daos_eq_destroy", -1003);
        }
        let eq2 = eq.clone();
        let closer = std::thread::spawn(move || eq2.close(T5));
        assert!(pause.wait_entered(LIMIT));
        let m2 = m.clone();
        let during = std::thread::spawn(move || m2.close_all(ZERO))
            .join()
            .unwrap();
        assert_eq!(during.remaining.queues, 1);
        assert_eq!(m.stats().queue_destroys_pending, 1);
        pause.release();
        assert_eq!(failed(closer.join().unwrap()), fails);
        assert_eq!(m.close_all(ZERO).remaining.queues, usize::from(fails));
        assert_eq!(m.stats().queue_destroys_pending, 0);
        drop(eq);
    }
}

#[test]
fn failed_destroy_does_not_keep_the_backend() {
    let m = backend();
    let eq = Eq::new_mock(m.clone(), &caller()).unwrap();
    let pause = m.pause_next("daos_eq_destroy");
    m.fail_next("daos_eq_destroy", -1003);
    let inner = Arc::downgrade(eq.inner());
    drop(eq);
    assert!(pause.wait_entered(LIMIT));
    assert!(inner.upgrade().unwrap().life() == Life::Closed);
    assert_eq!(held(&m), 1);
    pause.release();
    helper_reached(&m);
    assert_eq!(held(&m), 0);
    assert_eq!(m.stats().queues_leaked, 1);
    assert_eq!(m.stats().queues_open, 1);
    assert!(inner.upgrade().is_none());
    let weak = Arc::downgrade(&m);
    drop(m);
    assert!(weak.upgrade().is_none());
}

#[test]
fn close_reports_a_destroy_that_has_not_ended() {
    let m = backend();
    let base = still();
    let eq = Eq::new_mock(m.clone(), &caller()).unwrap();
    let pause = m.pause_next("daos_eq_destroy");
    let eq2 = eq.clone();
    let ctx = testing::context();
    let closer = std::thread::spawn(move || {
        testing::adopt(ctx);
        eq2.close(T5)
    });
    assert!(pause.wait_entered(LIMIT));
    testing::set_clock(Some(base + HOUR));
    match closer.join().unwrap() {
        Err(Error::TimedOut { op }) => assert_eq!(op, "daos_eq_destroy"),
        other => panic!("{other:?}"),
    }
    assert_eq!(m.stats().queue_destroys_pending, 1);
    pause.release();
    testing::set_clock(None);
    eq.close(T5).unwrap();
    assert_eq!(m.stats().queue_destroys_pending, 0);
    assert_eq!(destroys(&m), 1);
}

#[test]
fn destroy_is_kept_when_no_thread_can_run_it() {
    let m = backend();
    let eq = Eq::new_mock(m.clone(), &caller()).unwrap();
    m.registry().helper_fails.store(1, Ordering::SeqCst);
    match eq.close(T5) {
        Err(Error::Unsupported { what }) => assert_eq!(what, "the helper thread"),
        other => panic!("{other:?}"),
    }
    assert_eq!(destroys(&m), 0);
    eq.close(T5).unwrap();
    assert_eq!(destroys(&m), 1);

    let m = backend();
    let eq = Eq::new_mock(m.clone(), &caller()).unwrap();
    let other = Eq::new_mock(m.clone(), &caller()).unwrap();
    m.registry().helper_fails.store(1, Ordering::SeqCst);
    drop(eq);
    assert_eq!(destroys(&m), 0);
    assert_eq!(held(&m), 1);
    assert_eq!(m.stats().queues_open, 2);
    assert_eq!(m.close_all(ZERO).remaining.queues, 2);
    other.close(T5).unwrap();
    assert!(until(|| destroys(&m) == 2 && held(&m) == 0));
    assert_eq!(m.stats().queues_open, 0);
}

#[test]
fn closer_learns_of_a_refused_request_made_by_the_reaper() {
    let m = backend();
    let eq = Eq::new_mock(m.clone(), &EqOptions::new()).unwrap();
    let (at_tx, at_rx) = signal();
    let (go_tx, go_rx) = signal();
    hooks(&m).set("ReaperLeaves", stop_at(at_tx, go_rx));
    let eq2 = eq.clone();
    let (done_tx, done_rx) = sync_channel(1);
    let closer = std::thread::spawn(move || done_tx.send(eq2.close(Duration::MAX)).unwrap());
    wait(&at_rx);
    m.registry().helper_fails.store(1, Ordering::SeqCst);
    go_tx.send(()).unwrap();
    let result = done_rx.recv_timeout(T5).expect("the close never returned");
    closer.join().unwrap();
    match result {
        Err(Error::Unsupported { what }) => assert_eq!(what, "the helper thread"),
        other => panic!("{other:?}"),
    }
    assert!(eq.inner().destroy_not_started());
    eq.close(T5).unwrap();
    assert_eq!(destroys(&m), 1);
}

#[test]
fn remaining_counts_open_queues() {
    let m = backend();
    let a = Eq::new_mock(m.clone(), &EqOptions::new()).unwrap();
    let b = Eq::new_mock(m.clone(), &caller()).unwrap();
    let c = Eq::new_mock(m.clone(), &EqOptions::new()).unwrap();
    c.close(T5).unwrap();
    let calls = m.calls_total();
    let jobs = submitted(&m);
    for t in [T5, ZERO] {
        let r = m.close_all(t);
        assert_eq!(r.remaining.queues, 2, "{r:?}");
        assert_eq!(m.stats().queues_open, 2);
        assert!(r.first_error.is_none() && !r.timed_out, "{r:?}");
    }
    assert_eq!(m.calls_total(), calls);
    assert_eq!(submitted(&m), jobs);
    assert!(!a.is_closed() && !b.is_closed());
    a.close(T5).unwrap();
    b.close(T5).unwrap();
}

#[test]
fn queue_creation_is_counted_under_the_admission_check() {
    let m = backend();
    let (at_tx, at_rx) = signal();
    let (go_tx, go_rx) = signal();
    hooks(&m).set("QueueAdmitted", stop_at(at_tx, go_rx));
    let m2 = m.clone();
    let creator = std::thread::spawn(move || Eq::new_mock(m2, &caller()).map(drop));
    wait(&at_rx);
    assert!(!m.registry().lock_is_free());
    go_tx.send(()).unwrap();
    creator.join().unwrap().unwrap();

    let (pause, creator) = paused_creation(&m, caller());
    let past = Arc::new(Mutex::new(false));
    {
        let past = past.clone();
        hooks(&m).set("AfterSnapshot", move |_| *past.lock().unwrap() = true);
    }
    let call = call_waiting(&m, T5, true);
    assert!(!*past.lock().unwrap());
    pause.release();
    assert!(is_shutting_down(&creator.join().unwrap()));
    call.join().unwrap();
    assert!(*past.lock().unwrap());
}

#[test]
fn queue_of_a_failed_creation_is_listed_before_the_count_drops() {
    let m = backend();
    let (pause, creator) = paused_creation(&m, caller());
    let seen = Arc::new(Mutex::new(None));
    {
        let seen = seen.clone();
        let w = Arc::downgrade(&m);
        hooks(&m).set("QueueCountDown", move |_| {
            let m = w.upgrade().unwrap();
            let lists = m.registry().deferred.queues();
            let q = lists
                .orphans
                .first()
                .map(|q| (q.is_orphan(), q.life() == Life::Closed));
            drop(lists);
            let open = m.registry().gauges.queues_open.load(Ordering::SeqCst);
            *seen.lock().unwrap() = Some((q, open));
        });
    }
    let call = call_waiting(&m, T5, false);
    pause.release();
    assert!(is_shutting_down(&creator.join().unwrap()));
    call.join().unwrap();
    assert_eq!(*seen.lock().unwrap(), Some((Some((true, true)), 1)));
    assert!(until(|| destroys(&m) == 1));
}

#[test]
fn queue_types_keep_their_auto_traits() {
    fn traits<T: Send + Sync + Clone + std::fmt::Debug + 'static>() {}
    traits::<Eq>();
    traits::<EqOptions>();
    traits::<Reaper>();
    fn copy<T: Copy + PartialEq + Default>() {}
    copy::<Reaper>();
    let _ = format!("{:?}", EqOptions::default());
}
