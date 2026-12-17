// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! A queue and its operations in a fork child.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::sync_channel;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use super::buf::{IoBuf, IoBufMut};
use super::io_tests::setup;
use super::testing::{poll_once, Counting};
use super::tests::{backend, caller};
use super::{Eq, EqOptions, Waited};
use crate::error::Error;
use crate::fork::testing::{fork_child, rerun_alone, wait_child};

#[test]
fn queue_in_a_child() {
    if rerun_alone("eq::fork_tests::queue_in_a_child") {
        return;
    }
    let m = backend();
    let eq = Eq::new_mock(m.clone(), &caller()).unwrap();
    // The admission mutex of the queue and the registry lock are held by
    // other threads at the fork.
    let (held_tx, held_rx) = sync_channel(2);
    let (go_tx, go_rx) = sync_channel::<()>(0);
    let (go2_tx, go2_rx) = sync_channel::<()>(0);
    let q = eq.inner().clone();
    let a = std::thread::spawn(move || {
        let g = q.lock();
        held_tx.send(()).unwrap();
        let _ = go_rx.recv();
        drop(g);
    });
    let held2 = {
        let m = m.clone();
        let (tx, rx) = sync_channel(1);
        let t = std::thread::spawn(move || {
            let g = m.hold_registry_lock();
            tx.send(()).unwrap();
            let _ = go2_rx.recv();
            drop(g);
        });
        rx.recv().unwrap();
        t
    };
    held_rx.recv().unwrap();
    let pid = fork_child(|| {
        let forked = |r: &Result<(), Error>| matches!(r, Err(Error::Forked { .. }));
        if !forked(&eq.close(Duration::from_secs(1))) {
            return 1;
        }
        if !matches!(eq.poll(Duration::ZERO), Err(Error::Forked { .. })) {
            return 2;
        }
        if !matches!(
            Eq::new_mock(m.clone(), &EqOptions::new()),
            Err(Error::Forked { .. })
        ) {
            return 3;
        }
        let copy = eq.clone();
        if copy.is_closed() || copy.in_flight() != 0 || copy.abandoned() != 0 {
            return 4;
        }
        drop(copy);
        // The original goes as well.
        // SAFETY: a bitwise copy in the child's own memory; the value it was
        // read from is never used or dropped in the child, which ends with
        // _exit.
        let eq = unsafe { std::ptr::read(&eq) };
        drop(eq);
        0
    });
    assert_eq!(wait_child(pid, Duration::from_secs(30)), 0);
    drop(go_tx);
    drop(go2_tx);
    a.join().unwrap();
    held2.join().unwrap();
    eq.close(Duration::from_secs(5)).unwrap();
}

/// A buffer whose methods lock a mutex of the test; its counters are plain
/// atomics.
struct ForkBuf {
    data: Vec<u8>,
    lock: Arc<Mutex<()>>,
    calls: Arc<AtomicUsize>,
    drops: Arc<AtomicUsize>,
}

impl ForkBuf {
    fn touch(&self) {
        self.calls.fetch_add(1, Ordering::SeqCst);
        drop(self.lock.lock().unwrap());
    }
}

impl Drop for ForkBuf {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

// SAFETY: the bytes of the Vec, unchanged while an operation owns it.
unsafe impl IoBuf for ForkBuf {
    fn stable_ptr(&self) -> *const u8 {
        self.touch();
        self.data.as_ptr()
    }
    fn len(&self) -> usize {
        self.touch();
        self.data.len()
    }
    fn is_empty(&self) -> bool {
        self.touch();
        self.data.is_empty()
    }
}

// SAFETY: as above.
unsafe impl IoBufMut for ForkBuf {
    fn stable_mut_ptr(&mut self) -> *mut u8 {
        self.touch();
        self.data.as_mut_ptr()
    }
}

#[test]
fn operation_in_a_child() {
    if rerun_alone("eq::fork_tests::operation_in_a_child") {
        return;
    }
    let s = setup(&caller(), 64);
    let lock = Arc::new(Mutex::new(()));
    let calls = Arc::new(AtomicUsize::new(0));
    let inherited = Arc::new(AtomicUsize::new(0));
    let rejected = Arc::new(AtomicUsize::new(0));
    let buf = |drops: &Arc<AtomicUsize>| ForkBuf {
        data: vec![0u8; 8],
        lock: lock.clone(),
        calls: calls.clone(),
        drops: drops.clone(),
    };
    let hold = s.m.hold_completions();
    let op1 = s.eq.read_at(&s.f, buf(&inherited), 0).unwrap();
    let op2 = s.eq.read_at(&s.f, buf(&inherited), 8).unwrap();
    let op3 = s.eq.write_at(&s.f, buf(&inherited), 16).unwrap();
    calls.store(0, Ordering::SeqCst);
    // The admission mutex, one block's wait mutex, the registry lock and
    // the buffers' mutex are held by another thread at the fork.
    let (held_tx, held_rx) = sync_channel(1);
    let (go_tx, go_rx) = sync_channel::<()>(0);
    let holder = {
        let (q, block, m, lock) = (
            s.eq.inner().clone(),
            op3.block().unwrap(),
            s.m.clone(),
            lock.clone(),
        );
        std::thread::spawn(move || {
            let a = q.lock();
            let b = block.header().wait();
            let c = m.hold_registry_lock();
            let d = lock.lock().unwrap();
            held_tx.send(()).unwrap();
            let _ = go_rx.recv();
            drop((d, c, b, a));
        })
    };
    held_rx.recv().unwrap();
    let pid = fork_child(|| {
        match s.eq.read_at(&s.f, buf(&rejected), 0) {
            Err(r) if matches!(r.error, Error::Forked { .. }) => std::mem::forget(r.buf),
            _ => return 1,
        }
        match s.eq.write_at(&s.f, buf(&rejected), 0) {
            Err(r) if matches!(r.error, Error::Forked { .. }) => std::mem::forget(r.buf),
            _ => return 2,
        }
        if calls.load(Ordering::SeqCst) != 0 {
            return 3;
        }
        // SAFETY (all `ptr::read` below): bitwise copies in the child's own
        // memory; the values they were read from are never used or dropped
        // in the child, which ends with _exit.
        // A timeout registers nothing (the admission mutex is held), and
        // into_op removes nothing.
        unsafe { std::ptr::read(&op1) }
            .timeout(Duration::from_secs(10))
            .into_op()
            .abandon();
        let mut t = unsafe { std::ptr::read(&op1) }.timeout(Duration::ZERO);
        if !matches!(
            poll_once(&mut t, &Counting::new()),
            Poll::Ready(Waited::Lost(Error::Forked { .. }))
        ) {
            return 8;
        }
        drop(t);
        let copy = s.eq.clone();
        let mut op2 = unsafe { std::ptr::read(&op2) };
        if !matches!(
            poll_once(&mut op2, &Counting::new()),
            Poll::Ready(Err(Error::Forked { .. }))
        ) {
            return 4;
        }
        let op3 = unsafe { std::ptr::read(&op3) };
        if !matches!(op3.wait(Duration::ZERO), Waited::Lost(Error::Forked { .. })) {
            return 5;
        }
        let st = s.eq.stats();
        if st.submitted != 3 || st.in_flight != 3 || st.destroy_pending {
            return 6;
        }
        let eq = unsafe { std::ptr::read(&s.eq) };
        drop((eq, copy, op2));
        if inherited.load(Ordering::SeqCst) != 0 || rejected.load(Ordering::SeqCst) != 0 {
            return 7;
        }
        0
    });
    assert_eq!(wait_child(pid, Duration::from_secs(30)), 0);
    drop(go_tx);
    holder.join().unwrap();
    drop(hold);
    for op in [op1, op2] {
        assert!(matches!(op.wait(Duration::from_secs(5)), Waited::Done(_)));
    }
    assert!(matches!(op3.wait(Duration::from_secs(5)), Waited::Done(_)));
    assert_eq!(inherited.load(Ordering::SeqCst), 3);
}

#[test]
fn completion_hold_in_a_child() {
    if rerun_alone("eq::fork_tests::completion_hold_in_a_child") {
        return;
    }
    let m = backend();
    let hold = m.hold_completions();
    // The lock of the in-memory events is held by another thread at the
    // fork.
    let (held_tx, held_rx) = sync_channel(1);
    let (go_tx, go_rx) = sync_channel::<()>(0);
    let holder = {
        let m = m.clone();
        std::thread::spawn(move || m.hold_events_lock(held_tx, go_rx))
    };
    held_rx.recv().unwrap();
    let pid = fork_child(|| {
        // SAFETY: a bitwise copy in the child's own memory; the value it was
        // read from is never used or dropped in the child, which ends with
        // _exit.
        let h = unsafe { std::ptr::read(&hold) };
        if h.release_all() != 0 || h.release_one() || h.wait_held(1, Duration::ZERO) {
            return 1;
        }
        drop(h);
        0
    });
    assert_eq!(wait_child(pid, Duration::from_secs(30)), 0);
    drop(go_tx);
    holder.join().unwrap();
    drop(hold);
}

#[test]
fn submit_in_a_child_counts_nothing() {
    if rerun_alone("eq::fork_tests::submit_in_a_child_counts_nothing") {
        return;
    }
    let s = setup(&caller(), 16);
    let before = s.eq.stats();
    let pid = fork_child(|| {
        let r = s.eq.write_at(&s.f, &b"abcd"[..], 0);
        if !matches!(&r, Err(e) if matches!(e.error, Error::Forked { .. })) {
            return 1;
        }
        let st = s.eq.stats();
        if st.rejected != before.rejected || st.submitted != before.submitted {
            return 2;
        }
        0
    });
    assert_eq!(wait_child(pid, Duration::from_secs(30)), 0);
    let st = s.eq.stats();
    assert_eq!(
        (st.rejected, st.submitted),
        (before.rejected, before.submitted)
    );
}

/// A buffer whose methods must not be called.
struct Untouchable;

// SAFETY: never used for I/O; each method panics.
unsafe impl IoBuf for Untouchable {
    fn stable_ptr(&self) -> *const u8 {
        panic!("stable_ptr of a refused buffer")
    }
    fn len(&self) -> usize {
        panic!("len of a refused buffer")
    }
}

// SAFETY: as above.
unsafe impl IoBufMut for Untouchable {
    fn stable_mut_ptr(&mut self) -> *mut u8 {
        panic!("stable_mut_ptr of a refused buffer")
    }
}

#[test]
fn fork_child_refuses_object_submits() {
    if rerun_alone("eq::fork_tests::fork_child_refuses_object_submits") {
        return;
    }
    let s = super::obj_tests::asetup(&caller());
    let k = super::obj_tests::ksetup(&caller());
    let v = super::obj_tests::ssetup(&caller());
    let pid = fork_child(|| {
        let forked = |e: &Error| matches!(e, Error::Forked { .. });
        match s.eq.array_read_at(&s.byte, 0, Untouchable) {
            Err(r) if forked(&r.error) => {}
            _ => return 1,
        }
        match s.eq.array_write_at(&s.cells, 0, Untouchable) {
            Err(r) if forked(&r.error) => {}
            _ => return 2,
        }
        // The fork is found before the key is looked at.
        match k.eq.kv_get(&k.kv, "", Untouchable) {
            Err(r) if forked(&r.error) => {}
            _ => return 3,
        }
        match k.eq.kv_put(&k.kv, "", Untouchable) {
            Err(r) if forked(&r.error) => {}
            _ => return 4,
        }
        match k.eq.kv_remove(&k.kv, "a\0b") {
            Err(r) if forked(&r.error) => {}
            _ => return 5,
        }
        // The fork is found before the keys and the value are looked at.
        match v.eq.fetch_single(&v.int, b"short", b"", Untouchable) {
            Err(r) if forked(&r.error) => {}
            _ => return 6,
        }
        match v.eq.update_single(&v.int, b"", b"ak", Untouchable) {
            Err(r) if forked(&r.error) => {}
            _ => return 7,
        }
        0
    });
    assert_eq!(wait_child(pid, Duration::from_secs(30)), 0);
}
