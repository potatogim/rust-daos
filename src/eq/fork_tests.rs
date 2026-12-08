// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! A queue in a fork child.

use std::sync::mpsc::sync_channel;
use std::time::Duration;

use super::tests::{backend, caller};
use super::{Eq, EqOptions};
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
