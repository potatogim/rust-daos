// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Helpers of the cases of `src/eq`: a runner for one future, wakers that
//! count, and buffers that count their calls and their drops.

use std::future::Future;
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::Thread;

use super::buf::{IoBuf, IoBufMut};

/// A waker that counts its wakes and unparks the thread that made it.
pub(crate) struct Counting {
    pub(crate) wakes: AtomicUsize,
    thread: Thread,
    /// Run at every wake, on the waking thread.
    action: Mutex<Option<Box<dyn FnMut() + Send>>>,
}

impl Counting {
    pub(crate) fn new() -> Arc<Counting> {
        Arc::new(Counting {
            wakes: AtomicUsize::new(0),
            thread: std::thread::current(),
            action: Mutex::new(None),
        })
    }

    /// A waker that runs `f` at every wake.
    pub(crate) fn with(f: impl FnMut() + Send + 'static) -> Arc<Counting> {
        let c = Counting::new();
        *c.action.lock().unwrap() = Some(Box::new(f));
        c
    }

    pub(crate) fn waker(self: &Arc<Self>) -> Waker {
        Waker::from(Arc::clone(self))
    }

    pub(crate) fn wakes(&self) -> usize {
        self.wakes.load(Ordering::SeqCst)
    }
}

impl Wake for Counting {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
        let f = self.action.lock().unwrap().take();
        if let Some(mut f) = f {
            f();
            *self.action.lock().unwrap() = Some(f);
        }
        self.thread.unpark();
    }
}

/// Poll `f` once with `w`.
pub(crate) fn poll_once<F: Future + Unpin>(f: &mut F, w: &Arc<Counting>) -> Poll<F::Output> {
    let waker = w.waker();
    let mut cx = Context::from_waker(&waker);
    Pin::new(f).poll(&mut cx)
}

/// Run `f` to its end on this thread.
pub(crate) fn block_on<F: Future>(f: F) -> F::Output {
    let mut f = pin!(f);
    let w = Counting::new();
    let waker = w.waker();
    let mut cx = Context::from_waker(&waker);
    loop {
        if let Poll::Ready(v) = f.as_mut().poll(&mut cx) {
            return v;
        }
        std::thread::park();
    }
}

/// The counts of a [`TestBuf`].
#[derive(Default)]
pub(crate) struct BufCounts {
    pub(crate) len: AtomicUsize,
    pub(crate) is_empty: AtomicUsize,
    pub(crate) ptr: AtomicUsize,
    pub(crate) drops: AtomicUsize,
}

impl BufCounts {
    pub(crate) fn get(&self) -> (usize, usize, usize) {
        (
            self.len.load(Ordering::SeqCst),
            self.ptr.load(Ordering::SeqCst),
            self.is_empty.load(Ordering::SeqCst),
        )
    }

    pub(crate) fn drops(&self) -> usize {
        self.drops.load(Ordering::SeqCst)
    }
}

type Action = Box<dyn FnMut() + Send>;

/// A buffer that counts the calls of its methods and its drops, and runs
/// test actions inside `len`, the pointer methods and its destructor.
pub(crate) struct TestBuf {
    pub(crate) data: Vec<u8>,
    pub(crate) counts: Arc<BufCounts>,
    on_call: Mutex<Option<Action>>,
    on_drop: Option<Action>,
}

impl TestBuf {
    pub(crate) fn new(data: Vec<u8>) -> TestBuf {
        TestBuf {
            data,
            counts: Arc::default(),
            on_call: Mutex::new(None),
            on_drop: None,
        }
    }

    /// Run `f` inside `len` and inside the pointer methods.
    pub(crate) fn on_call(mut self, f: impl FnMut() + Send + 'static) -> TestBuf {
        self.on_call = Mutex::new(Some(Box::new(f)));
        self
    }

    /// Run `f` inside the destructor.
    pub(crate) fn on_drop(mut self, f: impl FnMut() + Send + 'static) -> TestBuf {
        self.on_drop = Some(Box::new(f));
        self
    }

    fn act(&self) {
        let f = self.on_call.lock().unwrap().take();
        if let Some(mut f) = f {
            f();
            *self.on_call.lock().unwrap() = Some(f);
        }
    }
}

impl Drop for TestBuf {
    fn drop(&mut self) {
        self.counts.drops.fetch_add(1, Ordering::SeqCst);
        if let Some(f) = self.on_drop.as_mut() {
            f();
        }
    }
}

// SAFETY: the bytes are those of the Vec, which does not change while the
// operation owns the value.
unsafe impl IoBuf for TestBuf {
    fn stable_ptr(&self) -> *const u8 {
        self.counts.ptr.fetch_add(1, Ordering::SeqCst);
        self.act();
        self.data.as_ptr()
    }
    fn len(&self) -> usize {
        self.counts.len.fetch_add(1, Ordering::SeqCst);
        self.act();
        self.data.len()
    }
    fn is_empty(&self) -> bool {
        self.counts.is_empty.fetch_add(1, Ordering::SeqCst);
        self.data.is_empty()
    }
}

// SAFETY: as above.
unsafe impl IoBufMut for TestBuf {
    fn stable_mut_ptr(&mut self) -> *mut u8 {
        self.counts.ptr.fetch_add(1, Ordering::SeqCst);
        self.act();
        self.data.as_mut_ptr()
    }
}
