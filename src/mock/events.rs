// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Event queues and events of the in-memory backend (features `mock` and
//! `eq`).
//!
//! The backend writes its own record into the private space of every event
//! it initialised: status, queue, own address and a canary. An operation
//! with an event is checked when it is submitted; its I/O runs when it
//! completes, at the next poll of its queue by default, so a buffer or block
//! freed too early is touched after it was freed. Uses the library would
//! assert on or that would corrupt its memory panic with the rule that was
//! broken.

use std::collections::{HashMap, HashSet, VecDeque};
use std::os::raw::{c_int, c_uint};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use super::daos::{DER_BUSY, DER_INVAL, DER_NONEXIST, DER_NO_PERM};
use crate::fork::Stamp;
use crate::sys::{daos_event_t, DAOS_EQR_COMPLETED, DAOS_EQR_WAITING};

/// `DER_UNINIT`: `daos_eq_create` before `daos_init`.
pub(super) const DER_UNINIT: c_int = 1015;

const CANARY: u64 = 0x6d65_6d65_7665_6e74;
const READY: u64 = 1;
const RUNNING: u64 = 2;
const COMPLETED: u64 = 3;

/// The record of the backend in an event.
///
/// # Safety
///
/// `ev` is an event of the caller, alive for the call.
unsafe fn record<'a>(ev: *mut daos_event_t) -> &'a mut [u64; 20] {
    // SAFETY: as the caller promises.
    unsafe { &mut (*ev).ev_private.space }
}

/// The order in which the operations that are let go complete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionOrder {
    /// In the order of their submits.
    Fifo,
    /// Newest first.
    Lifo,
    /// A shuffle from the seed.
    Random(u64),
}

/// The work of an operation with an event, run when it completes: the
/// function and its arguments, pointers as addresses. The body of the
/// blocking call runs then, and its result is the error of the event.
pub(super) struct Pending {
    pub(super) op: &'static str,
    pub(super) args: [u64; 4],
    pub(super) partial: Option<(u64, c_int)>,
    /// `fail_completion`: the result, without running the body.
    fixed: Option<c_int>,
    released: bool,
}

impl Pending {
    /// The result set by `fail_completion`, which replaces the body.
    #[cfg(all(test, feature = "mock"))]
    pub(super) fn fixed(&self) -> Option<c_int> {
        self.fixed
    }

    pub(super) fn new(op: &'static str, args: [u64; 4], partial: Option<(u64, c_int)>) -> Pending {
        Pending {
            op,
            args,
            partial,
            fixed: None,
            released: false,
        }
    }
}

#[derive(Default)]
struct Queue {
    running: Vec<usize>,
    completed: VecDeque<usize>,
    inited: HashSet<usize>,
    pending: HashMap<usize, Pending>,
    inside: usize,
}

struct Shared {
    queues: HashMap<u64, Queue>,
    next: u64,
    holds: usize,
    order: CompletionOrder,
    rng: u64,
    inline: bool,
    unlaunched: HashMap<String, c_int>,
    fail_completion: HashMap<String, c_int>,
    // What the unit tests read; kept only in their build.
    #[cfg(all(test, feature = "mock"))]
    max_inside: usize,
    #[cfg(all(test, feature = "mock"))]
    polls: Vec<(c_int, i64, c_uint)>,
    #[cfg(all(test, feature = "mock"))]
    destroy_flags: Vec<u64>,
    /// Each launch: the function, the address of its event and the queue
    /// that event was initialised on.
    #[cfg(all(test, feature = "mock"))]
    launches: Vec<(String, usize, u64)>,
    /// Set while a thread outside the queues completes the operations.
    #[cfg(all(test, feature = "mock"))]
    outside: Option<Arc<Outside>>,
}

/// The one place where a launch hands its operation to the completing
/// thread of [`MemDfs::complete_outside`](super::MemDfs): the queue, the
/// address of the event and the work.
#[cfg(all(test, feature = "mock"))]
#[derive(Default)]
pub(super) struct Outside {
    /// The operation handed over, and whether the thread is to stop.
    m: Mutex<(Option<Job>, bool)>,
    cv: Condvar,
}

/// The queue, the address of the event and the work of one operation.
#[cfg(all(test, feature = "mock"))]
pub(super) type Job = (u64, usize, Pending);

#[cfg(all(test, feature = "mock"))]
impl Outside {
    fn fill(&self, job: Job) {
        let mut g = self.m.lock().unwrap_or_else(|e| e.into_inner());
        assert!(g.0.is_none(), "one operation at a time completes outside");
        g.0 = Some(job);
        self.cv.notify_all();
    }

    /// The next operation, or `None` once `stop` was called.
    pub(super) fn take(&self) -> Option<Job> {
        let mut g = self.m.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(job) = g.0.take() {
                return Some(job);
            }
            if g.1 {
                return None;
            }
            g = self.cv.wait(g).unwrap_or_else(|e| e.into_inner());
        }
    }

    pub(super) fn stop(&self) {
        self.m.lock().unwrap_or_else(|e| e.into_inner()).1 = true;
        self.cv.notify_all();
    }
}

/// The queues of one backend.
pub(super) struct Events {
    m: Mutex<Shared>,
    cv: Condvar,
}

impl Default for Events {
    fn default() -> Self {
        Events {
            m: Mutex::new(Shared {
                queues: HashMap::new(),
                next: 0,
                holds: 0,
                order: CompletionOrder::Fifo,
                rng: 0,
                inline: false,
                unlaunched: HashMap::new(),
                fail_completion: HashMap::new(),
                #[cfg(all(test, feature = "mock"))]
                max_inside: 0,
                #[cfg(all(test, feature = "mock"))]
                polls: Vec::new(),
                #[cfg(all(test, feature = "mock"))]
                destroy_flags: Vec::new(),
                #[cfg(all(test, feature = "mock"))]
                launches: Vec::new(),
                #[cfg(all(test, feature = "mock"))]
                outside: None,
            }),
            cv: Condvar::new(),
        }
    }
}

/// The I/O of a completing operation.
pub(super) type Io<'a> = &'a dyn Fn(&Pending) -> c_int;

impl Events {
    fn lock(&self) -> MutexGuard<'_, Shared> {
        self.m.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// `daos_eq_create`: a new queue; its cookie.
    pub(super) fn create(&self) -> u64 {
        let mut sh = self.lock();
        sh.next += 1;
        let cookie = 0xe9_0000_0000 + sh.next;
        sh.queues.insert(cookie, Queue::default());
        cookie
    }

    /// `daos_eq_destroy`.
    pub(super) fn destroy(&self, cookie: u64, flags: c_int) -> c_int {
        let mut sh = self.lock();
        #[cfg(all(test, feature = "mock"))]
        sh.destroy_flags.push(flags as u64);
        let Some(q) = sh.queues.get(&cookie) else {
            return -DER_NONEXIST;
        };
        if flags != 0 && !q.running.is_empty() {
            panic!("daos_eq_destroy with the force flag while events run");
        }
        if !q.running.is_empty() || !q.completed.is_empty() {
            return -DER_BUSY;
        }
        if !q.inited.is_empty() {
            panic!("daos_eq_destroy while an event of the queue is initialised");
        }
        sh.queues.remove(&cookie);
        0
    }

    /// Queues created and not destroyed.
    pub(super) fn open(&self) -> usize {
        self.lock().queues.len()
    }

    /// The flags of every destroy.
    #[cfg(all(test, feature = "mock"))]
    pub(super) fn destroy_flags(&self) -> Vec<u64> {
        self.lock().destroy_flags.clone()
    }

    /// Operations running, and completed and not reaped, of every queue.
    pub(super) fn queued(&self) -> (usize, usize) {
        let sh = self.lock();
        sh.queues.values().fold((0, 0), |(r, c), q| {
            (r + q.running.len(), c + q.completed.len())
        })
    }

    /// The arguments of every `daos_eq_poll`: wait_running, timeout and
    /// the number of events.
    #[cfg(all(test, feature = "mock"))]
    pub(super) fn polls(&self) -> Vec<(c_int, i64, c_uint)> {
        self.lock().polls.clone()
    }

    /// The greatest number of threads seen inside one poll.
    #[cfg(all(test, feature = "mock"))]
    pub(super) fn max_inside(&self) -> usize {
        self.lock().max_inside
    }

    /// Hold the lock of the events until `go` is dropped or sends;
    /// `held` is told once it is held.
    #[cfg(all(test, feature = "mock"))]
    pub(super) fn hold_lock(
        &self,
        held: std::sync::mpsc::SyncSender<()>,
        go: std::sync::mpsc::Receiver<()>,
    ) {
        let g = self.lock();
        held.send(()).unwrap();
        let _ = go.recv();
        drop(g);
    }

    pub(super) fn set_order(&self, order: CompletionOrder) {
        let mut sh = self.lock();
        sh.order = order;
        if let CompletionOrder::Random(seed) = order {
            sh.rng = seed | 1;
        }
    }

    /// Every launch so far: function, event address, queue.
    #[cfg(all(test, feature = "mock"))]
    pub(super) fn launches(&self) -> Vec<(String, usize, u64)> {
        self.lock().launches.clone()
    }

    pub(super) fn set_inline(&self, yes: bool) {
        self.lock().inline = yes;
    }

    pub(super) fn fail_completion(&self, op: &str, rc: c_int) {
        self.lock().fail_completion.insert(op.to_string(), rc);
    }

    pub(super) fn leave_unlaunched(&self, op: &str, rc: c_int) {
        self.lock().unlaunched.insert(op.to_string(), rc);
    }

    /// The queue and status of an event this backend initialised; panics
    /// on an event it does not know at this address.
    fn check(ev: *mut daos_event_t, what: &str) -> (u64, u64) {
        // SAFETY: the caller's event.
        let r = unsafe { record(ev) };
        if r[3] != CANARY {
            panic!("{what} of an event that is not initialised or was finalised");
        }
        if r[2] != ev as u64 {
            panic!("{what} of an event at another address than it was initialised at");
        }
        (r[1], r[0])
    }

    /// `daos_event_init`.
    pub(super) fn init(&self, ev: *mut daos_event_t, cookie: u64) -> c_int {
        let mut sh = self.lock();
        // SAFETY: the caller's event.
        let r = unsafe { record(ev) };
        if r[3] == CANARY && r[0] == RUNNING && r[2] == ev as u64 {
            panic!("daos_event_init of a running event");
        }
        let Some(q) = sh.queues.get_mut(&cookie) else {
            return -DER_NONEXIST;
        };
        // SAFETY: the caller's event.
        unsafe { *ev = daos_event_t::zeroed() };
        // SAFETY: as above.
        let r = unsafe { record(ev) };
        r[0] = READY;
        r[1] = cookie;
        r[2] = ev as u64;
        r[3] = CANARY;
        q.inited.insert(ev as usize);
        0
    }

    /// `daos_event_fini`.
    pub(super) fn fini(&self, ev: *mut daos_event_t) -> c_int {
        let mut sh = self.lock();
        let (cookie, status) = Self::check(ev, "daos_event_fini");
        let Some(q) = sh.queues.get_mut(&cookie) else {
            return -DER_NONEXIST;
        };
        match status {
            RUNNING => return -DER_BUSY,
            COMPLETED => q.completed.retain(|a| *a != ev as usize),
            _ => {}
        }
        q.inited.remove(&(ev as usize));
        // SAFETY: the caller's event.
        let r = unsafe { record(ev) };
        r[0] = 0;
        r[3] = 0;
        0
    }

    /// `daos_event_test`: never completes a running event.
    pub(super) fn test(&self, ev: *mut daos_event_t, flag: *mut bool) -> c_int {
        let mut sh = self.lock();
        let (cookie, status) = Self::check(ev, "daos_event_test");
        let Some(q) = sh.queues.get_mut(&cookie) else {
            return -DER_NONEXIST;
        };
        let done = match status {
            COMPLETED => {
                q.completed.retain(|a| *a != ev as usize);
                // SAFETY: the caller's event.
                unsafe { record(ev)[0] = READY };
                true
            }
            READY => true,
            _ => false,
        };
        // SAFETY: the caller's flag.
        unsafe { *flag = done };
        0
    }

    /// A call of `op` with an event, checked by the caller: launch it.
    pub(super) fn launch(
        &self,
        ev: *mut daos_event_t,
        op: &str,
        mut p: Pending,
        io: Io<'_>,
    ) -> c_int {
        let mut sh = self.lock();
        let (cookie, status) = Self::check(ev, op);
        if status != READY {
            return -DER_NO_PERM;
        }
        if !sh.queues.contains_key(&cookie) {
            return -DER_NONEXIST;
        }
        #[cfg(all(test, feature = "mock"))]
        sh.launches.push((op.to_string(), ev as usize, cookie));
        if let Some(rc) = sh.unlaunched.remove(op) {
            // SAFETY: the caller's event.
            unsafe { (*ev).ev_error = rc };
            return 0;
        }
        p.fixed = sh.fail_completion.remove(op);
        p.released = sh.holds == 0;
        let inline = sh.inline && p.released;
        let addr = ev as usize;
        // SAFETY: the caller's event.
        unsafe { record(ev)[0] = RUNNING };
        #[cfg(all(test, feature = "mock"))]
        if let Some(outside) = sh.outside.clone() {
            sh.queues
                .get_mut(&cookie)
                .expect("checked above")
                .running
                .push(addr);
            drop(sh);
            // The last step: nothing of the backend is touched after it.
            outside.fill((cookie, addr, p));
            return 0;
        }
        let q = sh.queues.get_mut(&cookie).expect("checked above");
        q.running.push(addr);
        q.pending.insert(addr, p);
        if inline {
            Self::complete(q, addr, io);
        }
        self.cv.notify_all();
        0
    }

    /// From now on, or until `None` is set, launches hand their operations
    /// to `outside` instead of the queues.
    #[cfg(all(test, feature = "mock"))]
    pub(super) fn set_outside(&self, outside: Option<Arc<Outside>>) {
        self.lock().outside = outside;
    }

    /// The completing thread of `outside` ran the work of the operation at
    /// `addr` of queue `cookie`: mark it complete with `rc`.
    #[cfg(all(test, feature = "mock"))]
    pub(super) fn complete_outside(&self, cookie: u64, addr: usize, rc: c_int) {
        let mut sh = self.lock();
        let q = sh
            .queues
            .get_mut(&cookie)
            .expect("the queue of a running operation exists");
        q.running.retain(|a| *a != addr);
        let ev = addr as *mut daos_event_t;
        // SAFETY: an event of this queue that the library still owns.
        unsafe {
            (*ev).ev_error = rc;
            record(ev)[0] = COMPLETED;
        }
        q.completed.push_back(addr);
        drop(sh);
        self.cv.notify_all();
    }

    /// Complete the running operation at `addr`.
    fn complete(q: &mut Queue, addr: usize, io: Io<'_>) {
        q.running.retain(|a| *a != addr);
        let p = q
            .pending
            .remove(&addr)
            .expect("a running event has its work");
        let rc = match p.fixed {
            Some(rc) => rc,
            None => io(&p),
        };
        let ev = addr as *mut daos_event_t;
        // SAFETY: an event of this queue that the library still owns.
        unsafe {
            (*ev).ev_error = rc;
            record(ev)[0] = COMPLETED;
        }
        q.completed.push_back(addr);
    }

    /// Complete the released operations of `q`, in the configured order.
    fn complete_released(order: CompletionOrder, rng: &mut u64, q: &mut Queue, io: Io<'_>) {
        let mut ready: Vec<usize> = q
            .running
            .iter()
            .copied()
            .filter(|a| q.pending.get(a).is_some_and(|p| p.released))
            .collect();
        match order {
            CompletionOrder::Fifo => {}
            CompletionOrder::Lifo => ready.reverse(),
            CompletionOrder::Random(_) => {
                for i in (1..ready.len()).rev() {
                    *rng ^= *rng << 13;
                    *rng ^= *rng >> 7;
                    *rng ^= *rng << 17;
                    let j = (*rng % (i as u64 + 1)) as usize;
                    ready.swap(i, j);
                }
            }
        }
        for a in ready {
            Self::complete(q, a, io);
        }
    }

    /// `daos_eq_poll`.
    pub(super) fn poll(
        &self,
        cookie: u64,
        wait_running: c_int,
        timeout: i64,
        n: c_uint,
        out: *mut *mut daos_event_t,
        io: Io<'_>,
    ) -> c_int {
        let mut sh = self.lock();
        #[cfg(all(test, feature = "mock"))]
        sh.polls.push((wait_running, timeout, n));
        if n == 0 || out.is_null() {
            return -DER_INVAL;
        }
        let Some(q) = sh.queues.get_mut(&cookie) else {
            return -DER_NONEXIST;
        };
        q.inside += 1;
        if q.inside > 1 {
            panic!("a second thread inside daos_eq_poll of one queue");
        }
        #[cfg(all(test, feature = "mock"))]
        {
            let inside = q.inside;
            sh.max_inside = sh.max_inside.max(inside);
        }
        let deadline = u64::try_from(timeout)
            .ok()
            .and_then(|us| Instant::now().checked_add(Duration::from_micros(us)));
        loop {
            let Shared {
                queues, order, rng, ..
            } = &mut *sh;
            let q = queues
                .get_mut(&cookie)
                .expect("a polled queue is not destroyed");
            Self::complete_released(*order, rng, q, io);
            if !q.completed.is_empty() || (wait_running != 0 && q.running.is_empty()) {
                break;
            }
            let left = match deadline {
                None if timeout < 0 => Duration::from_secs(3600),
                None => Duration::ZERO,
                Some(d) => d.saturating_duration_since(Instant::now()),
            };
            if timeout == 0 || left.is_zero() {
                break;
            }
            sh = self
                .cv
                .wait_timeout(sh, left)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
        let q = sh
            .queues
            .get_mut(&cookie)
            .expect("a polled queue is not destroyed");
        let mut k = 0;
        while (k as c_uint) < n {
            let Some(a) = q.completed.pop_front() else {
                break;
            };
            // SAFETY: an event of this queue; the caller's array has `n`
            // entries.
            unsafe {
                record(a as *mut daos_event_t)[0] = READY;
                *out.add(k) = a as *mut daos_event_t;
            }
            k += 1;
        }
        q.inside -= 1;
        k as c_int
    }

    /// `daos_eq_query`.
    pub(super) fn query(
        &self,
        cookie: u64,
        query: u32,
        n: c_uint,
        out: *mut *mut daos_event_t,
    ) -> c_int {
        let sh = self.lock();
        let Some(q) = sh.queues.get(&cookie) else {
            return -DER_NONEXIST;
        };
        let mut list: Vec<usize> = Vec::new();
        if query & DAOS_EQR_COMPLETED != 0 {
            list.extend(q.completed.iter().copied());
        }
        if query & DAOS_EQR_WAITING != 0 {
            list.extend(q.running.iter().copied());
        }
        if !out.is_null() {
            for (i, a) in list.iter().take(n as usize).enumerate() {
                // SAFETY: the caller's array has `n` entries.
                unsafe { *out.add(i) = *a as *mut daos_event_t };
            }
        }
        list.len() as c_int
    }

    /// Operations launched under a hold and not let go, in launch order per
    /// queue.
    fn held(sh: &Shared) -> Vec<(u64, usize)> {
        let mut v = Vec::new();
        for (c, q) in &sh.queues {
            for a in &q.running {
                if q.pending.get(a).is_some_and(|p| !p.released) {
                    v.push((*c, *a));
                }
            }
        }
        v
    }

    fn wait_held(&self, n: usize, timeout: Duration) -> bool {
        let end = Instant::now() + timeout;
        let mut sh = self.lock();
        loop {
            if Self::held(&sh).len() >= n {
                return true;
            }
            let left = end.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            sh = self
                .cv
                .wait_timeout(sh, left.min(Duration::from_millis(1)))
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }

    /// Let go of `max` held operations, oldest first; how many.
    fn release(&self, max: usize) -> usize {
        let mut sh = self.lock();
        let n = Self::release_held(&mut sh, max);
        drop(sh);
        self.cv.notify_all();
        n
    }

    /// Let at most `max` held completions go, oldest first.
    fn release_held(sh: &mut Shared, max: usize) -> usize {
        let mut held = Self::held(sh);
        held.truncate(max);
        for (c, a) in &held {
            if let Some(p) = sh.queues.get_mut(c).and_then(|q| q.pending.get_mut(a)) {
                p.released = true;
            }
        }
        held.len()
    }
}

/// Holds the completions of the operations launched while it lives
/// ([`MemDfs::hold_completions`](super::MemDfs::hold_completions)).
///
/// Dropping it lets them all go. In a fork child it does nothing: its
/// methods report nothing held or released, and its drop returns at once.
pub struct CompletionHold {
    events: Arc<Events>,
    /// The process of the backend.
    stamp: Stamp,
}

impl CompletionHold {
    pub(super) fn new(events: Arc<Events>, stamp: Stamp) -> CompletionHold {
        events.lock().holds += 1;
        CompletionHold { events, stamp }
    }

    /// Wait at most `timeout` until `n` operations are held.
    pub fn wait_held(&self, n: usize, timeout: Duration) -> bool {
        if self.stamp.is_foreign() {
            return false;
        }
        self.events.wait_held(n, timeout)
    }

    /// Let one held operation complete at the next poll of its queue, the
    /// oldest one of that queue; false when none is held. With held operations
    /// in several queues it is not specified which queue is taken.
    pub fn release_one(&self) -> bool {
        if self.stamp.is_foreign() {
            return false;
        }
        self.events.release(1) == 1
    }

    /// Let every held operation complete at the next poll of its queue;
    /// how many.
    pub fn release_all(&self) -> usize {
        if self.stamp.is_foreign() {
            return 0;
        }
        self.events.release(usize::MAX)
    }
}

impl std::fmt::Debug for CompletionHold {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompletionHold").finish_non_exhaustive()
    }
}

impl Drop for CompletionHold {
    fn drop(&mut self) {
        if self.stamp.is_foreign() {
            return; // fork child: the lock may be held by a parent thread
        }
        // One critical section: an operation launched in between would be
        // held with no hold left to let it go.
        let mut sh = self.events.lock();
        Events::release_held(&mut sh, usize::MAX);
        sh.holds -= 1;
        drop(sh);
        self.events.cv.notify_all();
    }
}
