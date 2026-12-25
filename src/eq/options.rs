// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! [`EqOptions`] and [`Reaper`].

use std::time::Duration;

use crate::error::{Error, Result};

/// Who reaps the completed operations of a queue.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Reaper {
    /// One thread per queue, started by [`Eq::new`](super::Eq::new), polls
    /// the queue while operations are in flight and waits while none are.
    /// Wakers run on that thread.
    #[default]
    Thread,
    /// No thread: the program reaps with [`Eq::poll`](super::Eq::poll), and
    /// [`Op::wait`](super::Op::wait) and [`Eq::close`](super::Eq::close) poll
    /// on the waiting thread. An `.await` does not: without one of these calls
    /// elsewhere, an [`Op`](super::Op) or [`Timeout`](super::Timeout) that is
    /// awaited can wait without an end. Wakers and the destructors of buffers
    /// run on the thread that reaps.
    Caller,
}

/// Settings of an event queue, checked by [`Eq::new`](super::Eq::new).
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct EqOptions {
    /// Who reaps; [`Reaper::Thread`] by default.
    pub reaper: Reaper,
    /// Operations a queue holds at most, from their submit until they are
    /// reaped; 256 by default, at least 1. A submit beyond it is refused.
    /// Submits in progress on other threads count as well, so that can happen
    /// while [`Eq::in_flight`](super::Eq::in_flight) is below the limit. File
    /// and array operations of length zero take no place; size queries and
    /// `kv_remove` do. An operation whose `daos_event_fini` failed keeps its
    /// place for good.
    pub max_in_flight: usize,
    /// Completed operations taken from the library by one poll; 64 by
    /// default, from 1 to `u32::MAX`.
    pub reap_batch: usize,
    /// The longest time one native poll waits; 1 ms by default, at least
    /// 1 microsecond. The library waits in whole milliseconds, so a slice
    /// below one millisecond makes the queue's thread poll without sleeping
    /// while anything is in flight.
    pub poll_slice: Duration,
    /// Name of the reaper thread; `None`: "daos-eq". Without NUL bytes.
    pub thread_name: Option<String>,
}

impl Default for EqOptions {
    fn default() -> Self {
        EqOptions {
            reaper: Reaper::Thread,
            max_in_flight: 256,
            reap_batch: 64,
            poll_slice: Duration::from_millis(1),
            thread_name: None,
        }
    }
}

impl EqOptions {
    /// The default settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set who reaps.
    pub fn reaper(mut self, reaper: Reaper) -> Self {
        self.reaper = reaper;
        self
    }

    /// Set the number of operations in flight at most.
    pub fn max_in_flight(mut self, n: usize) -> Self {
        self.max_in_flight = n;
        self
    }

    /// Set the number of operations one poll takes at most.
    pub fn reap_batch(mut self, n: usize) -> Self {
        self.reap_batch = n;
        self
    }

    /// Set the longest wait of one native poll. Below one millisecond the
    /// queue's thread polls without sleeping while anything is in flight.
    pub fn poll_slice(mut self, slice: Duration) -> Self {
        self.poll_slice = slice;
        self
    }

    /// Set the name of the reaper thread.
    pub fn thread_name(mut self, name: impl Into<String>) -> Self {
        self.thread_name = Some(name.into());
        self
    }

    /// The checks of [`Eq::new`](super::Eq::new), made before any call.
    pub(crate) fn check(&self) -> Result<()> {
        if self.max_in_flight == 0 {
            return Err(Error::InvalidArgument("max_in_flight must be at least 1"));
        }
        if self.reap_batch == 0 || u32::try_from(self.reap_batch).is_err() {
            return Err(Error::InvalidArgument(
                "reap_batch must be from 1 to u32::MAX",
            ));
        }
        if self.poll_slice < Duration::from_micros(1)
            || i64::try_from(self.poll_slice.as_micros()).is_err()
        {
            return Err(Error::InvalidArgument(
                "poll_slice must be at least 1 microsecond and fit in i64 microseconds",
            ));
        }
        if self
            .thread_name
            .as_deref()
            .is_some_and(|n| n.contains('\0'))
        {
            return Err(Error::InvalidArgument("thread_name contains a NUL byte"));
        }
        Ok(())
    }

    /// The name of the reaper thread.
    pub(crate) fn name(&self) -> &str {
        self.thread_name.as_deref().unwrap_or("daos-eq")
    }
}
