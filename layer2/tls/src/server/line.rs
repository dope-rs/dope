use dope::{timer, wake};
use dope_manifold::io::layer;
use std::{cell, collections};

/// the eighth newest goes first: those who waited longer have probably given up
const FRESH: usize = 8;

/// a worker's queue of handshakes, one per pass because each costs a signature
pub struct Line<'d> {
    /// time limit for a handshake
    pub limit: timer::Span,
    queue: cell::RefCell<Queue<'d>>,
    pub(crate) missed: cell::RefCell<layer::Missed>,
}

struct Queue<'d> {
    wait: collections::VecDeque<(u64, wake::Wake<'d>)>,
    next: u64,
    pass: Option<u64>,
}

/// one handshake's place in the queue
pub(crate) struct Place<'d> {
    line: &'d Line<'d>,
    at: Option<u64>,
}

impl Default for Line<'_> {
    fn default() -> Self {
        Self::new()
    }
}

impl Line<'_> {
    pub const fn new() -> Self {
        use crate::side::LIMIT;
        Self {
            limit: LIMIT,
            queue: cell::RefCell::new(Queue {
                wait: collections::VecDeque::new(),
                next: 0,
                pass: None,
            }),
            missed: cell::RefCell::new(layer::Missed::new("TLS")),
        }
    }
}

impl Queue<'_> {
    fn first(&self) -> usize {
        self.wait.len().saturating_sub(FRESH)
    }

    fn call(&self) {
        if let Some((_, wake)) = self.wait.get(self.first()) {
            wake.wake();
        }
    }
}

pub(crate) enum Stand {
    Next,
    Wait,
}

impl<'d> Place<'d> {
    pub(crate) const fn new(line: &'d Line<'d>) -> Self {
        Self { line, at: None }
    }

    pub(crate) fn stand(&mut self, now: timer::Tick, wake: wake::Wake<'d>) -> Stand {
        let queue = &mut *self.line.queue.borrow_mut();
        let first = queue.first();
        let next = queue.wait.get(first).map(|entry| entry.0);
        if self.at == next {
            if queue.pass != Some(now.ns()) {
                queue.pass = Some(now.ns());
                queue.wait.remove(first);
                self.at = None;
                queue.call();
                return Stand::Next;
            }
            wake.wake();
        }
        if self.at.is_none() {
            self.at = Some(queue.next);
            queue.wait.push_back((queue.next, wake));
            queue.next += 1;
            queue.call();
        }
        Stand::Wait
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        let Some(at) = self.at else { return };
        let queue = &mut *self.line.queue.borrow_mut();
        if let Ok(place) = queue.wait.binary_search_by_key(&at, |entry| entry.0) {
            queue.wait.remove(place);
            queue.call();
        }
    }
}
