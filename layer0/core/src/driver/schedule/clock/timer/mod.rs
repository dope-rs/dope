use std::{mem, task, time};

use o3::{
    buffer::storage::provided::native::timer::Ticket, depot::heap::leased::State, mem::quota,
};

use crate::{
    driver,
    driver::schedule::{clock, ready, ready::wake},
};

pub mod delay;
mod resolve;
pub(in crate::driver::schedule::clock::timer) use resolve::Resolve;

pub trait Start<'d>: Resolve<'d> + Unpin {}
impl<'d, T: Resolve<'d> + Unpin> Start<'d> for T {}

pub(in crate::driver) struct Tag;

/// The driver's fixed timer capacity has no unleased resident slot.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Exhausted {
    Slots,
}

/// Copyable access to the fixed timer store of one exact driver generation.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Timer<'d> {
    pub(in crate::driver) driver: driver::Reference<'d>,
}

impl<'d> Timer<'d> {
    pub(in crate::driver) const fn new(driver: driver::Reference<'d>) -> Self {
        Self { driver }
    }

    pub fn try_delay(self, duration: time::Duration) -> Result<Alarm<'d>, delay::Error> {
        if duration > delay::MAXIMUM_DURATION {
            return Err(delay::Error::Duration { actual: duration });
        }
        Ok(self.try_alarm()?)
    }

    pub fn earliest(self) -> Option<clock::Deadline<'d>> {
        self.driver
            .shared
            .earliest()
            .map(|at| self.driver.clock().deadline_at(at))
    }

    pub fn try_alarm(self) -> Result<Alarm<'d>, Exhausted> {
        Ok(Alarm {
            ticket: self.driver.shared.reserve().ok_or(Exhausted::Slots)?,
            brand: self.driver.brand,
        })
    }

    pub(in crate::driver) fn expire(self, ledger: &quota::Ledger<Tag>) {
        let now = self.driver.clock().now().into_raw();
        if let Some((mut key, mut budget)) = self.driver.shared.first_due(now, ledger) {
            loop {
                self.driver
                    .ready()
                    .activate(ready::Key::from_stored(key, self.driver.brand));
                let Some(permit) = budget.take() else { break };
                let Some(next) = self.driver.shared.next_due(now, permit) else {
                    break;
                };
                key = next;
            }
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Timer<'static>>() == mem::size_of::<usize>());
    assert!(mem::align_of::<Timer<'static>>() == mem::align_of::<usize>());
};

/// A resident alarm tied to one exact driver generation.
///
pub struct Alarm<'d, const STARTED: bool = false> {
    ticket: Ticket<'d, (crate::Pool, driver::Shared), ready::Stored>,
    brand: driver::Invariant<'d>,
}

impl<'d> Alarm<'d> {
    pub fn is_armed(&self) -> bool {
        self.ticket.is_armed()
    }

    pub fn arm(&self, due: clock::Deadline<'d>, target: wake::Address<'d>) {
        self.ticket.set::<true>(due.into_raw(), target.key().raw());
    }

    /// Keeps an armed deadline and updates its waker. Idle or fired alarms start at `due`.
    pub fn arm_once(&self, due: clock::Deadline<'d>, target: wake::Address<'d>) {
        self.ticket.set::<false>(due.into_raw(), target.key().raw());
    }

    /// Replaces this deadline and polls it in one command, retaining the slot.
    pub fn arm_and_poll(
        &self,
        due: clock::Deadline<'d>,
        now: clock::Moment<'d>,
        target: wake::Address<'d>,
    ) -> task::Poll<()> {
        if due <= now {
            self.clear();
            task::Poll::Ready(())
        } else {
            self.arm(due, target);
            task::Poll::Pending
        }
    }

    pub fn pending_in(
        self,
        delay: &time::Duration,
        now: clock::Moment<'d>,
        target: wake::Address<'d>,
    ) -> Option<Alarm<'d, true>> {
        if self.poll_start(delay, now, target).is_pending() {
            Some(Alarm {
                ticket: self.ticket,
                brand: self.brand,
            })
        } else {
            None
        }
    }

    pub fn poll(&self, now: clock::Moment<'d>, target: wake::Address<'d>) -> task::Poll<()> {
        self.poll_start(&(), now, target)
    }

    pub fn poll_start(
        &self,
        start: &impl Start<'d>,
        now: clock::Moment<'d>,
        target: wake::Address<'d>,
    ) -> task::Poll<()> {
        self.ticket
            .poll(now.into_raw(), target.key().raw(), start.input())
    }

    pub fn clear(&self) {
        self.ticket.clear();
    }

    /// Observes expiration at the driver's current turn and disarms the alarm, retaining its slot.
    pub fn poll_clear(&self) -> task::Poll<()> {
        match self.ticket.clear() {
            State::Idle => task::Poll::Pending,
            State::Fired => task::Poll::Ready(()),
            State::Armed(due) => {
                let driver = driver::Reference {
                    shared: self.ticket.owner(),
                    brand: self.brand,
                };
                if due <= driver.clock().now().into_raw() {
                    task::Poll::Ready(())
                } else {
                    task::Poll::Pending
                }
            }
        }
    }
}

impl<'d, const STARTED: bool> Alarm<'d, STARTED> {
    /// Returns the timer and any remaining deadline, releasing this resident slot.
    pub fn into_parts(self) -> (Timer<'d>, Option<clock::Deadline<'d>>) {
        let (shared, due) = self.ticket.remove();
        let timer = Timer::new(driver::Reference {
            shared,
            brand: self.brand,
        });
        (timer, due.map(|at| timer.driver.clock().deadline_at(at)))
    }
}

impl<'d> From<Alarm<'d, true>> for Alarm<'d> {
    fn from(alarm: Alarm<'d, true>) -> Self {
        Self {
            ticket: alarm.ticket,
            brand: alarm.brand,
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Alarm<'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::align_of::<Alarm<'static>>() == mem::align_of::<usize>());
};
