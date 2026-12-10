use std::{mem, task, time};

use o3::mem::{Lease, Return, lease, quota};

use crate::{
    driver,
    driver::schedule::{
        clock,
        ready::{wake, wake::resident::slot},
    },
    executor::task::time::sleep,
};

pub mod heap;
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

    pub fn sleep(&self, duration: time::Duration) -> Result<sleep::Sleep<'d>, sleep::Error> {
        sleep::Sleep::new(*self, duration)
    }

    pub fn earliest(self) -> Option<clock::Deadline<'d>> {
        heap::raw::command(self, |cmd| cmd.peek().copied())
            .map(|at| self.driver.clock().deadline_at(at))
    }

    pub fn try_alarm(self) -> Result<Alarm<'d>, Exhausted> {
        let slot = heap::raw::command(self, |mut cmd| {
            let vacancy = cmd.vacancy()?;
            Some(vacancy.lease(slot::Slot::default()))
        })
        .ok_or(Exhausted::Slots)?;
        Ok(Alarm::new(Access(self), slot))
    }
}

const _: () = {
    assert!(mem::size_of::<Timer<'static>>() == mem::size_of::<usize>());
    assert!(mem::align_of::<Timer<'static>>() == mem::align_of::<usize>());
};

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(super) struct Access<'d>(Timer<'d>);

/// Linear access to one timer store for the duration of one sealed command.
type Command<'turn, 'd> = heap::Min<'turn, 'd, time::Instant, slot::Slot, Tag>;

/// A resident alarm tied to one exact driver generation.
///
pub struct Alarm<'d, const STARTED: bool = false> {
    lease: Lease<Access<'d>, lease::Open>,
}

impl Timer<'_> {
    pub(in crate::driver) fn expire(self, ledger: &quota::Ledger<Tag>) {
        let now = self.driver.clock().now().into_raw();
        heap::raw::command(self, |mut cmd| {
            let Some(first) = cmd.due(now) else { return };
            let mut budget = quota::Lease::<Tag>::reserve_all(ledger);
            let Some(mut take) = budget.take() else {
                return;
            };
            let mut minimum = first;
            loop {
                take.commit();
                minimum.fire().wake_once(self.driver);
                let Some(permit) = budget.take() else {
                    break;
                };
                let Some(next) = cmd.due(now) else { break };
                take = permit;
                minimum = next;
            }
        });
    }
}

impl<'d> Alarm<'d> {
    const fn new(access: Access<'d>, slot: heap::Lease<'d, Tag>) -> Self {
        Self {
            lease: Lease::open(access, slot),
        }
    }

    pub fn is_armed(&self) -> bool {
        heap::raw::command(self.lease.sink().0, |cmd| {
            cmd.state(self.lease.item()) != heap::State::Idle
        })
    }

    pub fn arm(&self, due: clock::Deadline<'d>, target: wake::Waker<'d>) {
        heap::raw::command(self.lease.sink().0, |mut cmd| {
            cmd.arm_alarm::<true>(self.lease.item(), due.into_raw(), &target)
        });
    }

    /// Keeps an armed deadline and updates its waker. Idle or fired alarms start at `due`.
    pub fn arm_once(&self, due: clock::Deadline<'d>, target: wake::Waker<'d>) {
        heap::raw::command(self.lease.sink().0, |mut cmd| {
            cmd.arm_alarm::<false>(self.lease.item(), due.into_raw(), &target)
        });
    }

    /// Replaces this deadline and polls it in one command, retaining the slot.
    pub fn arm_and_poll(
        &self,
        due: clock::Deadline<'d>,
        now: clock::Moment<'d>,
        target: wake::Waker<'d>,
    ) -> task::Poll<()> {
        heap::raw::command(self.lease.sink().0, |mut cmd| {
            if due <= now {
                cmd.clear_alarm(self.lease.item());
                task::Poll::Ready(())
            } else {
                cmd.arm_alarm::<true>(self.lease.item(), due.into_raw(), &target);
                task::Poll::Pending
            }
        })
    }

    pub fn pending_in(
        self,
        delay: &time::Duration,
        now: clock::Moment<'d>,
        target: wake::Waker<'d>,
    ) -> Option<Alarm<'d, true>> {
        if self.poll_start(delay, now, target).is_pending() {
            Some(Alarm { lease: self.lease })
        } else {
            None
        }
    }

    pub fn poll(&self, now: clock::Moment<'d>, target: wake::Waker<'d>) -> task::Poll<()> {
        self.poll_start(&(), now, target)
    }

    pub fn poll_start(
        &self,
        start: &impl Start<'d>,
        now: clock::Moment<'d>,
        target: wake::Waker<'d>,
    ) -> task::Poll<()> {
        heap::raw::command(self.lease.sink().0, |mut cmd| {
            cmd.poll_alarm(self.lease.item(), now, &target, start)
        })
    }

    pub fn clear(&self) {
        heap::raw::command(self.lease.sink().0, |mut cmd| {
            cmd.clear_alarm(self.lease.item())
        });
    }

    /// Observes expiration at the driver's current turn and disarms the alarm, retaining its slot.
    pub fn poll_clear(&self) -> task::Poll<()> {
        let timer = self.lease.sink().0;
        heap::raw::command(timer, |mut cmd| {
            cmd.poll_clear(self.lease.item(), timer.driver.clock())
        })
    }
}

impl<'d, const STARTED: bool> Alarm<'d, STARTED> {
    /// Returns the timer and any remaining deadline, releasing this resident slot.
    pub fn into_parts(self) -> (Timer<'d>, Option<clock::Deadline<'d>>) {
        let (Access(timer), slot) = self.lease.into_parts();
        let due = heap::raw::command(timer, |mut cmd| cmd.remove(slot).1);
        (timer, due.map(|at| timer.driver.clock().deadline_at(at)))
    }
}

impl<'d> From<Alarm<'d, true>> for Alarm<'d> {
    fn from(alarm: Alarm<'d, true>) -> Self {
        Self { lease: alarm.lease }
    }
}

impl<'d> Return for Access<'d> {
    type Item = heap::Lease<'d, Tag>;

    fn return_item(self, slot: Self::Item) {
        heap::raw::command(self.0, |mut cmd| {
            cmd.release(slot);
        });
    }
}

const _: () = {
    assert!(mem::size_of::<heap::Lease<'static, Tag>>() == mem::size_of::<u32>());
    assert!(mem::align_of::<heap::Lease<'static, Tag>>() == mem::align_of::<u32>());
    assert!(mem::size_of::<Access<'static>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Command<'static, 'static>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Alarm<'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::align_of::<Alarm<'static>>() == mem::align_of::<usize>());
};
