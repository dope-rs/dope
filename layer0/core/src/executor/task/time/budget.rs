//! One absolute time budget backed by one reusable driver timer slot.

use core::{pin, task};
use std::{mem, time};

use crate::{
    driver::schedule::clock::{self, Deadline, Moment, timer},
    executor::task::{Fiber, context},
};

/// Failure to construct an absolute budget in one driver time domain.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    /// The absolute deadline is outside the monotonic clock range.
    Range(clock::Range),
    /// The fixed timer store has no slot for this logical budget.
    Capacity(timer::Exhausted),
}

/// The bound that elapsed before an operation completed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum Elapsed {
    /// The enclosing absolute budget elapsed.
    Budget,
    /// A narrower operation limit elapsed.
    Limit,
}

/// One absolute multi-operation budget tied to an exact driver generation.
pub struct Budget<'d> {
    deadline: clock::Deadline<'d>,
    alarm: timer::Alarm<'d>,
}

/// One narrowed deadline borrowing its enclosing budget's timer slot.
pub struct Scope<'budget, 'd: 'budget> {
    deadline: clock::Deadline<'d>,
    alarm: &'budget mut timer::Alarm<'d>,
    elapsed: Elapsed,
}

#[pin_project::pin_project(PinnedDrop)]
#[doc(hidden)]
#[must_use = "a fiber does nothing unless it is driven"]
pub struct Timeout<'scope, 'd, F, L = Elapsed> {
    alarm: &'scope mut timer::Alarm<'d>,
    deadline: Deadline<'d>,
    limit: L,
    state: State,
    #[pin]
    fiber: F,
}

#[repr(u8)]
enum State {
    Idle,
    Armed(Elapsed),
    Settled,
}

#[doc(hidden)]
#[must_use = "a fiber does nothing unless it is driven"]
pub struct Sleep<'scope, 'd> {
    alarm: &'scope timer::Alarm<'d>,
    deadline: clock::Deadline<'d>,
    state: SleepState,
}

enum SleepState {
    New(time::Duration, Elapsed),
    Armed(Result<(), Elapsed>),
    Settled,
}

trait Limit {
    fn resolve<'d>(&self, deadline: Deadline<'d>, now: Moment<'d>) -> (Deadline<'d>, Elapsed);
}

impl Limit for Elapsed {
    fn resolve<'d>(&self, deadline: Deadline<'d>, _: Moment<'d>) -> (Deadline<'d>, Elapsed) {
        (deadline, *self)
    }
}

impl Limit for time::Duration {
    fn resolve<'d>(&self, deadline: Deadline<'d>, now: Moment<'d>) -> (Deadline<'d>, Elapsed) {
        let limit = now.try_add(*self).unwrap_or(deadline);
        if limit < deadline {
            (limit, Elapsed::Limit)
        } else {
            (deadline, Elapsed::Budget)
        }
    }
}

impl<'d> Budget<'d> {
    /// Constructs one absolute budget and reserves its timer slot once.
    pub fn try_new(
        timer: timer::Timer<'d>,
        started: clock::Moment<'d>,
        duration: time::Duration,
    ) -> Result<Self, Error> {
        let deadline = started.try_add(duration).map_err(Error::Range)?;
        let alarm = timer.try_alarm().map_err(Error::Capacity)?;
        Ok(Self { deadline, alarm })
    }

    /// Samples a finite operation limit once without changing the driver clock.
    /// `Duration::MAX` keeps the enclosing bound without sampling.
    pub fn scope(&mut self, sample: clock::Moment<'d>, duration: time::Duration) -> Scope<'_, 'd> {
        if duration == time::Duration::MAX {
            return Scope {
                deadline: self.deadline,
                alarm: &mut self.alarm,
                elapsed: Elapsed::Budget,
            };
        }
        self.limit(sample.moment_at(time::Instant::now()), duration)
    }

    /// Narrows this budget without reserving another timer slot.
    pub fn limit(&mut self, now: clock::Moment<'d>, duration: time::Duration) -> Scope<'_, 'd> {
        let (deadline, elapsed) = duration.resolve(self.deadline, now);
        Scope {
            deadline,
            alarm: &mut self.alarm,
            elapsed,
        }
    }

    /// Runs one fiber under this budget's absolute deadline.
    pub fn timeout<F: Fiber<'d>>(&mut self, fiber: F) -> Timeout<'_, 'd, F> {
        Timeout::new(&mut self.alarm, self.deadline, Elapsed::Budget, fiber)
    }

    /// Runs one fiber under the earlier of this budget and a relative limit.
    pub fn timeout_for<F: Fiber<'d>>(
        &mut self,
        duration: time::Duration,
        fiber: F,
    ) -> Timeout<'_, 'd, F, time::Duration> {
        Timeout::new(&mut self.alarm, self.deadline, duration, fiber)
    }

    /// Waits without reserving another timer slot.
    pub fn sleep(&mut self, duration: time::Duration) -> Sleep<'_, 'd> {
        Sleep::new(&mut self.alarm, self.deadline, Elapsed::Budget, duration)
    }
}

impl<'d> Scope<'_, 'd> {
    /// Copies this scope's selected deadline and exact elapsed cause.
    pub const fn checkpoint(&self) -> clock::Check<'d, Elapsed> {
        clock::Check::new(self.deadline, self.elapsed)
    }

    /// Runs one fiber under this scope's absolute deadline.
    pub fn timeout<F: Fiber<'d>>(&mut self, fiber: F) -> Timeout<'_, 'd, F> {
        Timeout::new(self.alarm, self.deadline, self.elapsed, fiber)
    }

    /// Waits without reserving another timer slot.
    pub fn sleep(&mut self, duration: time::Duration) -> Sleep<'_, 'd> {
        Sleep::new(&mut *self.alarm, self.deadline, self.elapsed, duration)
    }
}

impl<'scope, 'd> Sleep<'scope, 'd> {
    fn new(
        alarm: &'scope mut timer::Alarm<'d>,
        deadline: clock::Deadline<'d>,
        elapsed: Elapsed,
        duration: time::Duration,
    ) -> Self {
        Self {
            alarm,
            deadline,
            state: SleepState::New(duration, elapsed),
        }
    }
}

impl<'d> Fiber<'d> for Sleep<'_, 'd> {
    type Output = Result<(), Elapsed>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        let now = context.driver().driver_ref().clock().now();
        let wake = context.completion();
        let (outcome, polled) = match this.state {
            SleepState::New(duration, elapsed) => {
                let limited = now.try_add(duration).unwrap_or(this.deadline);
                let (next, outcome) = if limited < this.deadline {
                    (limited, Ok(()))
                } else {
                    (this.deadline, Err(elapsed))
                };
                this.state = SleepState::Armed(outcome);
                (outcome, this.alarm.arm_and_poll(next, now, wake))
            }
            SleepState::Armed(outcome) => (outcome, this.alarm.poll(now, wake)),
            SleepState::Settled => return task::Poll::Pending,
        };
        if polled.is_pending() {
            task::Poll::Pending
        } else {
            this.state = SleepState::Settled;
            task::Poll::Ready(outcome)
        }
    }
}

impl Drop for Sleep<'_, '_> {
    fn drop(&mut self) {
        if matches!(self.state, SleepState::Armed(_)) {
            self.alarm.clear();
        }
    }
}

impl<'scope, 'd, F, L> Timeout<'scope, 'd, F, L> {
    fn new(
        alarm: &'scope mut timer::Alarm<'d>,
        deadline: Deadline<'d>,
        limit: L,
        fiber: F,
    ) -> Self {
        Self {
            alarm,
            deadline,
            limit,
            state: State::Idle,
            fiber,
        }
    }
}

impl<'d, F: Fiber<'d>, L: Limit> Fiber<'d> for Timeout<'_, 'd, F, L> {
    type Output = Result<F::Output, Elapsed>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        use core::task::Poll;

        let (this, context) = call.into_parts();
        let this = this.project();
        let now = context.driver().driver_ref().clock().now();
        let wake = context.completion();
        match *this.state {
            State::Idle => {
                let (due, elapsed) = this.limit.resolve(*this.deadline, now);
                if this.alarm.arm_and_poll(due, now, wake).is_ready() {
                    *this.state = State::Settled;
                    return Poll::Ready(Err(elapsed));
                }
                *this.state = State::Armed(elapsed);
            }
            State::Armed(elapsed) => {
                if this.alarm.poll(now, wake).is_ready() {
                    *this.state = State::Settled;
                    return Poll::Ready(Err(elapsed));
                }
            }
            State::Settled => return Poll::Pending,
        }
        match F::poll(context::PollCall {
            fiber: this.fiber,
            context,
        }) {
            Poll::Ready(output) => {
                this.alarm.clear();
                *this.state = State::Settled;
                Poll::Ready(Ok(output))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

#[pin_project::pinned_drop]
impl<F, L> PinnedDrop for Timeout<'_, '_, F, L> {
    fn drop(self: pin::Pin<&mut Self>) {
        let this = self.project();
        if matches!(*this.state, State::Armed(_)) {
            this.alarm.clear();
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Error>() <= mem::size_of::<clock::Range>() + mem::size_of::<usize>());
    assert!(mem::size_of::<Elapsed>() == 1);
    assert!(mem::size_of::<State>() == 2);
    assert!(
        mem::size_of::<Budget<'static>>()
            == mem::size_of::<time::Instant>() + mem::size_of::<timer::Alarm<'static>>()
    );
    assert!(mem::size_of::<Scope<'static, 'static>>() == 2 * mem::size_of::<time::Instant>());
};
