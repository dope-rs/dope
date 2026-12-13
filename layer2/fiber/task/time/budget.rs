//! One absolute time budget backed by one reusable driver timer slot.

use core::task::{Poll, ready};
use std::{mem, time};

use crate::{
    driver::schedule::clock::{self, Deadline, Moment, timer},
    task::{Fiber, context},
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

#[pin_project::pin_project]
#[doc(hidden)]
#[must_use = "a fiber does nothing unless it is driven"]
pub struct Timeout<'scope, 'd, F, L = Elapsed> {
    timer: Timer<'scope, 'd, L>,
    #[pin]
    fiber: F,
}

#[doc(hidden)]
#[must_use = "a fiber does nothing unless it is driven"]
pub struct Sleep<'scope, 'd>(Timer<'scope, 'd, time::Duration>);

struct Timer<'scope, 'd, L> {
    alarm: &'scope mut timer::Alarm<'d>,
    deadline: Deadline<'d>,
    state: State<L>,
}

enum State<L> {
    New(L),
    Armed(Elapsed),
    Settled,
}

enum Limit {
    Absolute(Elapsed),
    Relative(time::Duration),
}

impl From<Elapsed> for Limit {
    fn from(elapsed: Elapsed) -> Self {
        Self::Absolute(elapsed)
    }
}

impl From<time::Duration> for Limit {
    fn from(duration: time::Duration) -> Self {
        Self::Relative(duration)
    }
}

fn resolve<'d>(
    limit: impl Into<Limit>,
    deadline: Deadline<'d>,
    now: Moment<'d>,
) -> (Deadline<'d>, Elapsed) {
    match limit.into() {
        Limit::Absolute(elapsed) => (deadline, elapsed),
        Limit::Relative(duration) => match now.try_add(duration) {
            Ok(due) if due < deadline => (due, Elapsed::Limit),
            _ => (deadline, Elapsed::Budget),
        },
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
        let (deadline, elapsed) = resolve(duration, self.deadline, now);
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
        Sleep(Timer::new(&mut self.alarm, self.deadline, duration))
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
}

impl<'scope, 'd, L> Timer<'scope, 'd, L> {
    fn new(alarm: &'scope mut timer::Alarm<'d>, deadline: Deadline<'d>, limit: L) -> Self {
        Self {
            alarm,
            deadline,
            state: State::New(limit),
        }
    }
}

impl<'d, L: Copy + Into<Limit>> Timer<'_, 'd, L> {
    fn poll_open(&mut self, context: &mut context::Context<'_, 'd>) -> Poll<Result<(), Elapsed>> {
        let now = context.driver().driver_ref().clock().now();
        let alarm = &self.alarm;
        let elapsed = match self.state {
            State::New(limit) => {
                let (due, elapsed) = resolve(limit, self.deadline, now);
                if alarm.arm_and_poll(due, now, context.as_ref()).is_pending() {
                    self.state = State::Armed(elapsed);
                    return Poll::Ready(Ok(()));
                }
                elapsed
            }
            State::Armed(elapsed) => {
                if alarm.poll(now, context.completion()).is_pending() {
                    return Poll::Ready(Ok(()));
                }
                elapsed
            }
            State::Settled => return Poll::Pending,
        };
        self.state = State::Settled;
        Poll::Ready(Err(elapsed))
    }
}

impl<L> Drop for Timer<'_, '_, L> {
    fn drop(&mut self) {
        if matches!(self.state, State::Armed(_)) {
            self.alarm.clear();
        }
    }
}

impl<'d> Fiber<'d> for Sleep<'_, 'd> {
    type Output = Result<(), Elapsed>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, context) = call.into_parts();
        match ready!(this.get_mut().0.poll_open(context)) {
            Err(Elapsed::Limit) => Poll::Ready(Ok(())),
            Err(Elapsed::Budget) => Poll::Ready(Err(Elapsed::Budget)),
            Ok(()) => Poll::Pending,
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
            timer: Timer::new(alarm, deadline, limit),
            fiber,
        }
    }
}

impl<'d, F: Fiber<'d>, L: Copy + Into<Limit>> Fiber<'d> for Timeout<'_, 'd, F, L> {
    type Output = Result<F::Output, Elapsed>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.project();
        ready!(this.timer.poll_open(context))?;
        let output = ready!(F::poll(context::PollCall {
            fiber: this.fiber,
            context,
        }));
        this.timer.alarm.clear();
        this.timer.state = State::Settled;
        Poll::Ready(Ok(output))
    }
}

const _: () = {
    assert!(mem::size_of::<Error>() <= mem::size_of::<clock::Range>() + mem::size_of::<usize>());
    assert!(mem::size_of::<Elapsed>() == 1);
    assert!(mem::size_of::<State<Elapsed>>() == 2);
    assert!(
        mem::size_of::<Budget<'static>>()
            == mem::size_of::<time::Instant>() + mem::size_of::<timer::Alarm<'static>>()
    );
    assert!(mem::size_of::<Scope<'static, 'static>>() == 2 * mem::size_of::<time::Instant>());
};
