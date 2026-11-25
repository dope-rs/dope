use std::{cell::Cell, convert::Infallible};

use dope_core::driver::settings;
use dope_runtime::executor::boot;

use crate::common::scenario::app::Empty;

pub mod stages;

pub struct Profile;

impl settings::Profile for Profile {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<8, 8>();
    const SCHEDULER: settings::Schedule = settings::Schedule::fixed::<1, 1>();
    const FILES: settings::FileSlots = settings::FileSlots::fixed::<0, 1>();
    const RECEIVE: settings::Receive = settings::Receive::fixed::<8, 64>();
}

pub const PROFILE_CONFIG: settings::Config = settings::Config::for_profile::<Profile>();

pub struct YieldOnce<'a>(pub &'a Cell<u8>);

#[derive(Default)]
pub struct Admission {
    pub polls: Cell<usize>,
    pub cancelled: Cell<usize>,
}

impl<'d> boot::Root<'d> for &Admission {
    type Output = Result<Empty, Infallible>;

    fn poll(self, _: boot::Context<'_, 'd>) -> boot::Poll<Self, Self::Output> {
        self.polls.set(self.polls.get() + 1);
        boot::Poll::Ready(Ok(Empty {}))
    }

    fn cancel(self) {
        self.cancelled.set(self.cancelled.get() + 1);
    }
}

impl<'d> boot::Root<'d> for YieldOnce<'_> {
    type Output = Result<(), (u8, bool)>;

    fn poll(self, context: boot::Context<'_, 'd>) -> boot::Poll<Self, Self::Output> {
        let (wake, work, clock, cause) = context.into_parts();
        assert!(work.remaining() > 0 && work.clock().now() == clock.now());
        match (self.0.get(), cause) {
            (0, boot::Cause::Start) => {
                self.0.set(1);
                wake.wake();
                boot::Poll::Pending(self)
            }
            (1, boot::Cause::Wake) => {
                self.0.set(2);
                boot::Poll::Ready(Ok(()))
            }
            (polls, cause) => boot::Poll::Ready(Err((polls, cause == boot::Cause::Wake))),
        }
    }

    fn cancel(self) {
        self.0.set(u8::MAX);
    }
}
