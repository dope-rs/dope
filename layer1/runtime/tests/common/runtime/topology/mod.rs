use std::{cell::Cell, convert::Infallible, mem::ManuallyDrop};

use dope_core::driver::settings;
use dope_core::executor::boot;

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

pub struct Admission<'a> {
    pub polls: &'a Cell<usize>,
    pub cancelled: &'a Cell<usize>,
}

impl<'d> boot::Root<'d> for Admission<'_> {
    type Output = Result<Empty, Infallible>;

    fn poll(self, _: boot::Context<'_, 'd>) -> boot::Poll<Self, Self::Output> {
        let root = ManuallyDrop::new(self);
        root.polls.set(root.polls.get() + 1);
        boot::Poll::Ready(Ok(Empty {}))
    }
}

impl Drop for Admission<'_> {
    fn drop(&mut self) {
        self.cancelled.set(self.cancelled.get() + 1);
    }
}

impl<'d> boot::Root<'d> for YieldOnce<'_> {
    type Output = Result<(), (u8, bool)>;

    fn poll(self, context: boot::Context<'_, 'd>) -> boot::Poll<Self, Self::Output> {
        let (wake, work, clock, cause) = context.into_parts();
        assert!(work.remaining() > 0 && work.clock().now() == clock.now());
        let root = ManuallyDrop::new(self);
        match (root.0.get(), cause) {
            (0, boot::Cause::Start) => {
                root.0.set(1);
                wake.wake();
                boot::Poll::Pending(ManuallyDrop::into_inner(root))
            }
            (1, boot::Cause::Wake) => {
                root.0.set(2);
                boot::Poll::Ready(Ok(()))
            }
            (polls, cause) => boot::Poll::Ready(Err((polls, cause == boot::Cause::Wake))),
        }
    }
}

impl Drop for YieldOnce<'_> {
    fn drop(&mut self) {
        self.0.set(u8::MAX);
    }
}
