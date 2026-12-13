use std::{cell::Cell, convert::Infallible, mem::ManuallyDrop};

use dope_core::driver::{schedule::clock::Clock, settings};
use dope_core::executor::{boot, root};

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

pub struct YieldOnce<'a, 'd>(pub &'a Cell<u8>, pub Clock<'d, 'd>);

pub struct Admission<'a> {
    pub polls: &'a Cell<usize>,
    pub cancelled: &'a Cell<usize>,
}

impl<'d> boot::Root<'d> for Admission<'_> {
    type Output = Result<Empty, Infallible>;

    fn poll(self, _: root::Budget<'_, 'd>) -> boot::Poll<Self, Self::Output> {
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

impl<'d> boot::Root<'d> for YieldOnce<'_, 'd> {
    type Output = Result<(), u8>;

    fn poll(self, budget: root::Budget<'_, 'd>) -> boot::Poll<Self, Self::Output> {
        assert_eq!(budget.now(), self.1.now());
        assert!(budget.try_continue().is_some());
        let root = ManuallyDrop::new(self);
        match root.0.get() {
            0 => {
                root.0.set(1);
                budget.target().wake();
                boot::Poll::Pending(ManuallyDrop::into_inner(root))
            }
            1 => {
                root.0.set(2);
                boot::Poll::Ready(Ok(()))
            }
            polls => boot::Poll::Ready(Err(polls)),
        }
    }
}

impl Drop for YieldOnce<'_, '_> {
    fn drop(&mut self) {
        self.0.set(u8::MAX);
    }
}
