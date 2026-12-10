use std::time::Duration;

use crate::driver::schedule::clock;

pub trait Resolve<'d> {
    const RELATIVE: bool = false;

    fn delay(&self) -> &Duration {
        unreachable!("relative")
    }

    fn deadline(&self) -> Option<clock::Deadline<'d>> {
        None
    }
}

impl<'d> Resolve<'d> for Duration {
    const RELATIVE: bool = true;

    fn delay(&self) -> &Duration {
        self
    }
}

impl<'d> Resolve<'d> for clock::Deadline<'d> {
    fn deadline(&self) -> Option<Self> {
        Some(*self)
    }
}

impl<'d> Resolve<'d> for () {}
