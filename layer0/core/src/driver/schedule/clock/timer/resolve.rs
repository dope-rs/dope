use std::time::Duration;

use o3::buffer::storage::provided::native::timer;

use crate::driver::schedule::clock;

pub trait Resolve<'d> {
    fn input(&self) -> impl timer::Start;
}

impl Resolve<'_> for Duration {
    fn input(&self) -> impl timer::Start {
        *self
    }
}

impl<'d> Resolve<'d> for clock::Deadline<'d> {
    fn input(&self) -> impl timer::Start {
        self.0.at
    }
}

impl Resolve<'_> for () {
    fn input(&self) -> impl timer::Start {
        *self
    }
}
