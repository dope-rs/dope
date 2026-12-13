use dope::core::driver::schedule::clock::Clock;
use dope_quic::{client, conn::life::options::Options};
use std::{cell::Cell, num::NonZero, time};

pub struct Config<'a, 'd> {
    pub defer: bool,
    pub clock: Clock<'d, 'd>,
    pub started: &'a Cell<Option<(client::AttemptId, time::Instant)>>,
}

impl client::ConfigSource for Config<'_, '_> {
    fn config<'scope>(&'scope mut self, attempt: client::AttemptScope<'scope>) -> Option<Options> {
        assert!(
            self.started
                .replace(Some((attempt.id(), self.clock.now().into_raw())))
                .is_none(),
            "one configuration request"
        );
        (!self.defer).then(Options::default)
    }
}

pub struct Backoff<'a, const NEXT: u32>(pub &'a Cell<u32>, pub time::Duration);

impl<const NEXT: u32> client::Backoff for Backoff<'_, NEXT> {
    fn retry_after(&self, ordinal: NonZero<u32>) -> time::Duration {
        assert_eq!(ordinal.get(), NEXT);
        self.0.set(self.0.get() + 1);
        self.1
    }
}
