use dope_quic::{client, conn::life::options::Options};
use std::{cell::Cell, time};

pub struct Config<'a> {
    pub defer: bool,
    pub started: &'a Cell<Option<(client::AttemptId, time::Instant)>>,
}

impl client::ConfigSource for Config<'_> {
    fn config<'scope, 'd>(
        &'scope mut self,
        attempt: client::AttemptScope<'scope, 'd>,
    ) -> Option<Options> {
        assert!(
            self.started
                .replace(Some((attempt.id(), attempt.started_at().into())))
                .is_none(),
            "a failed retry deadline seals further attempts"
        );
        (!self.defer).then(Options::default)
    }
}

pub struct Backoff<'a>(pub &'a Cell<usize>);

impl client::Backoff for Backoff<'_> {
    fn retry_after<'scope>(&'scope self, retry: client::RetryScope<'scope>) -> time::Duration {
        assert_eq!(retry.previous_id().generation(), 1);
        assert_eq!(retry.next_id().generation(), 2);
        self.0.set(self.0.get() + 1);
        time::Duration::MAX
    }
}
