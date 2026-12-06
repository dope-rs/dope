use crate::common::retry::{failure::Events, traces::Immediate};
use dope_quic::{
    client,
    conn::life::{options::Options, tls::clients},
};
use std::{cell::Cell, time::Duration};

pub struct Config<'a>(pub &'a Cell<Option<client::AttemptId>>);

impl client::ConfigSource for Config<'_> {
    fn config<'scope, 'd>(
        &'scope mut self,
        attempt: client::AttemptScope<'scope, 'd>,
    ) -> Option<Options> {
        self.0.set(Some(attempt.id()));
        Some(Options::default())
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct App<'d, 'a> {
    #[pin]
    #[app(control)]
    pub first: client::Dialer<'d, 'd, 1, &'a mut Events, Immediate, clients::Authority, Config<'a>>,
    #[pin]
    #[app(control)]
    pub second:
        client::Dialer<'d, 'd, 2, &'a mut Events, Immediate, clients::Authority, Config<'a>>,
}

pub const TIMEOUT: Duration = Duration::from_secs(2);
