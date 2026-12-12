use dope_net::link::egress;
use std::time;

use o3::base::time::Positive;

use crate::service::health;

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Spec {
    pub(super) retry: health::Plan,
    pub(super) egress: egress::Config,
    pub(super) ttl: Option<Positive>,
}

impl Spec {
    pub fn new(base: time::Duration, max: time::Duration) -> Result<Self, health::Error> {
        Ok(Self {
            retry: health::Plan::new(base, max)?,
            egress: egress::Config::DEFAULT,
            ttl: None,
        })
    }

    #[must_use]
    pub const fn with_egress(mut self, config: egress::Config) -> Self {
        self.egress = config;
        self
    }

    /// Opts this connector service into a maximum connection age.
    #[must_use]
    pub const fn with_ttl(mut self, ttl: Positive) -> Self {
        self.ttl = Some(ttl);
        self
    }
}
