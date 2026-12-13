use dope::{
    core::driver::storage,
    manifold::service::health,
    runtime::civil::{self, Source as _},
};
use lookup::{create, refresh};

use crate::{Target, config, lookup};

/// Minimal storage plan for IP-literal discovery.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Plan {
    refresh: config::Refresh<health::Plan>,
}

impl Plan {
    pub fn new(refresh: config::Refresh) -> Result<Self, config::Error> {
        Ok(Self {
            refresh: refresh.validate()?,
        })
    }
}

impl storage::Plan for Plan {
    type Output<'p, 'd>
        = State<'d>
    where
        Self: 'd,
        'd: 'p;
}

impl storage::Create for Plan {
    type Error = civil::Error;

    fn try_build<'p, 'd>(
        self,
        context: storage::Context<'_, 'd>,
    ) -> Result<Self::Output<'p, 'd>, Self::Error>
    where
        Self: 'd,
        'd: 'p,
    {
        let now = context.clock().now();
        let clock = civil::System::NEW.anchor(&now)?;
        Ok(State {
            refresh: self.refresh,
            clock,
        })
    }
}

impl storage::Claimless for Plan {}

/// Driver-branded state for IP-literal discovery.
pub struct State<'d> {
    refresh: config::Refresh<health::Plan>,
    clock: civil::Anchor<'d>,
}

impl<'d> State<'d> {
    pub fn discovery<P: refresh::Policy, const LANES: usize, const ADDRESSES: usize>(
        &self,
        target: Target,
    ) -> Result<lookup::Discovery<'_, '_, 'd, P, LANES, ADDRESSES>, create::Error> {
        let Target { host, port } = target;
        let crate::Host::Address(address) = host else {
            return Err(create::Error::LiteralName(Target { host, port }));
        };
        Ok(lookup::Discovery::new(
            lookup::Source::Literal(address),
            port,
            &self.refresh,
            self.clock,
            (),
        ))
    }
}
