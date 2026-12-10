use std::marker;

use dope_core::driver::{
    route::{self, Identity, table::conn},
    settings::{self, claim, demands, errors},
};

use crate::{
    client::side,
    network::client::topology::plan::{Input, Mode, Plan, Spec, Standard},
};

/// Startup-only physical resource layout for one connector route.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Layout<ID: Identity, const MAX: usize, M = Standard, A = super::Local> {
    pub(super) sockets: side::Capacity<M>,
    types: crate::Family<(A, ID)>,
}

impl<ID: Identity, const MAX: usize, M, A: Input> Layout<ID, MAX, M, A> {
    fn admitted(sockets: side::Capacity<M>) -> Self {
        Self {
            sockets,
            types: marker::PhantomData,
        }
    }

    pub fn new(count: usize) -> Result<Self, errors::Claim>
    where
        M: Mode,
    {
        if count == 0 || count > MAX {
            return Err(errors::Claim::DescriptorConnectionsOutOfRange {
                actual: count,
                minimum: 1,
                maximum: MAX,
            });
        }
        Ok(Self::admitted(side::Capacity::try_new(
            conn::Capacity::try_from(count)?,
        )?))
    }

    pub fn claim(&self) -> Result<claim::Claim, errors::Claim> {
        let files = demands::Outbound::new(self.sockets.total().entries());
        Ok(claim::Claim::new(settings::Routes::singleton::<ID>())
            .files(demands::Files::only_out(files))
            .domains(A::DOMAINS.map_err(errors::Claim::ResidentDomainsOverflow)?)
            .schedule(settings::Schedule::fixed::<1, 3>()))
    }

    pub const fn connections(&self) -> conn::Capacity {
        self.sockets.primary()
    }

    pub const fn into_plan(self, spec: Spec) -> Plan<ID, MAX, M, A> {
        Plan {
            layout: self,
            state: spec,
        }
    }
}

impl<ID: Identity, const MAX: usize, M, A: Input> From<side::Capacity<M>>
    for Layout<ID, MAX, M, A>
{
    fn from(capacity: side::Capacity<M>) -> Self {
        const { assert!(MAX >= route::SLOT_MASK as usize) };
        Self::admitted(capacity)
    }
}

impl<ID: Identity, const MAX: usize, M, A: Input> settings::Resource for Layout<ID, MAX, M, A> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        needs.include(self.claim()?)
    }
}
