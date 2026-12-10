use std::{mem, num::NonZero};

use dope_core::{driver::route::table::conn, io::transfer};
use o3::buffer::resident::bound;

use dope_net::link::egress::{self, lane};

use crate::network::conn::egress::reserve::{Capacity, Geometry as _};

/// Reserve policy carried by one retained egress storage.
pub trait Mode: Sized {
    type Bound: bound::Bound;
    /// Whether this mode can return queued provision.
    const MAY_QUEUE: bool = true;
    /// Classifies the exact retained storage as queued or direct-only.
    fn provision(config: egress::Config, routes: conn::Capacity) -> Provision<Self>;
}

/// Exact final-path provision carried into egress storage construction.
pub enum Provision<M: Mode> {
    Queued {
        setup: Setup<M>,
        headers: NonZero<u32>,
    },
    Direct(Setup<M>),
}

/// Storage whose queue admission remains recoverable.
pub struct Fallible;

/// Storage used by an execution contract with a guaranteed final path.
pub struct Guaranteed<G: bound::Bound, const PREFIX: usize> {
    pub(super) queued: Option<G::Finite>,
}

/// Exact configuration and route capacity awaiting storage construction.
#[must_use]
pub struct Setup<M: Mode> {
    config: egress::Config,
    routes: conn::Capacity,
    mode: M,
}

impl<M: Mode> Setup<M> {
    pub(crate) const fn capacity(&self) -> conn::Capacity {
        self.routes
    }

    pub(crate) fn into_parts(self) -> (egress::Config, lane::Capacity, M) {
        (self.config, self.routes.into(), self.mode)
    }
}

impl Fallible {
    /// Prepares recoverable queue admission without a provision branch.
    pub fn prepare(config: egress::Config, routes: conn::Capacity) -> Setup<Self> {
        Setup {
            config,
            routes,
            mode: Self,
        }
    }
}

impl Mode for Fallible {
    type Bound = bound::Unbounded;
    const MAY_QUEUE: bool = false;

    fn provision(config: egress::Config, routes: conn::Capacity) -> Provision<Self> {
        Provision::Direct(Self::prepare(config, routes))
    }
}

impl<G: bound::Bound, const PREFIX: usize> Mode for Guaranteed<G, PREFIX> {
    type Bound = G;
    const MAY_QUEUE: bool = Capacity::<PREFIX>::for_bound::<G>().is_some();

    fn provision(config: egress::Config, routes: conn::Capacity) -> Provision<Self> {
        let mut setup = Setup {
            config,
            routes,
            mode: Self { queued: None },
        };
        let Some((capacity, proof)) = (const { Capacity::<PREFIX>::for_bound::<G>() }) else {
            return Provision::Direct(setup);
        };
        let req = egress::Credit::new(egress::Entries::new(2), capacity.resident());
        if !config.fits_all(routes.into(), req) {
            return Provision::Direct(setup);
        }
        let Some(headers) = config.chunks(transfer::NonZero::fixed_size::<PREFIX>()) else {
            return Provision::Direct(setup);
        };
        setup.mode.queued = Some(proof);
        Provision::Queued { setup, headers }
    }
}

const _: () = {
    assert!(mem::size_of::<Fallible>() == 0);
    assert!(
        mem::size_of::<Setup<Fallible>>() == mem::size_of::<(egress::Config, conn::Capacity)>()
    );
    assert!(
        mem::align_of::<Setup<Fallible>>() == mem::align_of::<(egress::Config, conn::Capacity)>()
    );
    assert!(mem::size_of::<Guaranteed<bound::AtMost<0>, 1>>() == 1);
    assert!(mem::size_of::<Guaranteed<bound::Unbounded, 1>>() == 0);
};
