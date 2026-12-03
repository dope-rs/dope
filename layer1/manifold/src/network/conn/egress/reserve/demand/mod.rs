use std::{mem, num::NonZero};

use dope_core::{driver::route::table::conn, io::transfer};
use o3::buffer::resident::bound;
pub use prefix::Prefix;

use dope_net::link::egress::{self, lane};

use crate::network::conn::egress::reserve::Capacity;

mod prefix;

/// Reserve policy carried by one retained egress storage.
pub trait Mode: Sized {
    type Bound: bound::Bound;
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
    capacity: Option<(Capacity<PREFIX>, G::Finite)>,
}

impl<G: bound::Bound, const PREFIX: usize> Guaranteed<G, PREFIX> {
    pub(crate) const fn bounds(&self) -> Option<(G::Finite, Capacity<PREFIX>)> {
        match self.capacity {
            Some((capacity, proof)) => Some((proof, capacity)),
            None => None,
        }
    }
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

    pub(crate) fn into_parts(self) -> (egress::Config, lane::LaneCount, M) {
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
    fn provision(config: egress::Config, routes: conn::Capacity) -> Provision<Self> {
        Provision::Direct(Self::prepare(config, routes))
    }
}

impl<G: bound::Bound, const PREFIX: usize> Mode for Guaranteed<G, PREFIX> {
    type Bound = G;
    fn provision(config: egress::Config, routes: conn::Capacity) -> Provision<Self> {
        const { assert!(PREFIX > 0 && PREFIX <= transfer::MAX_BYTES) }
        let mut setup = Setup {
            config,
            routes,
            mode: Self { capacity: None },
        };
        let bound::Limit::AtMost(body, proof) = G::LIMIT else {
            return Provision::Direct(setup);
        };
        let Some(total) = PREFIX.checked_add(body) else {
            return Provision::Direct(setup);
        };
        if total > transfer::MAX_BYTES {
            return Provision::Direct(setup);
        }
        let chunk = transfer::NonZero::fixed_size::<PREFIX>();
        let body = body as u32;
        let resident = egress::Resident::new(total as u32);
        let req = egress::Credit::new(egress::Entries::new(2), resident);
        if !config.fits_all(routes.into(), req) {
            return Provision::Direct(setup);
        }
        let Some(headers) = setup.config.chunks(chunk) else {
            return Provision::Direct(setup);
        };
        setup.mode.capacity = Some((Capacity::from_valid(body), proof));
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
    assert!(mem::size_of::<Guaranteed<bound::AtMost<0>, 1>>() == mem::size_of::<u32>());
};
