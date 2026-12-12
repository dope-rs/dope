use std::{marker, mem};

use demands::slots;
use dope_core::driver::{
    route::{Identity, KeyTag, table::conn},
    settings::{self, claim, demands, errors},
};

use crate::{app::receive, network::listener::native};

/// Startup-only driver-resource layout for one listener route.
pub struct Layout<ID: Identity, I, N = native::Fixed> {
    connections: conn::Capacity,
    input: crate::Family<(I, ID, N)>,
}

impl<ID: Identity, I, N> Clone for Layout<ID, I, N> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<ID: Identity, I, N> Copy for Layout<ID, I, N> {}

impl<ID: Identity, I, N> PartialEq for Layout<ID, I, N> {
    fn eq(&self, other: &Self) -> bool {
        self.connections == other.connections
    }
}

impl<ID: Identity, I, N> Eq for Layout<ID, I, N> {}

impl<ID: Identity, I, N> Layout<ID, I, N>
where
    I: receive::Resources,
{
    pub const fn new(cap: conn::Capacity) -> Self {
        Self {
            connections: cap,
            input: marker::PhantomData,
        }
    }
}

impl<ID: Identity, I, N: native::Policy> settings::Resource for Layout<ID, I, N>
where
    I: receive::Resources,
{
    type Domains = I::Domains;

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        let slots = slots::Slots::from(self.connections);
        let claim = claim::Claim::new(settings::Routes::singleton::<ID>())
            .schedule(settings::Schedule::new(slots, slots));
        needs.include(if N::ORDINARY {
            claim.streams(slots)
        } else {
            claim.files(demands::Files::accept(demands::Accept::from(
                self.connections,
            )))
        })
    }
}

const _: () = assert!(
    mem::size_of::<Layout<KeyTag<0>, receive::Delivery<receive::Borrowed, false, false>>>()
        == mem::size_of::<conn::Capacity>()
);
