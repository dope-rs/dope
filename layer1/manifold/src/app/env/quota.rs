use std::{mem, num};

use dope_core::{
    driver::route::{Identity, table::conn::Capacity},
    io::socket,
};
use dope_runtime::random;
use o3::{alloc, base::cell::region};

use crate::network::listener;

/// Per-address connection admission chosen before listener construction.
#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub struct PerIp(Option<num::NonZero<u32>>);

impl PerIp {
    pub const UNLIMITED: Self = Self(None);

    pub const fn fixed<const CONNECTIONS: u32>() -> Self {
        const { assert!(CONNECTIONS > 0) };
        Self(num::NonZero::new(CONNECTIONS))
    }

    pub const fn limit(self) -> Option<num::NonZero<u32>> {
        self.0
    }
}

impl From<num::NonZero<u32>> for PerIp {
    fn from(limit: num::NonZero<u32>) -> Self {
        Self(Some(limit))
    }
}

const _: () = {
    assert!(mem::size_of::<PerIp>() == mem::size_of::<u32>());
    assert!(mem::align_of::<PerIp>() == mem::align_of::<u32>());
};

pub trait Policy {
    const PER_IP: PerIp;
}

pub struct Standard;

impl Policy for Standard {
    const PER_IP: PerIp = PerIp::fixed::<256>();
}

pub trait Family: socket::Prepared {
    type PerIp: Copy + Default;
    type Quota<'d, ID: Identity>;

    fn quota<'d, ID: Identity, P: Policy>(
        per_ip: Self::PerIp,
        capacity: Capacity,
        hash: random::HashState<'d>,
        lane: region::Token<crate::Lane<'d, ID>>,
    ) -> Result<Self::Quota<'d, ID>, alloc::Error>;
}

impl Family for socket::Inet {
    type PerIp = Option<PerIp>;
    type Quota<'d, ID: Identity> = listener::Limits<'d, ID>;

    fn quota<'d, ID: Identity, P: Policy>(
        per_ip: Option<PerIp>,
        capacity: Capacity,
        hash: random::HashState<'d>,
        lane: region::Token<crate::Lane<'d, ID>>,
    ) -> Result<listener::Limits<'d, ID>, alloc::Error> {
        listener::Limits::try_new(per_ip.unwrap_or(P::PER_IP), capacity, hash, lane)
    }
}

impl Family for socket::Unix {
    type PerIp = ();
    type Quota<'d, ID: Identity> = ();

    fn quota<'d, ID: Identity, P: Policy>(
        (): (),
        _: Capacity,
        _: random::HashState<'d>,
        _: region::Token<crate::Lane<'d, ID>>,
    ) -> Result<(), alloc::Error> {
        Ok(())
    }
}
