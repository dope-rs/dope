use crate::network::{
    Path, Shared,
    conn::{
        Columns,
        egress::{
            credit,
            metadata::{arena, pool::Pool},
            reserve::demand,
        },
    },
    wire::send::{Availability, reclaim::Proof},
};
use dope_core::{
    driver::{
        self,
        route::{Identity, KeyTag},
    },
    io::{socket::msg, transfer},
};
use dope_net::link::egress::create;
use o3::base::cell::region;
use o3::depot::arena::{pool::recycle, slab::sibling};
use std::{marker::PhantomData, mem::size_of, pin::Pin};

pub(crate) struct Prepared<'d, B, K: Copy, const IOV: usize, D: demand::Mode, O> {
    pub(crate) columns: Columns<'d, B, K, D, O>,
    pub(crate) flights: recycle::Slots<Entry<'d, IOV>>,
}

pub(crate) struct Storage<'d, ID: Identity, B, K: Copy, const IOV: usize, D: demand::Mode, O> {
    pub(crate) lanes: Pool<'d, ID, B, K, D, O>,
    pub(crate) flights: Flights<'d, ID, IOV>,
}

impl<'d, ID: Identity, B, K: Copy, const IOV: usize, D: demand::Mode, O>
    Storage<'d, ID, B, K, IOV, D, O>
{
    pub(crate) fn bind(
        driver: driver::Reference<'d>,
        columns: Shared<'d, ID, Columns<'d, B, K, D, O>>,
        flights: recycle::Stock<'d, (Path<ID>, ()), Entry<'d, IOV>, (), false>,
    ) -> Self {
        Self {
            lanes: Pool { columns, driver },
            flights: Flights(flights),
        }
    }
}

impl<'d, B, K: Copy, const IOV: usize, D: demand::Mode, O: Default> Prepared<'d, B, K, IOV, D, O> {
    pub(crate) fn try_new(
        setup: demand::Setup<D>,
        driver: &mut driver::Local<'d>,
        controls: impl Iterator<Item = O>,
    ) -> Result<Self, create::Error> {
        const {
            assert!(IOV != 0, "egress IOV must be non-zero");
            assert!(
                IOV <= msg::MAX_IOVECS,
                "egress IOV exceeds the platform limit"
            );
        }
        let (config, len, mode) = setup.into_parts();
        let credits = arena::Store::try_lanes(config, len).map_err(create::Error::Allocation)?;
        let token = &driver.regions().0;
        let table = sibling::States::try_states(credits.accounts, controls)
            .map_err(create::Error::Allocation)?
            .try_slab(token, config.entries().raw(), mode)
            .map_err(create::Error::Allocation)?;
        let columns = match table.try_bind(token) {
            Ok(columns) => columns,
            Err(cause) => return Err(credit::Ready::error(len, cause)),
        };
        let flights =
            recycle::Slots::try_new(config.flights(len)).map_err(create::Error::Allocation)?;
        Ok(Self { columns, flights })
    }
}

/// Pinned descriptor storage for one in-flight vectored send.
#[pin_project::pin_project(!Unpin)]
pub(crate) struct Entry<'d, const IOV: usize> {
    pub(in crate::network::conn) message: msg::Storage<IOV>,
    pub(in crate::network::conn) completion: transfer::Len,
    driver: PhantomData<region::Identity<'d>>,
}

impl<const IOV: usize> Default for Entry<'_, IOV> {
    fn default() -> Self {
        Self {
            message: msg::Storage::default(),
            completion: transfer::Len::ZERO,
            driver: PhantomData,
        }
    }
}

pub(crate) struct Flights<'d, ID: Identity, const IOV: usize>(
    recycle::Stock<'d, (Path<ID>, ()), Entry<'d, IOV>, (), false>,
);

pub(crate) struct Lease<'d, ID: Identity, const IOV: usize>(
    recycle::Home<'d, (Path<ID>, ()), Entry<'d, IOV>, ()>,
);

impl<'d, ID: Identity, const IOV: usize> Flights<'d, ID, IOV> {
    pub(in crate::network::conn) fn take(&self) -> Option<Lease<'d, ID, IOV>> {
        self.0.take().map(Lease)
    }

    pub(in crate::network::conn) fn pin<'a>(
        &'a self,
        lease: &'a mut Lease<'d, ID, IOV>,
    ) -> Pin<&'a mut Entry<'d, IOV>> {
        self.0.pin(&mut lease.0)
    }

    pub(in crate::network::conn) fn recycle(&self, lease: Lease<'d, ID, IOV>) {
        self.0.recycle(lease.0);
    }

    pub(crate) fn reclaim(&self, lane: &mut Option<Lease<'d, ID, IOV>>) -> Availability {
        let Some(lease) = lane.take() else {
            return Availability::Unchanged;
        };
        self.recycle(lease);
        Availability::Released
    }

    pub(in crate::network::conn) fn release<S: Proof>(
        &self,
        lease: Lease<'d, ID, IOV>,
        sent: transfer::Len,
    ) -> Option<transfer::NonZero> {
        let count = if S::RETAINS_DIRECT_INPUT {
            sent
        } else {
            self.0.view(&lease.0).completion
        };
        self.recycle(lease);
        count.nonzero()
    }
}

const _: () = {
    let word = size_of::<usize>();
    assert!(size_of::<Lease<'static, KeyTag<0>, 32>>() == word);
    assert!(size_of::<Option<Lease<'static, KeyTag<0>, 32>>>() == word);
    assert!(size_of::<Entry<'static, 32>>() <= 768);
};
