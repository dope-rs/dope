use crate::network::conn::egress::{
    credit,
    metadata::{arena, pool::store::index::Index},
    reserve::demand,
};
use dope_core::{
    dope_sys::io::socket::msg::{Header, Iovec},
    driver::{self, route::Identity},
    io::{socket::msg, transfer},
};
use dope_net::link::egress::{Invalid, create, data};
use o3::depot::arena::pool::{self, recycle};
use std::{
    marker,
    mem::{MaybeUninit, size_of},
    ptr::NonNull,
};

pub(crate) mod raw;

pub(crate) struct Storage<
    'd,
    ID: Identity,
    B: data::raw::Payload<'d>,
    K: Copy,
    const IOV: usize,
    D: demand::Mode,
    O,
> {
    pub(crate) lanes: arena::Arena<'d, B, K, O, credit::Ready<'d>, ID, D, B::Position>,
    pub(crate) flights: recycle::Store<Entry<'d, IOV>>,
}

impl<'d, ID: Identity, B: data::raw::Payload<'d>, K: Copy, const IOV: usize, D: demand::Mode, O>
    Storage<'d, ID, B, K, IOV, D, O>
{
    pub(crate) fn try_new(
        setup: demand::Setup<D>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, create::Error>
    where
        O: Default,
    {
        const {
            assert!(IOV != 0, "egress IOV must be non-zero");
            assert!(
                IOV <= msg::MAX_IOVECS,
                "egress IOV exceeds the platform limit"
            );
        }
        let (config, len, mode) = setup.into_parts();
        let credits = arena::Store::try_lanes(config, len).map_err(create::Error::Allocation)?;
        let lanes =
            arena::Arena::try_driver(&driver.regions().0, mode, credits, driver.driver_ref())?;
        let flights =
            recycle::Store::try_new(config.flights(len)).map_err(create::Error::Allocation)?;
        Ok(Self { lanes, flights })
    }
}

/// Pinned descriptor storage for one in-flight vectored send.
pub(crate) struct Entry<'d, const IOV: usize> {
    pub(in crate::network::conn) iovecs: [MaybeUninit<Iovec>; IOV],
    pub(in crate::network::conn) header: MaybeUninit<Header>,
    completion: MaybeUninit<(Index<'d>, transfer::Len)>,
    _pin: marker::PhantomPinned,
}

impl<const IOV: usize> Default for Entry<'_, IOV> {
    fn default() -> Self {
        Self {
            iovecs: [MaybeUninit::uninit(); IOV],
            header: MaybeUninit::uninit(),
            completion: MaybeUninit::uninit(),
            _pin: marker::PhantomPinned,
        }
    }
}

pub(crate) struct Lease<'d, const IOV: usize> {
    buffer: NonNull<pool::raw::Entry<Entry<'d, IOV>>>,
}

impl<const IOV: usize> Drop for Lease<'_, IOV> {
    fn drop(&mut self) {
        raw::recycle(self);
    }
}

impl<'d, const IOV: usize> Lease<'d, IOV> {
    pub(crate) fn prefix(&mut self, actual: transfer::Len) -> Result<(), Invalid> {
        let (_, maximum) = raw::completion(self);
        if actual > *maximum {
            return Err(Invalid::Excess {
                actual,
                maximum: *maximum,
            });
        }
        *maximum = actual;
        Ok(())
    }

    pub(crate) fn release(mut self) -> (Index<'d>, transfer::Len) {
        *raw::completion(&mut self)
    }
}

const _: () = {
    let word = size_of::<usize>();
    assert!(size_of::<Lease<'static, 32>>() == word);
    assert!(size_of::<Option<Lease<'static, 32>>>() == word);
    assert!(size_of::<Entry<'static, 32>>() <= 768);
};
