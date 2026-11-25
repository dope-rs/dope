use std::ptr;

use dope_core::{driver, driver::route::Identity, io::socket::msg};
use dope_net::link::egress::data;
use o3::depot::arena::pool::recycle;

use dope_net::link::egress::create;
use crate::network::connection::egress::{credit, flight};
use crate::network::connection::egress::metadata::arena;
use crate::network::connection::egress::reserve::demand;

pub(crate) struct Storage<'d, ID: Identity, B: data::raw::Payload<'d>,
    K: Copy, const IOV: usize, D: demand::Mode>
{
    pub(crate) lanes: arena::Arena<
        'd, B, K, Option<flight::Lease<'d, IOV>>,
        credit::Ready<'d>, ID, D, B::Position,
    >,
    pub(crate) flights: recycle::Store<flight::Entry<IOV>>,
}

impl<'d, ID: Identity, B: data::raw::Payload<'d>, K: Copy,
    const IOV: usize, D: demand::Mode> Storage<'d, ID, B, K, IOV, D>
{
    /// # Safety
    /// Native readers and payloads are retired. This consumes the fields; the caller
    /// must not use or automatically drop this storage afterward.
    pub(crate) unsafe fn drop_backing(&mut self) {
        let storage = ptr::from_mut(self);
        let pool = unsafe { ptr::addr_of_mut!((*storage).lanes.pool) };
        unsafe { ptr::drop_in_place(ptr::addr_of_mut!((*pool).store)) };
        let credit = unsafe { &mut *ptr::addr_of_mut!((*pool).credit) };
        credit.drop_grants();
        unsafe {
            ptr::drop_in_place(credit);
            ptr::drop_in_place(ptr::addr_of_mut!((*pool).mode));
        }
        let slots = unsafe { &mut *ptr::addr_of_mut!((*storage).lanes.slots) };
        for lane in slots.iter_mut() {
            if let Some(descriptor) = lane.take() {
                unsafe { descriptor.retire() };
            }
        }
        unsafe {
            ptr::drop_in_place(slots);
            ptr::drop_in_place(ptr::addr_of_mut!((*storage).flights));
        }
    }

    pub(crate) fn try_new(
        setup: demand::Setup<D>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<Self, create::Error> {
        const {
            assert!(IOV != 0, "egress IOV must be non-zero");
            assert!(IOV <= msg::MAX_IOVECS, "egress IOV exceeds the platform limit");
        }
        let (config, len, mode) = setup.into_parts();
        let credits = arena::Store::try_lanes(config, len).map_err(create::Error::Allocation)?;
        let lanes = arena::Arena::try_driver(
            &driver.regions().0, mode, credits, driver.driver_ref(),
        )?;
        let flights = recycle::Store::try_new(config.flights(len))
            .map_err(create::Error::Allocation)?;
        Ok(Self { lanes, flights })
    }
}
