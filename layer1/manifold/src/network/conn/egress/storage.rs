use crate::network::conn::egress::metadata::pool::store::index::Index;
use dope_core::{
    dope_sys::io::socket::msg::{Header, Iovec},
    io::transfer,
};
use dope_net::link::egress::Invalid;
use o3::depot::{arena::pool, array::copy};
use std::{
    marker,
    mem::{ManuallyDrop, MaybeUninit, size_of},
    pin,
    ptr::{self, NonNull},
};

use dope_core::{driver, driver::route::Identity, io::socket::msg};
use dope_net::link::egress::data;
use o3::depot::arena::pool::recycle;

use crate::network::conn::egress::credit;
use crate::network::conn::egress::metadata::arena;
use crate::network::conn::egress::reserve::demand;
use dope_net::link::egress::create;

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
    pub(crate) flights: recycle::Store<Entry<IOV>>,
}

impl<'d, ID: Identity, B: data::raw::Payload<'d>, K: Copy, const IOV: usize, D: demand::Mode, O>
    Storage<'d, ID, B, K, IOV, D, O>
{
    /// # Safety
    /// Native readers and payloads are retired. This consumes the fields; the caller
    /// must not use or automatically drop this storage afterward.
    pub(crate) unsafe fn drop_backing(&mut self) {
        let storage = ptr::from_mut(self);
        let pool = unsafe { ptr::addr_of_mut!((*storage).lanes.pool) };
        unsafe { ptr::drop_in_place(ptr::addr_of_mut!((*pool).store)) };
        let credit = unsafe { &mut *ptr::addr_of_mut!((*pool).credit) };
        unsafe {
            ptr::drop_in_place(credit);
            ptr::drop_in_place(ptr::addr_of_mut!((*pool).mode));
        }
        let slots = unsafe { &mut *ptr::addr_of_mut!((*storage).lanes.slots) };
        unsafe {
            ptr::drop_in_place(slots);
            ptr::drop_in_place(ptr::addr_of_mut!((*storage).flights));
        }
    }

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
pub(crate) struct Entry<const IOV: usize> {
    pub(crate) iovecs: copy::Vec<Iovec, IOV>,
    header: MaybeUninit<Header>,
    pub(crate) bytes: transfer::Len,
    pin: marker::PhantomData<marker::PhantomPinned>,
}

impl<const IOV: usize> Entry<IOV> {
    pub(crate) fn len(self: pin::Pin<&Self>) -> transfer::Len {
        self.bytes
    }

    pub(crate) fn vectored<'a>(self: pin::Pin<&'a mut Self>) -> msg::Vectored<'a, IOV> {
        // SAFETY: the lane cannot acknowledge or clear entries before release.
        let flight = unsafe { self.get_unchecked_mut() };
        // SAFETY: entry and descriptor owners remain retained through release.
        unsafe { msg::raw::Vectored::retain((&mut flight.header, &flight.iovecs, flight.bytes)) }
    }
}

impl<const IOV: usize> Default for Entry<IOV> {
    fn default() -> Self {
        Self {
            iovecs: copy::Vec::new(),
            header: MaybeUninit::uninit(),
            bytes: transfer::Len::ZERO,
            pin: marker::PhantomData,
        }
    }
}

impl<const IOV: usize> Entry<IOV> {
    fn reset(self: pin::Pin<&mut Self>) {
        // SAFETY: the lease reached terminal release; pinned fields do not move.
        let flight = unsafe { self.get_unchecked_mut() };
        flight.iovecs = copy::Vec::new();
        flight.bytes = transfer::Len::ZERO;
    }
}

pub(crate) struct Lease<'d, const IOV: usize> {
    pub(crate) buffer: NonNull<pool::raw::Entry<Entry<IOV>>>,
    pub(crate) head: Index<'d>,
}

impl<const IOV: usize> Drop for Lease<'_, IOV> {
    fn drop(&mut self) {
        let mut buffer = unsafe { pool::raw::Unique::from_raw(self.buffer) };
        buffer.get_mut().reset();
        drop(buffer);
    }
}

impl<'d, const IOV: usize> Lease<'d, IOV> {
    pub(crate) unsafe fn prefix(&mut self, actual: transfer::Len) -> Result<(), Invalid> {
        // SAFETY: this lease exclusively retains the same completed native descriptor.
        let flight = unsafe { &mut *self.buffer.cast::<Entry<IOV>>().as_ptr() };
        let maximum = flight.bytes;
        if actual > maximum {
            return Err(Invalid::Excess { actual, maximum });
        }
        flight.bytes = actual;
        Ok(())
    }

    pub(crate) unsafe fn release(self) -> (Index<'d>, transfer::Len) {
        let this = ManuallyDrop::new(self);
        let mut buffer = unsafe { pool::raw::Unique::from_raw(this.buffer) };
        let bytes = buffer.get().len();
        buffer.get_mut().reset();
        drop(buffer);
        (this.head, bytes)
    }
}

const _: () = {
    let word = size_of::<usize>();
    assert!(size_of::<Lease<'static, 32>>() == 2 * word);
    assert!(size_of::<Option<Lease<'static, 32>>>() == 2 * word);
    assert!(size_of::<Entry<32>>() <= 768);
};
