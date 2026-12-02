use dope_core::driver::{
    self,
    receive::credit,
    route::{Identity, table::conn},
    settings,
};
use o3::{
    depot,
    depot::{index::Initialized, queue::pool},
};

use crate::network::connection::event;
use crate::network::connection::pool::recv::storage;
use crate::network::connection::pool::recv::storage::queue;
use crate::network::wire::receive::mode::{Disabled, Enabled, Flag, Parking};

/// # Safety
/// Successful construction initializes every logical slot in the supplied capacity.
/// Empty storage projects every admitted logical table slot to its initialized unit.
pub unsafe trait Mode: Flag {
    type Storage<'d, R>;
    type Bound<'a, 'd: 'a, R: 'a>: queue::Ops<'d, R>;

    fn binding<'a, 'storage: 'a, 'd: 'storage, ID: Identity, R: 'storage>(
        storage: &'a Self::Bound<'storage, 'd, R>,
    ) -> Self::Binding<'a, 'd, ID>;

    fn credits<'a, 'd, R>(_: &'a Self::Storage<'d, R>) -> Option<&'a credit::Storage<'d>> {
        None
    }

    fn credit<'s, 'a, 'd: 'a, R: 'a>(
        _: &'s Self::Bound<'a, 'd, R>,
    ) -> Option<credit::Slot<'s, 'd>> {
        None
    }

    /// Allocates this mode's retained storage for one admitted pool.
    fn try_storage<'d, R>(
        cap: conn::Capacity,
        bufs: settings::Buffers,
        driver: driver::Reference<'d>,
    ) -> std::result::Result<Self::Storage<'d, R>, dope_net::Resource>;

    /// Retains the original admitted slot's exclusive storage borrow.
    fn bind<'a, 'd: 'a, R: 'a>(
        slot: depot::raw::Proof<(&'a mut Self::Storage<'d, R>, usize), Initialized<()>>,
    ) -> Self::Bound<'a, 'd, R>;
}

// SAFETY: each admitted logical table slot projects to the initialized unit.
// The complete exclusive storage loan prevents competing mutable projections.
unsafe impl storage::raw::Mode for Disabled {
    type Storage<'d, R> = ();
    type Bound<'a, 'd: 'a, R: 'a> = &'a mut ();

    fn binding<'a, 'storage: 'a, 'd: 'storage, ID: Identity, R: 'storage>(
        _: &'a Self::Bound<'storage, 'd, R>,
    ) -> Self::Binding<'a, 'd, ID> {
        crate::network::wire::receive::mode::Direct::NEW
    }

    fn try_storage<'d, R>(
        _: conn::Capacity,
        _: settings::Buffers,
        _: driver::Reference<'d>,
    ) -> std::result::Result<(), dope_net::Resource> {
        Ok(())
    }

    fn bind<'a, 'd: 'a, R: 'a>(
        slot: depot::raw::Proof<(&'a mut (), usize), Initialized<()>>,
    ) -> Self::Bound<'a, 'd, R> {
        slot.into_inner().0
    }
}

// SAFETY: allocation and binding retain the same fixed event lanes.
unsafe impl storage::raw::Mode for Parking {
    type Storage<'d, R> = storage::Parking<'d, R>;
    type Bound<'a, 'd: 'a, R: 'a> = pool::raw::Lane<'a, event::Completion<'d, R>>;

    fn binding<'a, 'storage: 'a, 'd: 'storage, ID: Identity, R: 'storage>(
        _: &'a Self::Bound<'storage, 'd, R>,
    ) -> Self::Binding<'a, 'd, ID> {
        crate::network::wire::receive::mode::Direct::NEW
    }

    fn try_storage<'d, R>(
        cap: conn::Capacity,
        bufs: settings::Buffers,
        _: driver::Reference<'d>,
    ) -> std::result::Result<storage::Parking<'d, R>, dope_net::Resource> {
        storage::Parking::try_new(cap, bufs)
    }

    fn bind<'a, 'd: 'a, R: 'a>(
        slot: depot::raw::Proof<(&'a mut Self::Storage<'d, R>, usize), Initialized<()>>,
    ) -> Self::Bound<'a, 'd, R> {
        let (storage, index) = slot.into_inner();
        use o3::depot::raw::Proof;
        // SAFETY: the paired table proved this index in the unchanged event extent.
        unsafe { Proof::new((&mut storage.events, index)) }.into()
    }
}

// SAFETY: the admitted event and credit extents share one original connection table.
unsafe impl storage::raw::Mode for Enabled {
    type Storage<'d, R> = storage::Retained<'d, R>;
    type Bound<'a, 'd: 'a, R: 'a> = storage::Loan<'a, 'd, R>;

    fn binding<'a, 'storage: 'a, 'd: 'storage, ID: Identity, R: 'storage>(
        storage: &'a Self::Bound<'storage, 'd, R>,
    ) -> Self::Binding<'a, 'd, ID> {
        storage.get()
    }

    fn credits<'a, 'd, R>(storage: &'a Self::Storage<'d, R>) -> Option<&'a credit::Storage<'d>> {
        Some(&storage.credit)
    }

    fn credit<'s, 'a, 'd: 'a, R: 'a>(
        storage: &'s Self::Bound<'a, 'd, R>,
    ) -> Option<credit::Slot<'s, 'd>> {
        Some(storage.get())
    }

    fn try_storage<'d, R>(
        cap: conn::Capacity,
        bufs: settings::Buffers,
        driver: driver::Reference<'d>,
    ) -> std::result::Result<storage::Retained<'d, R>, dope_net::Resource> {
        retained(cap, bufs, driver)
    }

    fn bind<'a, 'd: 'a, R: 'a>(
        slot: depot::raw::Proof<(&'a mut Self::Storage<'d, R>, usize), Initialized<()>>,
    ) -> Self::Bound<'a, 'd, R> {
        let (storage, index) = slot.into_inner();
        // SAFETY: this mode retains the exact admitted event and credit owners.
        unsafe { bind_retained(storage, index) }
    }
}

/// Retains driver-backed credit and buffers for one admitted pool.
fn retained<'d, R>(
    cap: conn::Capacity,
    bufs: settings::Buffers,
    driver: driver::Reference<'d>,
) -> std::result::Result<storage::Retained<'d, R>, dope_net::Resource> {
    let credit = driver
        .scheduler()
        .try_storage(cap)
        .map_err(dope_net::Resource::Credit)?;
    storage::Retained::try_new(cap, bufs, credit)
}

/// # Safety
/// The index belongs to the original table paired with this retained storage.
unsafe fn bind_retained<'a, 'd: 'a, R>(
    storage: &'a mut storage::Retained<'d, R>,
    index: usize,
) -> storage::Loan<'a, 'd, R> {
    use o3::depot::raw::Proof;
    // SAFETY: admission supplies the exact lane; the returned loan retains its allocation.
    let events = unsafe { Proof::new((&mut storage.events.events, index)) }.into();
    // SAFETY: retained constructs credit and event storage from the same logical
    // capacity; this original owner and its active generation remain borrowed.
    let credit = unsafe { Proof::new((&storage.credit, index)) }.into();
    storage::Loan::new(events, credit)
}
