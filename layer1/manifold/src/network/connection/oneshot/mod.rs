use std::time;

use dope_core::{
    driver,
    driver::{
        life::{self, finish},
        result,
        retained::flight,
        route::{Identity, indices, table, table::bounds},
    },
    io::{self, socket},
};
pub use error::Error;
use o3::{
    alloc, depot,
    depot::{
        arena::slab::{external::errors, lookup},
        heap,
        queue::indexed::fifo,
    },
};
use raw::{Access, Entry};
pub use request::Request;

use dope_net::link::egress::data;

mod error;
mod request;

/// The caller's original reason for stopping one send.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cancellation {
    Cancelled,
    ConnectTimeout { late_by: time::Duration },
    SendTimeout { late_by: time::Duration },
}

pub enum Progress<A> {
    Idle,
    Pending,
    Complete {
        authority: A,
        result: Result<(), Error>,
    },
}

pub enum Rejection {
    Busy(Busy),
    Rejected(result::SubmitError),
    Outside(bounds::Excluded),
    Exhausted(errors::Exhausted),
}

pub enum Busy {
    Slot,
    Descriptor,
    Submit(result::SubmitError),
}

pub mod raw;
mod routes;

pub struct Pool<'d, ID: Identity, A: 'd, Address: socket::Prepared, B: 'd>
where
    B: data::raw::StableOwner<'d>,
{
    routes: routes::Routes<'d, ID>,
    flights: flight::Slots<'d, ID>,
    slots: table::CellSlab<raw::Cell<'d, A, Address, B>, ID>,
    retries: fifo::List<routes::Local<'d, ID>, indices::SlotIndex>,
    deadlines: alloc::raw::Block<
        heap::raw::Capacity<
            (routes::Index, routes::Due<'d>),
            u32,
            (),
            depot::capacity::Count,
            true,
        >,
        u32,
    >,
}

impl<'d, ID: Identity, A: 'd, Address, B: 'd> Pool<'d, ID, A, Address, B>
where
    Address: socket::Prepared,
    B: data::raw::StableOwner<'d>,
{
    pub fn prepare(
        base: indices::Edge,
        cap: table::Capacity,
        driver: &mut driver::Local<'d>,
    ) -> std::result::Result<Self, dope_net::Resource> {
        let routes = routes::Routes::try_new(base, cap, driver)?;
        let slots = table::CellSlab::try_new(cap).map_err(dope_net::Resource::Allocation)?;
        let retries = fifo::List::try_count(cap).map_err(dope_net::Resource::Allocation)?;
        let shape = heap::raw::Capacity::<_, u32, (), _, true>::try_new(cap.count())
            .map_err(dope_net::Resource::Heap)?;
        let times = shape.allocate().map_err(dope_net::Resource::Heap)?;
        let flights = driver
            .storage()
            .try_flights(flight::Need::<ID>::new(flight::Capacity::table(cap)))
            .map_err(dope_net::Resource::Allocation)?
            .slots();
        Ok(Self {
            routes,
            flights,
            slots,
            retries,
            deadlines: times,
        })
    }
    pub fn try_cancel(
        &mut self,
        local: indices::SlotIndex,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<Progress<A>, bounds::Excluded> {
        let access = self.try_access(local)?;
        Ok(Self::cancel_at(access, driver))
    }

    /// Cancels the next position in this pool's own fixed segment.
    /// The cursor is an iterator offset; arbitrary or exhausted offsets end the scan.
    pub fn cancel_next(
        &mut self,
        cursor: &mut u32,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Option<Progress<A>> {
        let access = self.next_access(cursor)?;
        Some(Self::cancel_at(access, driver))
    }

    /// Cancels the retained owner, if the exclusive scan can access one.
    fn cancel_at(
        access: Access<'_, 'd, ID, A, Address, B>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Progress<A> {
        match Entry::try_at(access) {
            Ok(entry) => entry.cancel(Cancellation::Cancelled, driver),
            Err(
                lookup::Error::Busy { .. }
                | lookup::Error::Free { .. }
                | lookup::Error::Reserved { .. }
                | lookup::Error::Index { .. }
                | lookup::Error::Retired { .. },
            ) => Progress::Idle,
        }
    }

    fn try_access(
        &mut self,
        local: indices::SlotIndex,
    ) -> Result<Access<'_, 'd, ID, A, Address, B>, bounds::Excluded> {
        let index = self.routes.try_index(local)?;
        // SAFETY: this admission pairs the selected index with its original Pool.
        Ok(Access::new(unsafe {
            depot::raw::Proof::new((self, index))
        }))
    }

    fn next_access(&mut self, cursor: &mut u32) -> Option<Access<'_, 'd, ID, A, Address, B>> {
        let index = self.routes.indices().nth(*cursor as usize)?;
        *cursor += 1;
        // SAFETY: this Pool's own segment iterator produces the admitted position.
        Some(Access::new(unsafe {
            depot::raw::Proof::new((self, index))
        }))
    }

    pub fn has_retries(&self) -> bool {
        !self.retries.is_empty()
    }

    pub fn has_io(&self) -> bool {
        !self.slots.is_empty()
    }

    /// Releases the next owner after this driver's kernel operations quiesce.
    pub fn finish_next(
        &mut self,
        cursor: &mut u32,
        _: &mut finish::Finish<'_, 'd, impl io::Report>,
    ) -> Option<A> {
        while let Some(access) = self.next_access(cursor) {
            if let Some(owner) = access.finish() {
                return Some(owner);
            }
        }
        None
    }
}
