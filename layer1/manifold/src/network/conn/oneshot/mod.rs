use dope_core::dope_sys::io::reactor::event::Report;
use std::{ptr, time};

use dope_core::{
    driver::{
        self,
        life::{self, finish},
        result,
        retained::flight,
        route::{
            Identity, indices,
            table::{self, bounds},
        },
        schedule::clock,
    },
    io::{fd::outbound, socket},
};
pub use error::Error;
use o3::{
    alloc, depot,
    depot::{
        arena::slab::{external::errors, lookup},
        capacity, heap,
        queue::indexed::fifo,
    },
    mem::slot,
};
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

type Deadlines<'d> = alloc::raw::Block<
    heap::raw::Capacity<(routes::Index, routes::Due<'d>), u32, (), capacity::Count, true>,
    u32,
>;
type Submission<'a, R> = Result<(), (slot::Occupied<'a, R>, Rejection)>;

pub struct Pool<'d, ID: Identity, A: 'd, Address: socket::Prepared, B: 'd>
where
    B: data::raw::StableOwner<'d>,
{
    routes: routes::Routes<'d, ID>,
    flights: flight::raw::Slots<'d, ID>,
    slots: table::CellSlab<raw::Cell<'d, A, Address, B>, ID>,
    retries: fifo::List<routes::Local<'d, ID>, indices::SlotIndex>,
    deadlines: Deadlines<'d>,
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
    ) -> Result<Self, dope_net::Resource> {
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
    pub fn earliest(&self) -> Option<clock::Deadline<'d>> {
        // SAFETY: this Pool retains the initialized deadline prefix.
        Some(unsafe { self.deadlines.heap_first() }?.1.at())
    }

    /// Returns one consumed deadline, including a stale owner, or no due work.
    pub fn expire_one(
        &mut self,
        now: clock::Moment<'d>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Option<Progress<A>> {
        // SAFETY: the original prefix retains its initialized minimum.
        let entry = unsafe { self.deadlines.heap_first() }?;
        if entry.1.at() > now {
            return None;
        }
        // SAFETY: removal consumes this exact minimum and updates the same reverse map.
        let (index, due) = unsafe { heap::raw::Source::remove(&mut self.deadlines, 0) };
        // SAFETY: this exact Pool's heap retained the admitted physical position.
        let access = raw::Access::new(unsafe { depot::raw::Proof::new((self, index)) });
        Some(match raw::Entry::try_new(access, due.epoch()) {
            Ok(entry) => entry.cancel(due.timeout(now), driver),
            Err(errors::Lookup::Physical { .. } | errors::Lookup::Generation { .. }) => {
                Progress::Idle
            }
        })
    }

    pub fn try_send<'request>(
        &mut self,
        fds: &outbound::Reserved<'d, ID>,
        local: indices::SlotIndex,
        request: slot::Occupied<'request, Request<'d, A, Address, B>>,
        driver: &mut driver::Local<'d>,
    ) -> Submission<'request, Request<'d, A, Address, B>> {
        let mut source = request.into_uninit();
        // SAFETY: the original request is still initialized and exclusively owned.
        let request = unsafe { source.get_mut().assume_init_mut() };
        let fields = Request {
            address: &request.address,
            options: request.options,
            authority: ptr::NonNull::from(&mut request.authority),
            payload: ptr::NonNull::from(&mut request.payload),
            connect_deadline: request.connect_deadline,
            send_window: request.send_window,
        };
        // SAFETY: successful submission consumes only these two fields. Every
        // refusal returns the same initialized request and its destruction right.
        let outcome = unsafe { raw::submit(self, fds, local, fields, driver) };
        match outcome {
            Ok(()) => Ok(()),
            Err(cause) => Err((unsafe { source.assume_init() }, cause)),
        }
    }

    pub fn try_cancel(
        &mut self,
        local: indices::SlotIndex,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Progress<A>, bounds::Excluded> {
        let access = self.try_access(local)?;
        Ok(Self::cancel_at(access, driver))
    }

    /// Cancels the next position in this pool's own fixed segment.
    /// The cursor is an iterator offset; arbitrary or exhausted offsets end the scan.
    pub fn cancel_next(
        &mut self,
        cursor: &mut u32,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Option<Progress<A>> {
        let access = self.next_access(cursor)?;
        Some(Self::cancel_at(access, driver))
    }

    /// Cancels the retained owner, if the exclusive scan can access one.
    fn cancel_at(
        access: raw::Access<'_, 'd, ID, A, Address, B>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Progress<A> {
        match raw::Entry::try_at(access) {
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
    ) -> Result<raw::Access<'_, 'd, ID, A, Address, B>, bounds::Excluded> {
        let index = self.routes.try_index(local)?;
        // SAFETY: this admission pairs the selected index with its original Pool.
        Ok(raw::Access::new(unsafe {
            depot::raw::Proof::new((self, index))
        }))
    }

    fn next_access(&mut self, cursor: &mut u32) -> Option<raw::Access<'_, 'd, ID, A, Address, B>> {
        let index = self.routes.indices().nth(*cursor as usize)?;
        *cursor += 1;
        // SAFETY: this Pool's own segment iterator produces the admitted position.
        Some(raw::Access::new(unsafe {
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
        _: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) -> Option<A> {
        while let Some(access) = self.next_access(cursor) {
            if let Some(owner) = access.finish() {
                return Some(owner);
            }
        }
        None
    }
}
