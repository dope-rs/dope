use crate::network::conn::oneshot::{
    self, Busy, Cancellation, Deadlines, Progress, Rejection, Request, Submission, routes,
};
use dope_core::{
    dope_sys::io::reactor::event::Report,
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
    io::{
        fd::{handles, outbound},
        socket,
    },
};
use dope_net::link::egress::data;
use o3::{
    base::num::Epoch,
    depot::{
        arena::slab::{
            self,
            external::{Vacant, errors, shared},
            lookup,
        },
        heap,
        queue::indexed::fifo,
    },
};

use o3::mem::slot;
use std::{mem::ManuallyDrop, ptr};

pub struct Pool<'d, ID: Identity, A: 'd, Address: socket::Prepared, B: 'd>
where
    B: data::raw::StableOwner<'d>,
{
    pub(super) routes: routes::Routes<'d, ID>,
    pub(super) flights: flight::raw::Slots<'d, ID>,
    pub(super) slots: shared::Storage<oneshot::raw::Cell<'d, A, Address, B>, Epoch, ID>,
    pub(super) retries: fifo::List<routes::Local<'d, ID>, indices::SlotIndex>,
    pub(super) deadlines: Deadlines<'d>,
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
        let slots =
            shared::Storage::try_new(cap.count()).map_err(dope_net::Resource::Allocation)?;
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
        let access = unsafe { oneshot::raw::Access::new(self, index) };
        Some(match oneshot::raw::Entry::try_new(access, due.epoch()) {
            Ok(entry) => entry.cancel(due.timeout(now), driver),
            Err(errors::Lookup::Physical { .. } | errors::Lookup::Generation { .. }) => {
                Progress::Idle
            }
        })
    }

    pub fn try_send<'req>(
        &mut self,
        fds: &outbound::Reserved<'d, ID>,
        local: indices::SlotIndex,
        stored: slot::Occupied<'req, Request<'d, A, Address, B>>,
        driver: &mut driver::Local<'d>,
    ) -> Submission<'req, Request<'d, A, Address, B>> {
        let mut source = ManuallyDrop::new(stored);
        let request = source.get_mut();
        let fields = Request {
            address: &request.address,
            options: request.options,
            authority: ptr::NonNull::from(&mut request.authority),
            payload: ptr::NonNull::from(&mut request.payload),
            connect_deadline: request.connect_deadline,
            send_window: request.send_window,
        };
        // SAFETY: these fields are disjoint and exclusively owned by the request.
        match unsafe { self.submit(fds, local, fields, driver) } {
            Ok(()) => Ok(()),
            Err(cause) => Err((ManuallyDrop::into_inner(source), cause)),
        }
    }

    /// # Safety
    /// Authority and payload are initialized, disjoint, and exclusively owned.
    /// Success consumes both fields. Rejection leaves both with the caller.
    pub(crate) unsafe fn submit(
        &mut self,
        fds: &outbound::Reserved<'d, ID>,
        index: indices::SlotIndex,
        request: Request<'d, ptr::NonNull<A>, &Address, ptr::NonNull<B>>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Rejection> {
        use crate::network::conn::oneshot::raw::cell;

        let oneshot::raw::Access { slot, position } =
            self.try_access(index).map_err(Rejection::Outside)?;
        let vacant = match Vacant::allocated(slot) {
            Ok(vacant) => vacant,
            Err(slab::Vacancy::Full) => return Err(Rejection::Busy(Busy::Slot)),
            Err(slab::Vacancy::IdentityExhausted) => {
                return Err(Rejection::Exhausted(errors::Exhausted));
            }
        };
        let local = position
            .routes
            .bind(position.index, vacant.key().generation());
        let fd = match fds.bind(local.physical()) {
            Ok(fd) => fd,
            Err(slab::Vacancy::Full) => return Err(Rejection::Busy(Busy::Descriptor)),
            Err(slab::Vacancy::IdentityExhausted) => {
                return Err(Rejection::Exhausted(errors::Exhausted));
            }
        };
        let open =
            handles::Creation::try_new(driver, position.flights, fd, request.address.stream_spec())
                .map_err(|error| match error.cause() {
                    result::SubmitCause::Full => Rejection::Busy(Busy::Submit(error)),
                    result::SubmitCause::IdentityExhausted => Rejection::Rejected(error),
                })?;
        // SAFETY: only an empty pool slot reaches this point. Prior releases removed
        // its deadline and the paired heap has exactly the slot allocation's capacity.
        unsafe {
            heap::raw::Source::append(
                position.deadlines,
                (
                    position.index,
                    routes::Due::Connect {
                        epoch: local.parts().epoch(),
                        at: request.connect_deadline,
                    },
                ),
            );
        }
        vacant.insert(oneshot::raw::Cell {
            authority: Some(unsafe { request.authority.as_ptr().read() }),
            address: *request.address,
            phase: cell::State::new(open, request.send_window, request.options),
            payload: unsafe { request.payload.as_ptr().read() },
            offset: 0,
        });
        Ok(())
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
        access: oneshot::raw::Access<'_, 'd, ID, A, Address, B>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Progress<A> {
        match oneshot::raw::Entry::try_at(access) {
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
    ) -> Result<oneshot::raw::Access<'_, 'd, ID, A, Address, B>, bounds::Excluded> {
        let index = self.routes.try_index(local)?;
        // SAFETY: this admission pairs the selected index with its original Pool.
        Ok(unsafe { oneshot::raw::Access::new(self, index) })
    }

    fn next_access(
        &mut self,
        cursor: &mut u32,
    ) -> Option<oneshot::raw::Access<'_, 'd, ID, A, Address, B>> {
        let index = self.routes.indices().nth(*cursor as usize)?;
        *cursor += 1;
        // SAFETY: this Pool's own segment iterator produces the admitted position.
        Some(unsafe { oneshot::raw::Access::new(self, index) })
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
