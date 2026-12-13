use crate::network::conn::oneshot::{
    self, Busy, Cancellation, Deadlines, Error, Progress, Rejection, Request, Submission, routes,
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
            external::{Paired, Vacant, errors},
            lookup,
        },
        map,
    },
    mem::slot::Occupied,
};

type Source<'p, 'a, 'd, A, P, B, W, R> = Occupied<'p, Request<'a, 'd, A, P, B, W, R>>;

pub struct Pool<'d, ID: Identity, A: 'd, Address: socket::Prepared, B: 'd>
where
    B: data::StableOwner<'d>,
{
    pub(super) routes: routes::Routes<'d, ID>,
    pub(super) flights: flight::raw::Slots<'d, ID>,
    pub(super) slots:
        Paired<oneshot::raw::Cell<'d, A, Address, B>, Epoch, ID, routes::Local<'d, ID>>,
    pub(super) deadlines: Deadlines<'d>,
}

impl<'d, ID: Identity, A: 'd, Address, B: 'd> Pool<'d, ID, A, Address, B>
where
    Address: socket::Prepared,
    B: data::StableOwner<'d>,
{
    pub fn prepare(
        base: indices::Edge,
        cap: table::Capacity,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, dope_net::Resource> {
        let routes = routes::Routes::try_new(base, cap, driver)?;
        let slots = Paired::try_new(cap.count()).map_err(dope_net::Resource::Allocation)?;
        let times = Deadlines::try_new(cap.count()).map_err(dope_net::Resource::Heap)?;
        let flights = driver
            .storage()
            .try_flights(flight::Need::<ID>::new(flight::Capacity::table(cap)))
            .map_err(dope_net::Resource::Allocation)?
            .slots();
        Ok(Self {
            routes,
            flights,
            slots,
            deadlines: times,
        })
    }
    pub fn earliest(&self) -> Option<clock::Deadline<'d>> {
        Some(self.deadlines.first_ref()?.1.at())
    }

    /// Returns one consumed deadline, including a stale owner, or no due work.
    pub fn expire_one(
        &mut self,
        now: clock::Moment<'d>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Option<Progress<A>> {
        let head = self.deadlines.minimum()?;
        if head.priority().at() > now {
            return None;
        }
        let (index, due) = head.remove();
        let Some(access) = oneshot::raw::Access::new(self, index) else {
            return Some(Progress::Idle);
        };
        Some(match oneshot::raw::Entry::try_new(access, due.epoch()) {
            Ok(entry) => entry.cancel(due.timeout(now), driver),
            Err(errors::Lookup::Physical { .. } | errors::Lookup::Generation { .. }) => {
                Progress::Idle
            }
        })
    }

    pub fn submit<'p, 'a, W: Copy, R: Copy>(
        &mut self,
        fds: &outbound::Reserved<'d, ID>,
        source: Source<'p, 'a, 'd, A, Address, B, W, R>,
        driver: &mut driver::Local<'d>,
    ) -> Submission<Source<'p, 'a, 'd, A, Address, B, W, R>> {
        use crate::network::conn::oneshot::raw::cell;

        let index = indices::SlotIndex::from_index(source.offer.key().0);
        let oneshot::raw::Access { slot, position } = match self.try_access(index) {
            Ok(Some(access)) => access,
            Ok(None) => return Err((source, Rejection::Rejected(Error::Position(index)))),
            Err(cause) => return Err((source, Rejection::Outside(cause))),
        };
        let vacant = match Vacant::allocated(slot) {
            Ok(vacant) => vacant,
            Err(slab::Vacancy::Full) => return Err((source, Rejection::Busy(Busy::Slot))),
            Err(slab::Vacancy::NoIdentity) => {
                return Err((source, Rejection::Exhausted(errors::Exhausted)));
            }
        };
        let local = position
            .routes
            .bind(position.index, vacant.key().generation());
        let fd = match fds.bind(local.physical()) {
            Ok(fd) => fd,
            Err(slab::Vacancy::Full) => return Err((source, Rejection::Busy(Busy::Descriptor))),
            Err(slab::Vacancy::NoIdentity) => {
                return Err((source, Rejection::Exhausted(errors::Exhausted)));
            }
        };
        let row = match position.deadlines.try_entry(position.index) {
            Ok(map::Entry::Vacant(row)) => row,
            Ok(map::Entry::Occupied(_)) => return Err((source, Rejection::Busy(Busy::Slot))),
            Err(error) => return Err((source, Rejection::Rejected(Error::Deadline(error)))),
        };
        let spec = source.address.stream_spec();
        let open = match handles::Creation::try_new(driver, position.flights, fd, spec) {
            Ok(open) => open,
            Err(error) => {
                let cause = match error.cause() {
                    result::SubmitCause::Full => Rejection::Busy(Busy::Submit(error)),
                    result::SubmitCause::IdentityExhausted | result::SubmitCause::Reactor(_) => {
                        Rejection::Rejected(Error::Submit(error))
                    }
                };
                return Err((source, cause));
            }
        };
        let source = source.into_inner();
        let payload = source.offer.submit();
        row.insert(routes::Due::Connect {
            epoch: local.parts().epoch(),
            at: source.connect_deadline,
        });
        vacant.insert(oneshot::raw::Cell {
            control: driver.region_token().bind(cell::Control {
                authority: Some(source.authority),
                phase: cell::State::Creating(
                    open,
                    cell::Config {
                        send_window: source.send_window,
                        options: *source.options,
                    },
                ),
            }),
            address: *source.address,
            payload,
        });
        Ok(())
    }

    pub fn try_cancel(
        &mut self,
        local: indices::SlotIndex,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Progress<A>, bounds::Excluded> {
        let Some(access) = self.try_access(local)? else {
            return Ok(Progress::Idle);
        };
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
            Ok(mut entry) => {
                entry.clear_due();
                entry.cancel(Cancellation::Cancelled, driver)
            }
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
    ) -> Result<Option<oneshot::raw::Access<'_, 'd, ID, A, Address, B>>, bounds::Excluded> {
        let index = self.routes.try_index(local)?;
        Ok(oneshot::raw::Access::new(self, index))
    }

    fn next_access(
        &mut self,
        cursor: &mut u32,
    ) -> Option<oneshot::raw::Access<'_, 'd, ID, A, Address, B>> {
        let index = self.routes.indices().nth(*cursor as usize)?;
        *cursor += 1;
        oneshot::raw::Access::new(self, index)
    }

    pub fn has_retries(&self) -> bool {
        self.slots.has_retries()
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
