use std::{marker, ops};

use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        self, life,
        result::SubmitCause,
        retained::flight::{self, cancel},
        route::{Identity, indices, lease},
        schedule,
    },
    executor,
};
use o3::{buffer, mem::Return};

use crate::file::read::{
    Buffer, CreateError, Error, FREE, Port, Release, Slot, WORK,
    entry::{Phase, Reply, Scratch},
};

/// The installed owner retains the port and native flight group until Finish.
pub struct Reader<'p, 'd, ID: Identity, R: Return = Release<Buffer<'d>>> {
    pub(super) port: &'p Port<'d, R>,
    _route: lease::Owner<'d, ID>,
    flights: flight::raw::Slots<'d, ID>,
    pub(super) closing: Option<indices::SlotIndex>,
    pub(super) free: Option<Box<Scratch>>,
}

impl<ID: Identity, R: Return> Unpin for Reader<'_, '_, ID, R> {}

impl<'p, 'd, ID: Identity, R: Return<Item: buffer::raw::Target>> Reader<'p, 'd, ID, R> {
    pub fn try_new(
        port: &'p Port<'d, R>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, CreateError> {
        if port.bound.get() {
            return Err(CreateError::Bound);
        }
        let mut route = lease::Owner::try_reserve(driver).map_err(CreateError::Route)?;
        let flights = route
            .driver()
            .storage()
            .try_flights(flight::Need::<ID>::new(flight::Capacity::table(
                port.capacity,
            )))
            .map_err(CreateError::Allocation)?
            .slots();
        port.bound.set(true);
        Ok(Self {
            port,
            _route: route.commit(),
            flights,
            closing: None,
            free: None,
        })
    }

    pub(super) fn fail(&mut self, slot: &Slot<'_, 'd, R>, cause: Error) -> ops::ControlFlow<()> {
        slot.state().fail(cause);
        self.port.settle(slot)
    }

    pub(super) fn close(&mut self) {
        if self.port.accepting.replace(false) {
            self.closing = Some(indices::SlotIndex::ZERO);
        }
    }

    pub(super) fn advance(
        &mut self,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let port = self.port;
        loop {
            let Some(lease) = turn.app().lease() else {
                return;
            };
            let slot = if let Some((slot, ())) = port.slots.queue::<WORK>().next() {
                let _permit = lease.commit();
                slot
            } else {
                let Some(index) = self.closing else {
                    return;
                };
                self.closing = port.capacity.next(index);
                let Some(slot) = port.slots.get(index.index().into_usize()) else {
                    return;
                };
                let _permit = lease.commit();
                if slot.get::<FREE>().is_some() {
                    continue;
                }
                slot
            };
            let entry = slot.state();
            let canceled = entry.reply.get() != Reply::Waiting;
            let stop = canceled || !port.accepting.get();
            match entry.phase.replace(Phase::Queued) {
                Phase::Queued => {
                    let admitted = if canceled {
                        Err(Error::Cancelled)
                    } else if stop {
                        Err(Error::Shutdown)
                    } else {
                        entry.submit(&self.flights, &mut self.free, driver.context())
                    };
                    match admitted {
                        Ok(flight) => entry.phase.set(Phase::Active {
                            flight,
                            stopping: false,
                        }),
                        Err(Error::Submission(cause))
                            if matches!(cause.cause(), SubmitCause::Full) =>
                        {
                            slot.push::<WORK>(());
                            return;
                        }
                        Err(cause) => {
                            if self.fail(&slot, cause).is_break() {
                                turn.app().defer();
                            }
                        }
                    }
                }
                Phase::Active {
                    mut flight,
                    mut stopping,
                } => {
                    let mut retry = false;
                    let mut rejected = None;
                    if stop && !stopping {
                        let result = flight.stop(driver.context());
                        retry = matches!(result, Ok(cancel::Outcome::Deferred));
                        stopping = !retry;
                        rejected = result.err();
                    }
                    entry.phase.set(Phase::Active { flight, stopping });
                    if let Some(ref cause) = rejected {
                        driver.rejected(cause);
                    }
                    if retry {
                        slot.push::<WORK>(());
                        return;
                    }
                }
                Phase::Done => entry.phase.set(Phase::Done),
            }
        }
    }
}

impl<ID: Identity, R: Return> Drop for Reader<'_, '_, ID, R> {
    fn drop(&mut self) {
        self.port.accepting.set(false);
        while let Some(mut scratch) = self.free.take() {
            self.free = scratch.next.take();
        }
    }
}

impl<'d, ID: Identity, R: Return<Item: buffer::raw::Target>> executor::raw::Layout<'d>
    for Reader<'_, 'd, ID, R>
{
    type Scope = marker::PhantomData<ID>;
    type ParkPlan = ();
}
