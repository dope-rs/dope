use std::{marker, ops};

use dope_core::{
    dope_sys::{engine::admit, io::reactor::event::Report},
    driver::{
        self, life,
        result::SubmitCause,
        retained::flight,
        route::{Identity, indices, lease},
        schedule,
    },
    executor,
};
use o3::{base::cell::region, buffer, mem::Return};

use crate::file::read::{
    self, Buffer, CreateError, Error, FREE, Port, Release, Slot, Storage, WORK,
};

type Rest<'d, ID> = region::Seed<'d, (<ID as Identity>::Path, ()), ((),)>;

/// The installed owner retains the port and native flight group until Finish.
pub struct Reader<'p, 'd, ID: Identity, R: Return = Release<Buffer<'d>>> {
    pub(super) port: &'p Port<'d, R>,
    flights: flight::raw::Slots<'d, ID>,
    pub(super) closing: Option<indices::SlotIndex>,
    pub(super) free: Option<Box<read::raw::Scratch>>,
}

impl<ID: Identity, R: Return> Unpin for Reader<'_, '_, ID, R> {}

impl<'p, 'd, ID: Identity, R: Return<Item: buffer::raw::Target>> Reader<'p, 'd, ID, R> {
    pub fn try_new(
        storage: &'p Storage<'d, ID, R>,
        driver: &mut driver::Local<'d>,
        key: region::Seed<'d, (ID::Path, ())>,
    ) -> Result<(Self, Rest<'d, ID>), CreateError> {
        let (_, rest) = lease::Claim::<ID>::new(key);
        let port = storage.port();
        let flights = driver
            .storage()
            .try_flights(flight::Need::<ID>::new(flight::Capacity::table(
                port.capacity,
            )))
            .map_err(CreateError::Allocation)?
            .slots();
        Ok((
            Self {
                port,
                flights,
                closing: None,
                free: None,
            },
            rest,
        ))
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
            let canceled = entry.reply.get() != read::raw::Reply::Waiting;
            let stop = canceled || !port.accepting.get();
            match entry.phase.replace(read::raw::Phase::Queued) {
                read::raw::Phase::Queued => {
                    let admitted = if canceled {
                        Err(Error::Cancelled)
                    } else if stop {
                        Err(Error::Shutdown)
                    } else {
                        read::raw::Entry::submit(
                            &slot,
                            &self.flights,
                            &mut self.free,
                            driver.context(),
                        )
                    };
                    match admitted {
                        Ok(flight) => entry.phase.set(read::raw::Phase::Active {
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
                read::raw::Phase::Active {
                    mut flight,
                    mut stopping,
                } => {
                    let failure = if stop && !stopping {
                        let failure = flight.stop(driver.context()).err();
                        stopping = !matches!(failure, Some(admit::Error::Full(_)));
                        failure
                    } else {
                        None
                    };
                    entry
                        .phase
                        .set(read::raw::Phase::Active { flight, stopping });
                    match failure {
                        Some(admit::Error::Full(_)) => {
                            slot.push::<WORK>(());
                            return;
                        }
                        Some(admit::Error::Rejected(ref cause)) => driver.rejected(cause),
                        None => {}
                    }
                }
                read::raw::Phase::Done => entry.phase.set(read::raw::Phase::Done),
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
