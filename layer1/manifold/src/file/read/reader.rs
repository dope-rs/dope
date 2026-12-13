use std::{cell::Cell, marker, ops::ControlFlow, pin::Pin};

use dope_core::{
    Errno,
    dope_sys::{
        engine::admit,
        io::{file::metadata, reactor::event::Report},
    },
    driver::{
        self,
        life::{self, finish::Finish},
        retained::flight,
        route::{Identity, indices, lease, table},
        schedule,
    },
    executor::{self, session::Permit},
    io::{
        event::{Dispatch, Selected},
        fs,
    },
};
use o3::{
    base::cell::region,
    buffer,
    depot::queue::indexed::fifo::resident::{self, Phase, State},
    mem::Return,
};

use crate::file::read::{
    Buffer, CreateError, Domain, Error, MetadataError, Notice, Release, Storage,
    sealed::active::{Active, Refused, Running},
};

type Rest<'d, ID> = region::Seed<'d, (<ID as Identity>::Path, ()), ((),)>;
type Slot<'a, 'p, 'd, R> = resident::Slot<'a, 'p, Domain<'d, R>, Running<'p, 'd, R>>;

/// The installed owner retains the port and native flight group until Finish.
pub struct Reader<'p, 'd, ID: Identity, R: Return = Release<Buffer<'d>>> {
    capacity: table::Capacity,
    run: resident::Run<'p, Domain<'d, R>, Running<'p, 'd, R>>,
    flights: flight::raw::Slots<'d, ID>,
    closing: Cell<Option<indices::SlotIndex>>,
    free: fs::Scratch,
}

impl<ID: Identity, R: Return> Unpin for Reader<'_, '_, ID, R> {}

impl<'p, 'd, ID: Identity, R: Return<Item: buffer::raw::Target>> Reader<'p, 'd, ID, R> {
    pub fn try_new(
        storage: &'p Storage<'d, ID, R>,
        driver: &mut driver::Local<'d>,
        key: region::Seed<'d, (ID::Path, ())>,
    ) -> Result<(Self, Rest<'d, ID>), CreateError> {
        let (_, rest) = lease::Claim::<ID>::new(key);
        let capacity = storage.capacity;
        let flights = driver
            .storage()
            .try_flights(flight::Need::<ID>::new(flight::Capacity::table(capacity)))
            .map_err(CreateError::Allocation)?;
        Ok((
            Self {
                capacity,
                run: storage
                    .port
                    .slots
                    .try_install()
                    .map_err(CreateError::Installed)?,
                flights: flights.slots(),
                closing: Cell::new(None),
                free: fs::Scratch::default(),
            },
            rest,
        ))
    }

    fn active(
        &self,
        index: indices::SlotIndex,
    ) -> Option<(Slot<'_, 'p, 'd, R>, Running<'p, 'd, R>)> {
        let slot = self.run.get(index.index().into_usize())?;
        let running = slot.aux().take()?;
        Some((slot, running))
    }
}

fn notify(notice: Notice<'_>) -> ControlFlow<()> {
    match notice {
        Some(Some(waiter)) => {
            waiter.wake();
        }
        Some(None) => return ControlFlow::Break(()),
        None => {}
    }
    ControlFlow::Continue(())
}

fn completed<B>(notice: Notice<'_>) -> ControlFlow<B> {
    let _ = notify(notice);
    ControlFlow::Continue(())
}

fn metadata<T>(result: Result<Result<T, metadata::Error>, Errno>) -> Result<T, MetadataError> {
    match result {
        Ok(value) => value.map_err(MetadataError::Value),
        Err(cause) => Err(MetadataError::Operation(Error::System(cause))),
    }
}

impl<'d, ID: Identity, R: Return<Item: buffer::raw::Target>> executor::Observer<'d>
    for Reader<'_, 'd, ID, R>
{
    type Scope = marker::PhantomData<ID>;

    const PARK: bool = true;

    fn installed(app: executor::Stage<'_, 'd, Self, true>) {
        app.inspect().run.open();
    }

    fn parked<'i>(
        app: Pin<&Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        permit: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        loop {
            let Some(lease) = turn.app().lease() else {
                return;
            };
            let slot = if let Some(slot) = app.run.next() {
                slot
            } else {
                let Some(index) = app.closing.get() else {
                    return;
                };
                app.closing.set(app.capacity.next(index));
                let Some(slot) = app.run.get(index.index().into_usize()) else {
                    return;
                };
                slot
            };
            let _work = lease.commit();
            let phase = slot.phase();
            if phase == Phase::Done {
                continue;
            }
            if let Some(mut running) = slot.aux().take() {
                let failure = if !running.stopping && (phase != Phase::Active || !app.run.is_open())
                {
                    let failure = running.flight.stop(driver.context()).err();
                    running.stopping = !matches!(failure, Some(admit::Error::Full(_)));
                    failure
                } else {
                    None
                };
                slot.aux().set(Some(running));
                match failure {
                    Some(admit::Error::Full(_)) => {
                        slot.retry();
                        return;
                    }
                    Some(admit::Error::Rejected(ref cause)) => driver.rejected(cause),
                    None => {}
                }
                continue;
            }
            let Some(request) = slot.start() else {
                continue;
            };
            let notice = if phase != Phase::Active {
                Active::fail(request, Error::Cancelled)
            } else if !app.run.is_open() {
                Active::fail(request, Error::Shutdown)
            } else {
                let submit = fs::Submit::new(&app.flights, permit);
                match Active::submit(request, submit, &app.free, driver.context()) {
                    Ok(flight) => {
                        slot.aux().set(Some(Running {
                            flight,
                            stopping: false,
                        }));
                        continue;
                    }
                    Err(Refused::Full) => return,
                    Err(Refused::Failed(notice)) => notice,
                }
            };
            if notify(notice).is_break() {
                turn.app().defer();
            }
        }
    }

    fn stopping(
        app: Pin<&Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        if app.run.close() == State::Open {
            app.closing.set(Some(indices::SlotIndex::ZERO));
        }
    }

    fn waiting<const STOP: bool>(
        app: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if !app.run.is_empty() || app.closing.get().is_some() {
            return ControlFlow::Break(());
        }
        if let Some(waits) = state
            && app.run.pending() != 0
        {
            waits.event(view.regions().0.proof());
        }
        ControlFlow::Continue(())
    }

    fn finished(
        app: Pin<&mut Self>,
        finish: &mut Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        app.run.close();
        app.closing.set(None);
        for slot in app.run.iter() {
            let notice = if let Some(running) = slot.aux().take() {
                running.flight.retire(finish, &app.free)
            } else if let Some(request) = slot.start() {
                Active::fail(request, Error::Shutdown)
            } else {
                continue;
            };
            let _ = notify(notice);
        }
    }

    fn receive<'event>(
        app: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        match event.select() {
            Selected::Read(member) => {
                let Some((slot, Running { flight, stopping })) =
                    app.active(member.get().token().slot())
                else {
                    return ControlFlow::Break(member.dispatch());
                };
                let (flight, member) = match flight {
                    Active::Read(op) => match op.complete(member) {
                        Ok((grant, result)) => {
                            return completed(grant.complete(result.map_err(Error::System)));
                        }
                        Err((op, member)) => (Active::Read(op), member),
                    },
                    Active::Watch(op) => match op.complete(member) {
                        Ok(Ok((finish, batch))) => return completed(finish.complete(batch)),
                        Ok(Err((grant, cause))) => {
                            return completed(grant.complete(Error::System(cause)));
                        }
                        Err((op, member)) => (Active::Watch(op), member),
                    },
                    other => (other, member),
                };
                slot.aux().set(Some(Running { flight, stopping }));
                ControlFlow::Break(member.dispatch())
            }
            Selected::Open(member) => {
                let Some((slot, Running { flight, stopping })) =
                    app.active(member.get().token().slot())
                else {
                    return ControlFlow::Break(member.dispatch());
                };
                let (flight, member) = match flight {
                    Active::Open(op) => match op.complete(member) {
                        Ok((grant, result)) => {
                            return completed(grant.complete(result.map_err(Error::System)));
                        }
                        Err((op, member)) => (Active::Open(op), member),
                    },
                    Active::Directory(op) => match op.complete(member) {
                        Ok((grant, result)) => {
                            return completed(grant.complete(result.map_err(Error::System)));
                        }
                        Err((op, member)) => (Active::Directory(op), member),
                    },
                    Active::Inspect(op) => match op.complete(member) {
                        Ok((grant, Ok(file)))
                            if grant.phase() == Phase::Active && app.run.is_open() =>
                        {
                            let (request, next) = grant.advance();
                            drop(request);
                            next.insert(file).retry();
                            return ControlFlow::Continue(());
                        }
                        Ok((grant, result)) => {
                            return completed(grant.complete(result.map_err(Error::System)));
                        }
                        Err((op, member)) => (Active::Inspect(op), member),
                    },
                    other => (other, member),
                };
                slot.aux().set(Some(Running { flight, stopping }));
                ControlFlow::Break(member.dispatch())
            }
            Selected::Sync(member) => {
                let Some((slot, Running { flight, stopping })) =
                    app.active(member.get().token().slot())
                else {
                    return ControlFlow::Break(member.dispatch());
                };
                let (flight, member) = match flight {
                    Active::Metadata(op) => match op.metadata(member, &app.free) {
                        Ok((grant, result)) => return completed(grant.complete(metadata(result))),
                        Err((op, member)) => (Active::Metadata(op), member),
                    },
                    Active::Stat(op) => match op.stat(member, &app.free) {
                        Ok((grant, result)) => return completed(grant.complete(metadata(result))),
                        Err((op, member)) => (Active::Stat(op), member),
                    },
                    other => (other, member),
                };
                slot.aux().set(Some(Running { flight, stopping }));
                ControlFlow::Break(member.dispatch())
            }
            other => ControlFlow::Break(other.dispatch()),
        }
    }
}
