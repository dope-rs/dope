use std::{mem, ops, pin};

use dope_core::{
    control,
    dope_sys::io::reactor::event::Report,
    driver::{
        life::{self, finish},
        route::Identity,
        schedule, settings,
    },
    executor,
    io::{
        event::{Dispatch, Selected},
        fs,
    },
};
use o3::{buffer, mem::Return};

use crate::file::read::{
    Active, Error, FREE, MetadataError, Phase, Port, Read, Reader, Results, Scratch, WORK,
};

#[derive(Clone, Copy)]
pub enum Kind {
    Open,
    Directory,
    Read,
    Watch,
    Metadata,
}

mod input;
pub(super) use input::Input;

// SAFETY: installation retains the port's fixed request slots and the flight
// group; neither cancellation nor shutdown releases submitted resources.
unsafe impl<'d, ID: Identity, R: Return<Item: buffer::raw::Target>> executor::raw::App<'d>
    for Reader<'_, 'd, ID, R>
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const PARK: bool = true;

    fn install(app: pin::Pin<&mut Self>, _: life::Install<'_, 'd>) {
        app.port.accepting.set(true);
    }

    unsafe fn park<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        app.get_mut().advance(turn, driver);
    }

    fn shutdown(
        app: pin::Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        app.get_mut().close();
    }

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ops::ControlFlow<()> {
        let this = app.get_ref();
        if !this.port.slots.queue::<{ WORK }>().is_empty() || this.closing.is_some() {
            return ops::ControlFlow::Break(());
        }
        if let Some(waits) = state
            && this.port.pending.get() != 0
        {
            waits.event(view.regions().0.proof());
        }
        ops::ControlFlow::Continue(())
    }

    fn finish(
        app: pin::Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        _: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        let this = app.get_mut();
        this.port.accepting.set(false);
        this.closing = None;
        let port = this.port;
        for slot in port.slots.iter() {
            if slot.get::<FREE>().is_some() {
                continue;
            }
            match slot.state().phase.replace(Phase::Queued) {
                Phase::Queued => {
                    let _ = this.fail(&slot, Error::Shutdown);
                }
                Phase::Active { flight, .. } => {
                    flight.retire(&mut this.free);
                    let _ = this.fail(&slot, Error::Shutdown);
                }
                Phase::Done => slot.state().phase.set(Phase::Done),
            }
        }
    }

    fn dispatch<'event>(
        app: pin::Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ops::ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let this = app.get_mut();
        let port = this.port;
        match event.select() {
            Selected::Read(member) => {
                let Some(slot) = port
                    .slots
                    .get(member.get().token().slot().index().into_usize())
                else {
                    return ops::ControlFlow::Break(member.dispatch());
                };
                let entry = slot.state();
                match entry.phase.replace(Phase::Queued) {
                    Phase::Active {
                        flight: Active::Read(flight),
                        ..
                    } if flight.matches(member.get().token()) => {
                        let (done, _) = member.take();
                        drop(flight);
                        let result = done.outcome().map_err(Error::System);
                        // SAFETY: the exact Read flight owns this initialized
                        // member and its matching CQ ended native access.
                        unsafe {
                            if let Ok(amount) = result
                                && let Some(amount) = amount.nonzero()
                            {
                                Read::complete(
                                    &mut *(*(*entry.input.get()).as_mut_ptr()).read,
                                    amount,
                                );
                            }
                            (*entry.result.get()).write(Results {
                                read: mem::ManuallyDrop::new(result),
                            });
                        }
                        let _ = port.settle(&slot);
                    }
                    Phase::Active {
                        flight: Active::Watch(flight),
                        ..
                    } if flight.matches(member.get().token()) => {
                        let (done, _) = member.take();
                        drop(flight);
                        let result = done.outcome().map_err(Error::System);
                        // SAFETY: the exact Watch flight owns this initialized
                        // member and its matching CQ ended native access.
                        unsafe {
                            if let Ok(amount) = result
                                && let Some(amount) = amount.nonzero()
                            {
                                Read::complete(
                                    &mut *(*(*entry.input.get()).as_mut_ptr()).watch,
                                    amount,
                                );
                            }
                            (*entry.result.get()).write(Results {
                                read: mem::ManuallyDrop::new(result),
                            });
                        }
                        let _ = port.settle(&slot);
                    }
                    phase => {
                        entry.phase.set(phase);
                        return ops::ControlFlow::Break(member.dispatch());
                    }
                }
            }
            Selected::Open(member) => {
                let Some(slot) = port
                    .slots
                    .get(member.get().token().slot().index().into_usize())
                else {
                    return ops::ControlFlow::Break(member.dispatch());
                };
                let entry = slot.state();
                match entry.phase.replace(Phase::Queued) {
                    Phase::Active {
                        flight: Active::Open(flight),
                        ..
                    } if flight.matches(member.get().token()) => {
                        let (done, _) = member.take();
                        drop(flight);
                        let result = done.into_parts().1.map(fs::File::from);
                        // SAFETY: both exact Open request kinds use this result member.
                        unsafe {
                            (*entry.result.get()).write(Results {
                                open: mem::ManuallyDrop::new(result.map_err(Error::System)),
                            });
                        }
                        let _ = port.settle(&slot);
                    }
                    phase => {
                        entry.phase.set(phase);
                        return ops::ControlFlow::Break(member.dispatch());
                    }
                }
            }
            Selected::Sync(member) => {
                let Some(slot) = port
                    .slots
                    .get(member.get().token().slot().index().into_usize())
                else {
                    return ops::ControlFlow::Break(member.dispatch());
                };
                let entry = slot.state();
                match entry.phase.replace(Phase::Queued) {
                    Phase::Active {
                        flight: Active::Metadata(flight, scratch),
                        ..
                    } if flight.matches(member.get().token()) => {
                        let (done, _) = member.take();
                        drop(flight);
                        let result = match done.outcome() {
                            Ok(()) => {
                                // SAFETY: this matching CQ initialized the original scratch.
                                unsafe { scratch.output.try_result() }
                                    .map(|(kind, length, identity)| {
                                        (kind, fs::Len::from(length), identity)
                                    })
                                    .map_err(MetadataError::Value)
                            }
                            Err(cause) => Err(MetadataError::Operation(Error::System(cause))),
                        };
                        Scratch::release(&mut this.free, scratch);
                        // SAFETY: this result belongs to the admitted metadata input.
                        unsafe {
                            (*entry.result.get()).write(Results {
                                metadata: mem::ManuallyDrop::new(result),
                            });
                        }
                        let _ = port.settle(&slot);
                    }
                    phase => {
                        entry.phase.set(phase);
                        return ops::ControlFlow::Break(member.dispatch());
                    }
                }
            }
            other => return ops::ControlFlow::Break(other.dispatch()),
        }
        ops::ControlFlow::Continue(())
    }
}

// SAFETY: the view only borrows this installed owner's request port. Admission
// cannot access a submitted buffer or release its descriptor.
unsafe impl<'p, 'd, ID: Identity, R: Return<Item: buffer::raw::Target>> control::Control<'d>
    for Reader<'p, 'd, ID, R>
{
    type View<'step>
        = &'p Port<'d, R>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(owner: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        owner.as_ref().get_ref().port
    }
}
