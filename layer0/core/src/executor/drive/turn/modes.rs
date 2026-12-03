use crate::io::event::Dispatch;
use std::{
    convert::Infallible,
    mem::{self, MaybeUninit},
    ops::ControlFlow,
    pin,
};

use crate::{
    driver::{
        self,
        schedule::{self, app},
    },
    io::Event,
};
use o3::{
    base::cell::{brand, region},
    mem::slot,
};

use crate::executor::{self, drive::turn::scope::Core};

pub(crate) trait Mode<'d>: Sized {
    type Held;
    type Pending<'p>
    where
        'd: 'p;

    fn replay<'p>(
        &mut self,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl crate::io::Report>,
        pending: &mut Self::Pending<'p>,
    ) -> ControlFlow<Self::Held>
    where
        'd: 'p;

    fn emit<'p>(
        &mut self,
        event: slot::Occupied<'_, Event<'d>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl crate::io::Report>,
        pending: &mut Self::Pending<'p>,
    ) -> ControlFlow<Self::Held>
    where
        'd: 'p;

    fn park(core: &mut Core<'_, 'd, Self, impl crate::io::Report>);
}

pub struct App<
    'turn,
    'app,
    'd: 'app,
    D: executor::raw::Layout<'d>,
    S = Option<app::Lease<'turn, 'd>>,
> {
    pub(crate) stored:
        pin::Pin<&'app region::Value<brand::Identity<'d>, executor::raw::Stored<D, D::ParkPlan>>>,
    pub(crate) token: &'turn mut region::Token<brand::Identity<'d>>,
    pub(crate) state: S,
}

pub(crate) struct Boot;

impl<'app, 'd: 'app, D> Mode<'d> for App<'_, 'app, 'd, D>
where
    D: executor::raw::App<'d>,
{
    type Held = ();
    type Pending<'p>
        = &'p mut Option<Event<'d>>
    where
        'd: 'p;

    fn replay<'p>(
        &mut self,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl crate::io::Report>,
        pending: &mut Self::Pending<'p>,
    ) -> ControlFlow<Self::Held>
    where
        'd: 'p,
    {
        if let Some(event) = pending.take() {
            let mut output = MaybeUninit::uninit();
            self.emit(
                slot::raw::Vacant::new(&mut output).insert(event),
                turn,
                driver,
                pending,
            )
        } else {
            ControlFlow::Continue(())
        }
    }

    fn emit<'p>(
        &mut self,
        event: slot::Occupied<'_, Event<'d>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl crate::io::Report>,
        pending: &mut Self::Pending<'p>,
    ) -> ControlFlow<Self::Held>
    where
        'd: 'p,
    {
        let app = self.token.pin_mut(self.stored).project().app;
        let event = match Dispatch::new(event).scoped::<D::Scope>() {
            Ok(event) => match D::dispatch(app, event, turn, driver) {
                ControlFlow::Continue(()) => return ControlFlow::Continue(()),
                ControlFlow::Break(event) => event.into_event(),
            },
            Err(event) => event.into_event(),
        };
        mem::forget(pending.replace(event.into_inner()));
        ControlFlow::Break(())
    }

    fn park(core: &mut Core<'_, 'd, Self, impl crate::io::Report>) {
        core.turn.expire();
        drop(core.mode.state.take());
        core.park_native();
    }
}

impl<'d> Mode<'d> for Boot {
    type Held = Infallible;
    type Pending<'p>
        = ()
    where
        'd: 'p;

    fn replay<'p>(
        &mut self,
        _turn: schedule::Turn<'_, 'd>,
        _driver: &mut driver::life::Lifecycle<'d, impl crate::io::Report>,
        _pending: &mut Self::Pending<'p>,
    ) -> ControlFlow<Self::Held>
    where
        'd: 'p,
    {
        ControlFlow::Continue(())
    }

    fn emit<'p>(
        &mut self,
        event: slot::Occupied<'_, Event<'d>>,
        _turn: schedule::Turn<'_, 'd>,
        _driver: &mut driver::life::Lifecycle<'d, impl crate::io::Report>,
        _pending: &mut Self::Pending<'p>,
    ) -> ControlFlow<Self::Held>
    where
        'd: 'p,
    {
        drop(event);
        ControlFlow::Continue(())
    }

    fn park(core: &mut Core<'_, 'd, Self, impl crate::io::Report>) {
        core.turn.expire();
    }
}

const _: () = assert!(mem::size_of::<Boot>() == 0);
