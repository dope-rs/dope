use std::{
    convert::Infallible,
    mem::{self, MaybeUninit},
    ops::ControlFlow,
    pin,
};

use dope_sys::io::reactor::event::Report;
use o3::{
    base::cell::{brand, region},
    mem::slot,
};

use crate::{
    driver::{
        life::Lifecycle,
        schedule::{self, app},
    },
    executor::{self, drive::turn::scope::Core, session},
    io::event::{Dispatch, Retained},
    topology::lending,
};

pub(crate) trait Handler<'d>: Sized {
    type Report: Report<Event = crate::Reported> + 'd;
    type Held;
    type Work: Copy;
    type Pending<'p>
    where
        'd: 'p;

    fn life(&mut self) -> &mut Lifecycle<'d, Self::Report>;

    fn replay<'p>(
        &mut self,
        work: Self::Work,
        pending: &mut Self::Pending<'p>,
    ) -> ControlFlow<Self::Held>
    where
        'd: 'p;

    fn emit<'p>(
        &mut self,
        event: Dispatch<'_, 'd>,
        work: Self::Work,
        pending: &mut Self::Pending<'p>,
    ) -> ControlFlow<Self::Held>
    where
        'd: 'p;

    fn park(&mut self);
}

pub struct App<
    'turn,
    'app,
    'd: 'app,
    D: executor::raw::Layout<'d> + 'app,
    P: lending::Project<D> = D,
    S = (),
> {
    pub(crate) stored:
        pin::Pin<&'app region::Value<brand::Identity<'d>, executor::raw::Stored<P, D::ParkPlan>>>,
    pub(crate) permit: session::Permit<'app, 'd>,
    pub(crate) token: &'turn mut region::Token<brand::Identity<'d>>,
    pub(crate) grant: Option<app::Lease<'turn, 'd>>,
    pub(crate) progress: S,
}

pub(crate) struct Boot;

impl<'scope, 'app, 'd: 'app, D, P, R> Handler<'d> for Core<'scope, 'd, App<'_, 'app, 'd, D, P>, R>
where
    D: executor::raw::App<'d>,
    P: lending::Project<D>,
    R: Report<Event = crate::Reported>,
{
    type Report = R;
    type Held = ();
    type Work = schedule::Turn<'scope, 'd>;
    type Pending<'p>
        = &'p mut Option<Retained<'d>>
    where
        'd: 'p;

    fn life(&mut self) -> &mut Lifecycle<'d, R> {
        self.driver
    }

    fn replay<'p>(
        &mut self,
        work: Self::Work,
        pending: &mut Self::Pending<'p>,
    ) -> ControlFlow<Self::Held>
    where
        'd: 'p,
    {
        if let Some(event) = pending.take() {
            let mut output = MaybeUninit::uninit();
            self.emit(
                event.dispatch(slot::Vacant::new(&mut output)),
                work,
                pending,
            )
        } else {
            ControlFlow::Continue(())
        }
    }

    fn emit<'p>(
        &mut self,
        event: Dispatch<'_, 'd>,
        work: Self::Work,
        pending: &mut Self::Pending<'p>,
    ) -> ControlFlow<Self::Held>
    where
        'd: 'p,
    {
        let app = lending::Project::<D>::exclusive(
            self.mode.token.pin_mut(self.mode.stored).project().app,
        );
        let event = match event.scoped::<D::Scope>() {
            Ok(event) => match D::dispatch(app, event, work, &mut *self.driver, self.mode.permit) {
                ControlFlow::Continue(()) => return ControlFlow::Continue(()),
                ControlFlow::Break(event) => event.dispatch(),
            },
            Err(event) => event,
        };
        **pending = Some(event.retain().0);
        ControlFlow::Break(())
    }

    fn park(&mut self) {
        self.turn.expire();
        executor::raw::Flat::run(self);
    }
}

impl<'scope, 'd, R> Handler<'d> for Core<'scope, 'd, Boot, R>
where
    R: Report<Event = crate::Reported>,
{
    type Report = R;
    type Held = Infallible;
    type Work = schedule::Turn<'scope, 'd>;
    type Pending<'p>
        = ()
    where
        'd: 'p;

    fn life(&mut self) -> &mut Lifecycle<'d, R> {
        self.driver
    }

    fn replay<'p>(
        &mut self,
        _work: Self::Work,
        _pending: &mut Self::Pending<'p>,
    ) -> ControlFlow<Self::Held>
    where
        'd: 'p,
    {
        ControlFlow::Continue(())
    }

    fn emit<'p>(
        &mut self,
        event: Dispatch<'_, 'd>,
        _work: Self::Work,
        _pending: &mut Self::Pending<'p>,
    ) -> ControlFlow<Self::Held>
    where
        'd: 'p,
    {
        drop(event);
        ControlFlow::Continue(())
    }

    fn park(&mut self) {
        self.turn.expire();
    }
}

const _: () = assert!(mem::size_of::<Boot>() == 0);
