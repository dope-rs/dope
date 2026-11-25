use std::{convert, marker::PhantomData, ops, pin};

use dope_core::driver::{self, route, schedule};
use dope_runtime::executor;

use crate::app::dispatch::{self, event};

/// Statically selected completion capability for one exact route.
pub trait Set<'d, M, R: route::App> {
    type Scope: route::Scope<R>;

    fn call<'event, 'driver, 'turn>(
        owner: pin::Pin<&mut M>,
        event: executor::raw::Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'turn, 'd>,
        driver: driver::Context<'driver, 'd>,
    ) -> ops::ControlFlow<executor::raw::Occupied<'event, 'd>>
    where
        'd: 'driver + 'turn;
}

impl<'d, M, R: route::App> Set<'d, M, R> for dispatch::raw::Omit {
    type Scope = convert::Infallible;

    fn call<'event, 'driver, 'turn>(
        _: pin::Pin<&mut M>,
        event: executor::raw::Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'turn, 'd>,
        _: driver::Context<'driver, 'd>,
    ) -> ops::ControlFlow<executor::raw::Occupied<'event, 'd>>
    where
        'd: 'driver + 'turn,
    {
        ops::ControlFlow::Break(event.into_event())
    }
}

impl<'d, M, R> Set<'d, M, R> for dispatch::raw::Projected<M>
where
    R: route::App,
    M: dispatch::raw::Projection<'d>,
    M::Inner: dispatch::raw::Manifold<'d, Route = R>,
{
    type Scope = <<M::Inner as dispatch::raw::Manifold<'d>>::Dispatch as Set<'d, M::Inner, R>>::Scope;

    fn call<'event, 'driver, 'turn>(
        owner: pin::Pin<&mut M>,
        event: executor::raw::Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'turn, 'd>,
        driver: driver::Context<'driver, 'd>,
    ) -> ops::ControlFlow<executor::raw::Occupied<'event, 'd>>
    where
        'd: 'driver + 'turn,
    {
        <<M::Inner as dispatch::raw::Manifold<'d>>::Dispatch as Set<'d, M::Inner, R>>::call(
            dispatch::raw::Projection::inner_mut(owner),
            event,
            turn,
            driver,
        )
    }
}

impl<'d, M, R> Set<'d, M, R> for event::Observe
where
    M: event::Complete<'d>,
    R: route::App,
{
    type Scope = PhantomData<R>;

    fn call<'event, 'driver, 'turn>(
        owner: pin::Pin<&mut M>,
        event: executor::raw::Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'turn, 'd>,
        _: driver::Context<'driver, 'd>,
    ) -> ops::ControlFlow<executor::raw::Occupied<'event, 'd>>
    where
        'd: 'driver + 'turn,
    {
        event::Complete::dispatch(owner, event.into_dispatch())
    }
}

impl<'d, M, R, A> Set<'d, M, R> for event::Driven<A>
where
    M: event::Drive<'d, Access = A>,
    R: route::App,
{
    type Scope = PhantomData<R>;

    fn call<'event, 'driver, 'turn>(
        owner: pin::Pin<&mut M>,
        event: executor::raw::Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'turn, 'd>,
        driver: driver::Context<'driver, 'd>,
    ) -> ops::ControlFlow<executor::raw::Occupied<'event, 'd>>
    where
        'd: 'driver + 'turn,
    {
        let mut driver = dispatch::raw::Context::<dispatch::raw::Retained>::new(driver);
        event::Drive::dispatch(owner, event.into_dispatch(), driver.narrow::<A>())
    }
}

impl<'d, M, R, A> Set<'d, M, R> for event::Timed<A>
where
    M: event::Turn<'d, Access = A>,
    R: route::App,
{
    type Scope = PhantomData<R>;

    fn call<'event, 'driver, 'turn>(
        owner: pin::Pin<&mut M>,
        event: executor::raw::Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'turn, 'd>,
        driver: driver::Context<'driver, 'd>,
    ) -> ops::ControlFlow<executor::raw::Occupied<'event, 'd>>
    where
        'd: 'driver + 'turn,
    {
        let mut driver = dispatch::raw::Context::<dispatch::raw::Retained>::new(driver);
        event::Turn::dispatch(owner, event, turn, driver.narrow::<A>())
    }
}
