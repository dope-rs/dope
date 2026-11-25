use std::{marker::PhantomData, pin};

use crate::network::listener::{conn, handler};
use dope_core::driver::{self, route::Identity};

/// Static send callback selection for one application type.
pub trait Policy<'d, ID: Identity, A>
where
    A: handler::Application<'d, ID>,
{
    const NOTIFY: bool = false;

    fn send<'w>(
        _app: pin::Pin<&mut A>,
        _state: &mut A::Conn,
        _scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
        _driver: &mut driver::Context<'_, 'd>,
    ) where
        'd: 'w,
    {
    }
}

/// Application capability that needs a turn but not retained-driver access.
pub trait Notify<'d, ID: Identity>: handler::Application<'d, ID> {
    fn send(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        scope: conn::Ctx<'_, '_, 'd, ID, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
    );
}

/// Application capability whose send turn needs retained-owner driver access.
pub trait Drive<'d, ID: Identity>: handler::Application<'d, ID> {
    fn send(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        scope: conn::Ctx<'_, '_, 'd, ID, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Context<'_, 'd>,
    );
}

pub enum Silent {}
pub enum Ready {}
pub enum Run {}

pub struct Drain<S>(PhantomData<fn() -> S>);

impl<'d, ID: Identity, A, S> Policy<'d, ID, A> for Drain<S>
where
    A: handler::Gated<'d, ID, Send = S>,
    S: Policy<'d, ID, A>,
{
    const NOTIFY: bool = true;

    fn send<'w>(
        mut app: pin::Pin<&mut A>,
        state: &mut A::Conn,
        scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
        driver: &mut driver::Context<'_, 'd>,
    ) where
        'd: 'w,
    {
        let scope = if A::is_gated(state) && A::drains(state) {
            let wake = scope.wake_target();
            match scope.try_drain() {
                Ok(done) => {
                    if matches!(
                        A::send_drained(app.as_mut(), state, done),
                        handler::PostDrain::Activate
                    ) {
                        wake.wake();
                    }
                    return;
                }
                Err(scope) => scope,
            }
        } else {
            scope
        };
        S::send(app, state, scope, driver);
    }
}

impl<'d, ID: Identity, A: handler::Application<'d, ID>> Policy<'d, ID, A> for Silent {}

impl<'d, ID: Identity, A> Policy<'d, ID, A> for Ready
where
    A: Notify<'d, ID>,
{
    const NOTIFY: bool = true;

    fn send<'w>(
        app: pin::Pin<&mut A>,
        state: &mut A::Conn,
        scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
        _driver: &mut driver::Context<'_, 'd>,
    ) where
        'd: 'w,
    {
        A::send(app, state, scope);
    }
}

impl<'d, ID: Identity, A> Policy<'d, ID, A> for Run
where
    A: Drive<'d, ID>,
{
    const NOTIFY: bool = true;

    fn send<'w>(
        app: pin::Pin<&mut A>,
        state: &mut A::Conn,
        scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
        driver: &mut driver::Context<'_, 'd>,
    ) where
        'd: 'w,
    {
        A::send(app, state, scope, driver);
    }
}
