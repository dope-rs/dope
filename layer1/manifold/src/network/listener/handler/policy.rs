use std::pin;

use dope_core::driver::{
    self,
    route::{Identity, table::conn::Capacity},
};
use crate::network::connection::pool::recv::{delivery, input};
use crate::network::wire;
use crate::network::wire::{domain, receive};
use crate::network::wire::receive::{Chunk, scoped};
use crate::network::wire::receive::batch::Items;
use crate::network::wire::receive::mode::Disabled;
use handler::send;
use o3::buffer::resident;

use crate::{
    app::receive::{
        Borrowed, Coupled, Gated, GatedScoped, Mode, Outcome, Owned, Resources, Scoped,
        ingress::{self, Dispatch},
    },
    network::listener::{conn, handler},
};

pub(in crate::network::listener) trait Policy<'w, 'd: 'w, ID: Identity, A>:
    Mode<A::Wire> + Dispatch<A::Wire>
where
    A: handler::Application<'d, ID>,
{
    type Notification: send::Policy<'d, ID, A>;

    /// Retains no receive credit unless this policy requires it.
    fn retained(_: &A, _: Capacity) -> Result<domain::Retained, crate::ConfigError> {
        Ok(domain::Retained::ZERO)
    }

    /// Reserves no resident bytes unless this policy requires them.
    fn resident(_: &A, _: Capacity) -> Result<domain::Resident, crate::ConfigError> {
        Ok(domain::Resident::ZERO)
    }

    fn receive<'input>(
        app: pin::Pin<&mut A>,
        state: &mut A::Conn,
        scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
        authority: &mut <Self as Resources>::Authority<'d>,
        input: crate::Incoming<'input, 'w, 'd, A::Wire, Self>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> crate::Receiving<A::Wire, Self>
    where
        'w: 'input;
}

fn receive_borrowed<'input, 'w, 'd, ID: Identity, A>(
    mut app: pin::Pin<&mut A>,
    state: &mut A::Conn,
    mut scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
    items: Items<'input, A::Wire>,
    driver: &mut driver::Context<'_, 'd>,
) -> Outcome
where
    'd: 'w,
    'w: 'input,
    A: handler::Borrowed<'d, ID>,
{
    for chunk in items {
        match A::chunk(app.as_mut(), state, scope.reborrow(), chunk, driver) {
            Outcome::Continue => {}
            done @ (Outcome::CloseAfter | Outcome::Failed(_)) => return done,
        }
    }
    Outcome::Continue
}

impl<'w, 'd: 'w, ID: Identity, A> Policy<'w, 'd, ID, A> for Borrowed
where
    A: handler::Borrowed<'d, ID> + handler::Application<'d, ID, Input = Borrowed>,
    Borrowed: Mode<A::Wire>
        + input::Mode<A::Wire, Kind = input::Borrowed>
        + Dispatch<A::Wire, Strategy = ingress::Batched>,
{
    type Notification = A::Send;

    fn receive<'input>(
        app: pin::Pin<&mut A>,
        state: &mut A::Conn,
        scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
        _: &mut <Self as Resources>::Authority<'d>,
        batch: crate::Incoming<'input, 'w, 'd, A::Wire, Self>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Outcome
    where
        'w: 'input,
    {
        receive_borrowed(app, state, scope, batch, driver)
    }
}

impl<'w, 'd: 'w, ID: Identity, A> Policy<'w, 'd, ID, A> for Coupled
where
    A: handler::Borrowed<'d, ID> + handler::Application<'d, ID, Input = Coupled>,
    Coupled: Mode<A::Wire>
        + input::Mode<A::Wire, Kind = input::Coupled>
        + Dispatch<A::Wire, Strategy = ingress::Batched>,
{
    type Notification = A::Send;

    fn receive<'input>(
        app: pin::Pin<&mut A>,
        state: &mut A::Conn,
        scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
        _: &mut <Self as Resources>::Authority<'d>,
        batch: crate::Incoming<'input, 'w, 'd, A::Wire, Self>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Outcome
    where
        'w: 'input,
    {
        receive_borrowed(app, state, scope, batch, driver)
    }
}

impl<'w, 'd: 'w, ID: Identity, A> Policy<'w, 'd, ID, A> for Gated
where
    A: handler::Borrowed<'d, ID>
        + handler::Gated<'d, ID>
        + handler::Application<'d, ID, Input = Gated>,
    Gated: Mode<A::Wire>
        + input::Mode<A::Wire, Kind = input::Coupled>
        + Dispatch<A::Wire, Strategy = ingress::Batched>,
{
    type Notification = send::Drain<A::Send>;

    fn receive<'input>(
        app: pin::Pin<&mut A>,
        state: &mut A::Conn,
        scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
        _: &mut <Self as Resources>::Authority<'d>,
        batch: crate::Incoming<'input, 'w, 'd, A::Wire, Self>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Outcome
    where
        'w: 'input,
    {
        receive_borrowed(app, state, scope, batch, driver)
    }
}

fn receive_scoped<'w, 'd: 'w, ID: Identity, A>(
    app: pin::Pin<&mut A>,
    state: &mut A::Conn,
    scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
    authority: &resident::Budget<'d>,
    chunk: &mut Chunk<'w, 'd, A::Wire, Disabled>,
    driver: &mut driver::Context<'_, 'd>,
) -> Option<Outcome>
where
    A: handler::Scoped<'w, 'd, ID>,
    A::Input: Resources<Authority<'d> = resident::Budget<'d>>,
{
    let input = match scoped::Input::try_new(chunk, authority) {
        Ok(input) => input,
        Err(cause) => return Some(Outcome::Failed(crate::app::receive::Failure::Input(cause))),
    };
    A::scoped_chunk(app, state, scope, input, driver).ok()
}

impl<'w, 'd: 'w, ID: Identity, A, const GATED: bool> Policy<'w, 'd, ID, A> for Scoped<GATED>
where
    A: handler::Scoped<'w, 'd, ID> + handler::Application<'d, ID, Input = Scoped<GATED>>,
    Scoped<GATED>: input::Mode<A::Wire, Kind = input::Scoped>
        + Dispatch<A::Wire, Strategy = ingress::Scope>
        + Resources<Authority<'d> = resident::Budget<'d>>,
    <Scoped<GATED> as input::Mode<A::Wire>>::Kind: input::Replay<A::Wire>,
{
    type Notification = A::Send;

    fn resident(app: &A, count: Capacity) -> Result<domain::Resident, crate::ConfigError> {
        app.retention().capacity(count)
    }

    fn receive<'input>(
        app: pin::Pin<&mut A>,
        state: &mut A::Conn,
        scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
        authority: &mut <Self as Resources>::Authority<'d>,
        chunk: crate::Incoming<'input, 'w, 'd, A::Wire, Self>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Option<Outcome>
    where
        'w: 'input,
    {
        receive_scoped(app, state, scope, authority, chunk, driver)
    }
}

impl<'w, 'd: 'w, ID: Identity, A> Policy<'w, 'd, ID, A> for GatedScoped
where
    A: handler::Scoped<'w, 'd, ID>
        + handler::Gated<'d, ID>
        + handler::Application<'d, ID, Input = GatedScoped>,
    GatedScoped:
        input::Mode<A::Wire, Kind = input::Scoped> + Dispatch<A::Wire, Strategy = ingress::Scope>,
    <GatedScoped as input::Mode<A::Wire>>::Kind: input::Replay<A::Wire>,
{
    type Notification = send::Drain<A::Send>;

    fn resident(app: &A, count: Capacity) -> Result<domain::Resident, crate::ConfigError> {
        app.retention().capacity(count)
    }

    fn receive<'input>(
        app: pin::Pin<&mut A>,
        state: &mut A::Conn,
        scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
        authority: &mut <Self as Resources>::Authority<'d>,
        chunk: crate::Incoming<'input, 'w, 'd, A::Wire, Self>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Option<Outcome>
    where
        'w: 'input,
    {
        receive_scoped(app, state, scope, authority, chunk, driver)
    }
}

impl<'w, 'd: 'w, ID: Identity, A> Policy<'w, 'd, ID, A> for Owned
where
    A: handler::Owned<'w, 'd, ID>,
    Owned: Mode<A::Wire>
        + input::Mode<A::Wire, Kind = input::Retained>
        + Dispatch<A::Wire, Strategy = ingress::Retain>,
    <<A::Wire as wire::Spec>::Receive as receive::Policy<A::Wire>>::Credit:
        delivery::Ownership<A::Wire>,
{
    type Notification = A::Send;

    fn retained(app: &A, count: Capacity) -> Result<domain::Retained, crate::ConfigError> {
        app.retention().capacity(count)
    }

    fn receive<'input>(
        mut app: pin::Pin<&mut A>,
        state: &mut A::Conn,
        scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
        _: &mut <Self as Resources>::Authority<'d>,
        chunk: crate::Incoming<'input, 'w, 'd, A::Wire, Self>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Outcome
    where
        'w: 'input,
    {
        A::chunk(app.as_mut(), state, scope, chunk.0, driver)
    }
}
