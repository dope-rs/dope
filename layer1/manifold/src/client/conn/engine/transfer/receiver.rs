use std::marker;
use dope_core::driver::{self, retained::flight, route::Identity, schedule};
use crate::{
    app::{env, receive::{self, ingress::{self, Dispatch}}},
    client::{
        self, app, attempt,
        conn::{self, State, closing, state, engine::{
            self, liveness, ops::{close, fail}, transfer::{effect, send},
        }},
        side::mode::Mode,
    },
    network::{
        connection::{egress::{self, reserve::demand}, pool::{pending, recv::{delivery, input}}},
        wire::{self, receive::publication::Policy as _},
    },
};
use effect::Effect as _;

impl<'w, 'd: 'w, ID: Identity + 'd, A> app::Policy<'w, 'd, ID, A> for receive::Borrowed
where
    A: app::Borrowed<'d, ID>,
    receive::Borrowed: Dispatch<A::Wire, Strategy = ingress::Batched>,
    <receive::Borrowed as input::Mode<A::Wire>>::Kind: delivery::BorrowedData,
{
    fn receive<'input, 'a, S, E, X>(
        context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
        mut resident: engine::Resident<'a, 'w, 'd, ID, A>,
        mut recv: engine::Receive<'a, 'd, ID, A>,
        input: crate::Incoming<'input, 'w, 'd, A::Wire, Self>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut egress::Storage<'d, ID, A::Send, (), { client::IOV_CAP }, demand::Fallible>,
        runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> (Option<(engine::Resident<'a, 'w, 'd, ID, A>, engine::Receive<'a, 'd, ID, A>)>, crate::Receiving<A::Wire, Self>)
    where
        'w: 'input,
        A: app::Lifecycle<'w, 'd, ID>,
        A::Continuation: liveness::Inspection<'d, ID, A>,
        A::Requests: send::Policy<'w, 'd, ID, A>,
        A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
        <A::Continuation as app::resume::Mode>::Outcome: effect::Effect<'w, 'd, ID, A, S, E, X>,
        S: attempt::Control<'d, E::Transport, ID>,
        S::Error: attempt::Report<'d, ID, A>,
        S::Mode: close::Finalize<'d, ID, A, S, E::Transport>,
        E: env::Spec<Wire = A::Wire>,
        E::Transport: dope_net::Transport,
        X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared> {
        resident.get_mut().state.record_recv(driver.driver_ref().clock().now());
        for chunk in input {
            let key = recv.rearm.key();
            let output = {
                let (_, queue) = egress.lanes.bind_mut(key);
                let connection = &mut **resident.get_mut();
                match closing::Callback::new(&connection.state.closing) {
                    closing::Callback::Ready => {}
                    closing::Callback::Sealed => return (Some((resident, recv)), receive::Outcome::CloseAfter),
                }
                let id = conn::Id::from_key(key);
                let ready = connection.io().wake_target();
                let Some(active) = &mut connection.state.phase else {
                    return (Some((resident, recv)), receive::Outcome::CloseAfter);
                };
                let active = state::ActiveMut::<ID, A::Wire, A::Conn, crate::client::side::Primary<'d, ID>> {
                    id, active, closing: &mut connection.state.closing, ready, spec: marker::PhantomData,
                };
                let value = app::Borrowed::chunk(
                    context.app, conn::Ctx::new(active, turn.reborrow().app()), queue, chunk, driver,
                );
                State::reconcile(connection, value)
            };
            let (done, flow) = output.into_parts();
            let (live, outcome) = done.apply(
                context, resident, recv, flow, flights, egress, runtime, pending, turn.reborrow(), driver,
            );
            let Some(pair) = live else { return (None, outcome) };
            (resident, recv) = pair;
            match outcome {
                receive::Outcome::Continue => {}
                done @ (receive::Outcome::CloseAfter | receive::Outcome::Failed(_)) => {
                    return (Some((resident, recv)), done);
                }
            }
        }
        (Some((resident, recv)), receive::Outcome::Continue)
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, A, R: Default> app::Policy<'w, 'd, ID, A> for receive::Owned<R>
where
    A: app::Owned<'w, 'd, ID, R>,
    <<A::Wire as wire::Spec>::Receive as wire::receive::Policy<A::Wire>>::Credit:
        delivery::Ownership<A::Wire>,
{
    fn receive<'input, 'a, S, E, X>(
        context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
        mut resident: engine::Resident<'a, 'w, 'd, ID, A>,
        recv: engine::Receive<'a, 'd, ID, A>,
        input: crate::Incoming<'input, 'w, 'd, A::Wire, Self>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut egress::Storage<'d, ID, A::Send, (), { client::IOV_CAP }, demand::Fallible>,
        runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> (Option<(engine::Resident<'a, 'w, 'd, ID, A>, engine::Receive<'a, 'd, ID, A>)>, crate::Receiving<A::Wire, Self>)
    where
        'w: 'input,
        A: app::Lifecycle<'w, 'd, ID>,
        A::Continuation: liveness::Inspection<'d, ID, A>,
        A::Requests: send::Policy<'w, 'd, ID, A>,
        A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
        <A::Continuation as app::resume::Mode>::Outcome: effect::Effect<'w, 'd, ID, A, S, E, X>,
        S: attempt::Control<'d, E::Transport, ID>,
        S::Error: attempt::Report<'d, ID, A>,
        S::Mode: close::Finalize<'d, ID, A, S, E::Transport>,
        E: env::Spec<Wire = A::Wire>,
        E::Transport: dope_net::Transport,
        X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared> {
        let key = recv.rearm.key();
        let output = {
            let (_, queue) = egress.lanes.bind_mut(key);
            let connection = &mut **resident.get_mut();
            connection.state.record_recv(driver.driver_ref().clock().now());
                match closing::Callback::new(&connection.state.closing) {
                    closing::Callback::Ready => {}
                    closing::Callback::Sealed => return (Some((resident, recv)), receive::Outcome::CloseAfter),
                }
                let id = conn::Id::from_key(key);
                let ready = connection.io().wake_target();
                let Some(active) = &mut connection.state.phase else {
                    return (Some((resident, recv)), receive::Outcome::CloseAfter);
                };
                let active = state::ActiveMut::<ID, A::Wire, A::Conn, crate::client::side::Primary<'d, ID>> {
                    id, active, closing: &mut connection.state.closing, ready, spec: marker::PhantomData,
                };
            let receipt =
                <<A::Wire as wire::Spec>::Receive as wire::receive::Policy<A::Wire>>::Publication::publish(
                    input.1, context.app, active.id(), active.conn(), driver.region_token(),
                );
            let value = app::Owned::chunk(
                context.app, conn::Ctx::new(active, turn.reborrow().app()), queue,
                input.0, receipt, driver,
            );
            State::reconcile(connection, value)
        };
        let (done, flow) = output.into_parts();
        done.apply(context, resident, recv, flow, flights, egress, runtime, pending, turn, driver)
    }
}
