use std::{marker, pin};
use dope_core::driver::{self, retained::flight, route::Identity, schedule};
use o3::base::cell::region;
use crate::{
    app::{env, receive::{self, ingress::{self, Dispatch}}},
    client::{
        app, attempt, close::{Directive, LocalOrigin, Reason},
        conn::{self, State, closing, state, flow, engine::{
            self, liveness, ops::{close, fail}, transfer::{effect, send},
        }},
        side::{self, mode::Mode},
    },
    network::{
        connection::{egress::reserve::demand, event::ParkError, pool::{self, pending, recv::input}},
        wire::{self, receive::publication::Policy as _, terminal},
    },
};

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X> ingress::Policy<'w, 'd, ID>
    for engine::Machine<'w, 'd, ID, A, S, E, X>
where
    A: app::Receive<'d, ID> + app::Lifecycle<'w, 'd, ID>,
    A::Continuation: liveness::Inspection<'d, ID, A>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: close::Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    A::Input: app::Policy<'w, 'd, ID, A> + Dispatch<A::Wire>,
    A::Requests: send::Policy<'w, 'd, ID, A>,
    <A::Continuation as app::resume::Mode>::Outcome: effect::Effect<'w, 'd, ID, A, S, E, X>,
{
    type Wire = A::Wire;
    type State = conn::State<'d, A::Conn, side::Primary<'d, ID>>;
    type Payload = A::Send;
    type Tag = ();
    type Reserve = demand::Fallible;
    type Input = A::Input;
    const DEFER_HELD_TERMINAL: bool = true;
    type Context<'a> = engine::Context<'a, 'd, ID, A, S, E, X> where Self: 'a;

    fn parts<'a>(self: pin::Pin<&'a mut Self>)
        -> (&'a mut crate::Inbound<'w, 'd, ID, Self>, Self::Context<'a>)
    {
        let this = self.project();
        let liveness::Links { pool, liveness, .. } = this.links;
        (&mut **pool, engine::Context {
            app: this.app, controller: this.controller, liveness,
            shutdown: this.shutdown, target: this.drive.target(),
        })
    }

    fn rearm_failed<'ctx, 'a>(
        context: &mut Self::Context<'ctx>,
        mut resident: ingress::Resident<'a, 'w, 'd, ID, Self>,
        recv: ingress::Receive<'a, 'w, 'd, ID, Self>,
        cause: dope_core::driver::result::SubmitError,
        _: &flight::Slots<'d, ID>,
        _: &mut ingress::Egress<'w, 'd, ID, Self>,
        _: &mut <Self::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        _: schedule::Turn<'_, 'd>,
        _: &mut driver::Context<'_, 'd>,
    )
    where Self: 'ctx {
        let state = &mut resident.get_mut().state;
        let error = context.controller.rejected(state.owner.attempt(), cause);
        closing::Closing::apply(&mut state.closing.state, Directive::from_receive(ParkError::Submit(error)));
        pending.bound(recv.rearm.key()).wake();
    }

    fn receipt<'ctx>(
        context: &mut Self::Context<'ctx>,
        key: pool::Key<'d, ID>,
        state: &Self::State,
        token: &region::Token<region::Identity<'d>>,
    ) -> input::Receipt<Self::Wire, Self::Input>
    where Self: 'ctx {
        match state.conn() {
            Some(conn) =>
                <<A::Wire as wire::Spec>::Receive as wire::receive::Policy<A::Wire>>::Publication::observe(
                    context.app, conn::Id::from_key(key), conn, token,
                ),
            None => Default::default(),
        }
    }

    fn receive<'ctx, 'a, 'input>(
        context: &mut Self::Context<'ctx>,
        resident: ingress::Resident<'a, 'w, 'd, ID, Self>,
        recv: ingress::Receive<'a, 'w, 'd, ID, Self>,
        input: crate::Incoming<'input, 'w, 'd, Self::Wire, Self::Input>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut ingress::Egress<'w, 'd, ID, Self>,
        runtime: &mut <Self::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> (Option<(ingress::Resident<'a, 'w, 'd, ID, Self>, ingress::Receive<'a, 'w, 'd, ID, Self>)>, crate::Receiving<Self::Wire, Self::Input>)
    where Self: 'ctx, 'w: 'input {
        <A::Input as app::Policy<'w, 'd, ID, A>>::receive(
            context, resident, recv, input, flights, egress, runtime, pending, turn, driver,
        )
    }

    fn finish<'ctx, 'a>(
        context: &mut Self::Context<'ctx>,
        mut resident: ingress::Resident<'a, 'w, 'd, ID, Self>,
        recv: ingress::Receive<'a, 'w, 'd, ID, Self>,
        finish: ingress::Finish,
        flights: &flight::Slots<'d, ID>,
        egress: &mut ingress::Egress<'w, 'd, ID, Self>,
        runtime: &mut <Self::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Option<(ingress::Resident<'a, 'w, 'd, ID, Self>, ingress::Receive<'a, 'w, 'd, ID, Self>)>
    where Self: 'ctx {
        match finish {
            ingress::Finish::Empty(ingress::Empty::NoChunk | ingress::Empty::Discarded { .. }) => {
                resident.get_mut().state.record_recv(driver.driver_ref().clock().now());
                <A::Requests as send::Policy<'w, 'd, ID, A>>::submit_entry::<false, false, S, E, X>(
                    context, resident, recv, flights, egress, runtime, pending, turn, driver,
                )
            }
            ingress::Finish::Chunk | ingress::Finish::CloseAfter => {
                close::maybe_entry(context, resident, recv, flights, egress, runtime, pending, turn, driver)
            }
        }
    }

    fn wire_failed<'ctx, 'a>(
        context: &mut Self::Context<'ctx>,
        mut resident: ingress::Resident<'a, 'w, 'd, ID, Self>,
        recv: ingress::Receive<'a, 'w, 'd, ID, Self>,
        cause: terminal::Error<'w, Self::Wire>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut ingress::Egress<'w, 'd, ID, Self>,
        runtime: &mut <Self::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Option<(ingress::Resident<'a, 'w, 'd, ID, Self>, ingress::Receive<'a, 'w, 'd, ID, Self>)>
    where Self: 'ctx {
        {
            let key = recv.rearm.key();
            let (_, queue) = egress.lanes.bind_mut(key);
            let connection = &mut **resident.get_mut();
            connection.state.closing.failed(Reason::Transport);
            let id = conn::Id::from_key(key);
            let ready = connection.io().wake_target();
            let state = &mut connection.state;
            let Some(mut closing) = state.closing.terminal::<ID>() else {
                return Some((resident, recv));
            };
            let urgency = match &mut state.phase {
                Some(active) => {
                    context.app.wire_fail(
                        conn::Io::<ID, A::Wire, A::Conn, side::Primary<'d, ID>> {
                            id, conn: &mut active.conn, closing: closing.reborrow(), ready,
                            spec: marker::PhantomData,
                        },
                        queue, cause, driver,
                    );
                    closing.finish::<true>(ready)
                }
                None => closing.finish::<false>(ready),
            };
            if matches!(urgency, conn::Urgency::Immediate) {
                connection.discard();
            }
        }
        close::close_entry(
            context, resident, recv, Reason::Transport, flights, egress, runtime, pending, turn, driver,
        )
    }

    fn eof<'ctx, 'a>(
        context: &mut Self::Context<'ctx>,
        mut resident: ingress::Resident<'a, 'w, 'd, ID, Self>,
        recv: ingress::Receive<'a, 'w, 'd, ID, Self>,
        end: receive::End,
        flights: &flight::Slots<'d, ID>,
        egress: &mut ingress::Egress<'w, 'd, ID, Self>,
        runtime: &mut <Self::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Option<(ingress::Resident<'a, 'w, 'd, ID, Self>, ingress::Receive<'a, 'w, 'd, ID, Self>)>
    where Self: 'ctx {
        let key = recv.rearm.key();
        let (outcome, reason) = {
            let (_, queue) = egress.lanes.bind_mut(key);
            let connection = &mut **resident.get_mut();
            let reason = connection.state.reconnect(Reason::Remote).reason();
            connection.close_after();
            match closing::Callback::new(&connection.state.closing) {
                closing::Callback::Ready => {}
                closing::Callback::Sealed => {
                    return close::close_entry(
                        context, resident, recv, reason, flights, egress, runtime, pending, turn, driver,
                    );
                }
            }
            let id = conn::Id::from_key(key);
            let ready = connection.io().wake_target();
            let outcome = match &mut connection.state.phase {
                Some(active) => {
                    let active = state::ActiveMut::<ID, A::Wire, A::Conn, crate::client::side::Primary<'d, ID>> {
                        id, active, closing: &mut connection.state.closing, ready,
                        spec: marker::PhantomData,
                    };
                    let output = app::Receive::eof(
                        context.app, conn::Ctx::new(active, turn.reborrow().app()),
                        end, queue, driver,
                    );
                    State::reconcile(connection, output)
                }
                None => flow::Flow::Continue(app::Eof::Close),
            };
            (outcome, reason)
        };
        match outcome {
            flow::Flow::Continue(app::Eof::Retain) => {
                <A::Requests as send::Policy<'w, 'd, ID, A>>::submit_entry::<false, false, S, E, X>(
                    context, resident, recv, flights, egress, runtime, pending, turn, driver,
                )
            }
            flow::Flow::Discarded(app::Eof::Close | app::Eof::Retain)
            | flow::Flow::Continue(app::Eof::Close) => {
                close::close_entry(
                    context, resident, recv, reason, flights, egress, runtime, pending, turn, driver,
                )
            }
        }
    }

    fn close<'ctx, 'a>(
        context: &mut Self::Context<'ctx>,
        mut resident: ingress::Resident<'a, 'w, 'd, ID, Self>,
        recv: ingress::Receive<'a, 'w, 'd, ID, Self>,
        cause: ingress::CloseCause,
        flights: &flight::Slots<'d, ID>,
        egress: &mut ingress::Egress<'w, 'd, ID, Self>,
        runtime: &mut <Self::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Option<(ingress::Resident<'a, 'w, 'd, ID, Self>, ingress::Receive<'a, 'w, 'd, ID, Self>)>
    where Self: 'ctx {
        let reason = match cause {
            ingress::CloseCause::Local => Reason::Local(LocalOrigin::OperationCancelled),
            ingress::CloseCause::Transport => Reason::Transport,
            ingress::CloseCause::Io(error) => {
            let key = recv.rearm.key();
            let (_, queue) = egress.lanes.bind_mut(key);
            let connection = &mut **resident.get_mut();
            closing::Closing::apply(&mut connection.state.closing.state, Directive::reconnect(Reason::Transport));
            let id = conn::Id::from_key(key);
            let ready = connection.io().wake_target();
            let state = &mut connection.state;
            let Some(mut closing) = state.closing.terminal::<ID>() else {
                return Some((resident, recv));
            };
            let urgency = match &mut state.phase {
                Some(active) => {
                    context.app.io_fail(
                        conn::Io::<ID, A::Wire, A::Conn, side::Primary<'d, ID>> {
                            id, conn: &mut active.conn, closing: closing.reborrow(), ready,
                            spec: marker::PhantomData,
                        },
                        queue, error, driver,
                    );
                    closing.finish::<true>(ready)
                }
                None => closing.finish::<false>(ready),
            };
            if matches!(urgency, conn::Urgency::Immediate) {
                connection.discard();
            }
                Reason::Transport
            }
            ingress::CloseCause::Application(error) => error.into(),
            ingress::CloseCause::Receive(error) => {
                let connection = &mut **resident.get_mut();
                let error = match error {
                    ParkError::Submit(error) => ParkError::Submit(
                        context.controller.rejected(connection.state.owner.attempt(), error),
                    ),
                    error => error,
                };
                let rule = Directive::from_receive(error);
                closing::Closing::apply(&mut connection.state.closing.state, rule);
                rule.reason()
            }
        };
        close::close_entry(
            context, resident, recv, reason, flights, egress, runtime, pending, turn, driver,
        )
    }
}
