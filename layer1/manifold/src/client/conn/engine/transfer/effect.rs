use dope_core::driver::{self, retained::flight, route::Identity, schedule};
use crate::{
    app::{env, receive},
    client::{
        self, app, attempt,
        conn::{engine::{self, liveness, ops::{close, fail}, transfer::send}, flow},
        side::mode::Mode,
    },
    network::{
        connection::{egress::{self, reserve::demand}, pool::pending},
        wire,
    },
};

pub(in crate::client) trait Effect<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X>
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
{
    fn apply<'a>(
        self,
        context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
        resident: engine::Resident<'a, 'w, 'd, ID, A>,
        recv: engine::Receive<'a, 'd, ID, A>,
        flow: flow::Flow<()>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut egress::Storage<'d, ID, A::Send, (), { client::IOV_CAP }, demand::Fallible>,
        runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> (Option<(engine::Resident<'a, 'w, 'd, ID, A>, engine::Receive<'a, 'd, ID, A>)>, receive::Outcome)
    where A::Requests: send::Policy<'w, 'd, ID, A>;
}

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X> Effect<'w, 'd, ID, A, S, E, X> for app::ChunkOutcome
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
{
    fn apply<'a>(
        self,
        context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
        resident: engine::Resident<'a, 'w, 'd, ID, A>,
        recv: engine::Receive<'a, 'd, ID, A>,
        flow: flow::Flow<()>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut egress::Storage<'d, ID, A::Send, (), { client::IOV_CAP }, demand::Fallible>,
        runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> (Option<(engine::Resident<'a, 'w, 'd, ID, A>, engine::Receive<'a, 'd, ID, A>)>, receive::Outcome)
    where A::Requests: send::Policy<'w, 'd, ID, A> {
        if let Err(error) = self.into_result() {
            return (Some((resident, recv)), receive::Outcome::Failed(error));
        }
        let close = resident.get().state.closing.is_closing();
        let live = match flow {
            flow::Flow::Continue(()) => {
                <A::Requests as send::Policy<'w, 'd, ID, A>>::submit_entry::<false, false, S, E, X>(
                    context, resident, recv, flights, egress, runtime, pending, turn, driver,
                )
            }
            flow::Flow::Discarded(()) => Some((resident, recv)),
        };
        (live, if close { receive::Outcome::CloseAfter } else { receive::Outcome::Continue })
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X> Effect<'w, 'd, ID, A, S, E, X> for app::Resumed
where
    A: app::Resumable<'d, ID, Continuation = app::resume::Retained> + app::Lifecycle<'w, 'd, ID>,
    A::Continuation: liveness::Inspection<'d, ID, A>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: close::Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    fn apply<'a>(
        self,
        context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
        resident: engine::Resident<'a, 'w, 'd, ID, A>,
        recv: engine::Receive<'a, 'd, ID, A>,
        flow: flow::Flow<()>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut egress::Storage<'d, ID, A::Send, (), { client::IOV_CAP }, demand::Fallible>,
        runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> (Option<(engine::Resident<'a, 'w, 'd, ID, A>, engine::Receive<'a, 'd, ID, A>)>, receive::Outcome)
    where A::Requests: send::Policy<'w, 'd, ID, A> {
        match self {
            Self::Complete(done) => done.apply(
                context, resident, recv, flow, flights, egress, runtime, pending, turn, driver,
            ),
            Self::Paused(pause) => pause.apply(
                context, resident, recv, flow, flights, egress, runtime, pending, turn, driver,
            ),
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X> Effect<'w, 'd, ID, A, S, E, X> for app::Pause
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
{
    fn apply<'a>(
        self,
        context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
        mut resident: engine::Resident<'a, 'w, 'd, ID, A>,
        mut recv: engine::Receive<'a, 'd, ID, A>,
        flow: flow::Flow<()>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut egress::Storage<'d, ID, A::Send, (), { client::IOV_CAP }, demand::Fallible>,
        runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> (Option<(engine::Resident<'a, 'w, 'd, ID, A>, engine::Receive<'a, 'd, ID, A>)>, receive::Outcome)
    where A::Requests: send::Policy<'w, 'd, ID, A> {
        let connection = &mut **resident.get_mut();
        let close = connection.state.closing.is_closing();
        if !close {
            if connection.control.engine.operations.recv.pause_app().is_exhausted() {
                recv.rearm.remove();
            }
            if let app::Pause::Yield = self {
                connection.state.work.request_next();
                pending.bound(recv.rearm.key()).wake();
            }
        }
        let live = match flow {
            flow::Flow::Continue(()) => {
                <A::Requests as send::Policy<'w, 'd, ID, A>>::submit_entry::<false, false, S, E, X>(
                    context, resident, recv, flights, egress, runtime, pending, turn, driver,
                )
            }
            flow::Flow::Discarded(()) => Some((resident, recv)),
        };
        (live, if close { receive::Outcome::CloseAfter } else { receive::Outcome::Continue })
    }
}
