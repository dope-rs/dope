use dope_core::driver::{self, retained::flight, route::Identity, schedule};
use crate::{
    app::{env, receive::{self, ingress::Dispatch}},
    client::{
        self, app, attempt,
        conn::{engine::{
            self, liveness, ops::{close, fail}, transfer::{effect, send},
        }},
        side::mode::Mode,
    },
    network::{
        connection::{egress::{self, reserve::demand}, pool::pending},
        wire,
    },
};

pub(in crate::client) trait Policy<'w, 'd: 'w, ID: Identity + 'd, A>:
    receive::Mode<A::Wire> + Dispatch<A::Wire>
where A: app::Application<'d, ID> {
    fn receive<'input, 'a, S, E, X>(
        context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
        resident: engine::Resident<'a, 'w, 'd, ID, A>,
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
        X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>;
}
