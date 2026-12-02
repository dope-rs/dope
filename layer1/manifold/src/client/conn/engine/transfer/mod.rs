pub(in crate::client) mod flush;
pub(in crate::client::conn::engine) mod receiver;
pub(in crate::client) mod send;
pub(in crate::client) mod wakes;

use crate::{
    app::{env, receive},
    client::{
        self, app, attempt,
        conn::{
            self, claim,
            engine::{
                self, liveness,
                ops::{close, fail},
            },
        },
        side::mode::Mode,
    },
    network::{
        connection::{
            egress::{self, reserve::demand},
            pool::pending,
            slot::types,
        },
        wire,
    },
};
use dope_core::driver::{self, retained::flight, route::Identity, schedule};

fn take_urgency<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    control: &mut types::Control<'w, 'd, ID, W>,
    closing: &mut conn::Closing,
) -> claim::Urgency {
    let urgency = closing.take_urgency();
    if matches!(urgency, claim::Urgency::Immediate) {
        control.discard();
    }
    urgency
}

fn after_app<'a, 'w, 'd: 'w, ID, N, S, E, X, F>(
    state: &mut engine::State<'w, 'd, ID, N, S, E, X, F>,
    target: schedule::ready::Target<'d>,
    mut resident: engine::Resident<'a, 'w, 'd, ID, N, E::Wire>,
    recv: engine::Receive<'a, 'w, 'd, ID, N, E::Wire>,
    urgency: claim::Urgency,
    outcome: &receive::Outcome,
    queued: bool,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        N::Send,
        (),
        { client::IOV_CAP },
        demand::Fallible,
        Option<egress::flight::Lease<'d, { client::IOV_CAP }>>,
    >,
    runtime: &mut <E::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) -> Option<(
    engine::Resident<'a, 'w, 'd, ID, N, E::Wire>,
    engine::Receive<'a, 'w, 'd, ID, N, E::Wire>,
)>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    if matches!(urgency, claim::Urgency::Deferred)
        && !matches!(outcome, receive::Outcome::Failed(_))
    {
        let key = recv.rearm.key();
        let (lane, queue) = egress.lanes.bind_mut(key);
        <N::Requests as send::Policy<'w, 'd, E::Wire, ID, N>>::submit_admitted::<
            false,
            false,
            S,
            E,
            X,
        >(
            &mut state.app,
            &mut state.controller,
            &mut **resident.get_mut(),
            pending.bound(key),
            queue,
            lane,
            &egress.flights,
            flights,
            &mut state.liveness,
            target,
            queued,
            turn.reborrow(),
            driver.context(),
        );
        if let Some(reason) = close::ready(&state.app, &**resident.get(), driver.context()) {
            return close::close_entry::<true, _, _, _, _, _, _>(
                state, target, resident, recv, reason, flights, egress, runtime, pending, turn,
                driver,
            );
        }
    }
    Some((resident, recv))
}
