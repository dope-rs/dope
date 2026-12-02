use crate::client::close::Request as _;

use dope_core::driver::{
    self,
    route::Identity,
    schedule::{clock, ready},
};

use crate::{
    app::env,
    client::{
        app,
        conn::{
            self,
            engine::{self, liveness},
        },
        deadline,
    },
    network::wire,
    timing,
};

pub(in crate::client::conn::engine) fn inspect<'w, 'd: 'w, ID, N, E, X>(
    app: &N,
    slot: &engine::Slot<'w, 'd, ID, N, E::Wire>,
    liveness: &mut liveness::State<'d, ID, <E::Transport as dope_net::Transport>::Prepared, X>,
    target: ready::Target<'d>,
    now: clock::Moment<'d>,
    driver: &mut driver::Local<'d>,
) where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    if matches!(
        slot.state.closing.status(),
        conn::CloseStatus::Closing(conn::ClosePhase::Finalized | conn::ClosePhase::Claimed, _),
    ) {
        liveness.cancel(&slot.control, target, deadline::Kind::Inbound);
        return;
    }
    let Some(active) = &slot.state.phase else {
        return;
    };
    if !<N::Continuation as app::resume::Mode<'w, 'd, E::Wire, N, ID>>::RESUMABLE {
        liveness.cancel(&slot.control, target, deadline::Kind::Inbound);
        return;
    }
    match app.inbound(
        conn::Id::from_key(slot.key()),
        &active.conn.conn_state,
        <E::Timing as timing::Policy>::IDLE_WINDOW,
        driver.region_token(),
    ) {
        app::Inbound::Quiescent => {
            liveness.cancel(&slot.control, target, deadline::Kind::Inbound);
        }
        app::Inbound::Awaiting(window) => {
            liveness.arm_inbound(&slot.control, target, now, Some(active.last_recv), window);
        }
    }
}
