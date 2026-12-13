use crate::client::close::Request as _;
use crate::client::session::Observation as _;

use dope_core::driver::{
    self,
    route::Identity,
    schedule::{clock, ready},
};

use crate::{
    app::env,
    client::{
        app::{self, resume::Mode},
        conn::{
            self,
            engine::{self, liveness},
        },
        deadline,
    },
    network::{conn::slot::types::Access as _, wire},
    timing,
};

pub(in crate::client::conn::engine) fn inspect<'w, 'd: 'w, ID, N, E, X>(
    app: &N,
    (control, (state, phase)): &engine::Slot<'w, 'd, ID, N, E::Wire>,
    liveness: &mut liveness::State<'d, ID, <E::Transport as dope_net::Transport>::Prepared, X>,
    target: ready::Target<'d>,
    now: clock::Moment<'d>,
    driver: &mut driver::Local<'d>,
) where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    if matches!(
        state.closing.status(),
        conn::CloseStatus::Closing(conn::ClosePhase::Finalized | conn::ClosePhase::Claimed, _),
    ) {
        liveness.cancel(control, target, deadline::Kind::Inbound);
        return;
    }
    let Some(active) = phase else {
        return;
    };
    match <N::Continuation as Mode<'w, 'd, E::Wire, N, ID>>::Observation::inbound(
        app,
        conn::Id::from_key(control.fields().key),
        &active.conn.conn_state,
        <E::Timing as timing::Policy>::IDLE_WINDOW,
        driver.region_token(),
    ) {
        app::Inbound::Quiescent => {
            liveness.cancel(control, target, deadline::Kind::Inbound);
        }
        app::Inbound::Awaiting(window) => {
            liveness.arm_inbound(control, target, now, Some(active.last_recv), window);
        }
    }
}
