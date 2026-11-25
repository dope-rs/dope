use dope_core::driver::{self, route::Identity, schedule::{clock, ready}};

use crate::{
    app::env,
    client::{
        app,
        conn::{self, closing, engine::{self, liveness}, state},
        deadline,
    },
    timing,
};

pub(in crate::client::conn::engine) fn inspect<'w, 'd: 'w, ID: Identity + 'd, A, E, X>(
    app: &A,
    slot: &engine::Slot<'w, 'd, ID, A>,
    liveness: &mut liveness::State<'d, ID, <E::Transport as dope_net::Transport>::Prepared, X>,
    target: ready::Target<'d>,
    now: clock::Moment<'d>,
    driver: &mut driver::Context<'_, 'd>,
) where
    A: app::Lifecycle<'w, 'd, ID>,
    A::Continuation: liveness::Inspection<'d, ID, A>,
    E: env::Spec<Wire = A::Wire>,
    X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    if matches!(
        closing::Callback::new(&slot.state.closing),
        closing::Callback::Sealed
    ) {
        liveness.cancel(&slot.control, target, deadline::Kind::Inbound);
        return;
    }
    let Some(active) = state::ActiveRef::new(slot) else {
        return;
    };
    let watch = <A::Continuation as liveness::Inspection<'d, ID, A>>::inspect(
        app, conn::Ref::new(active), <E::Timing as timing::Policy>::IDLE_WINDOW, driver,
    );
    match watch {
        liveness::Observation::Quiescent => {
            liveness.cancel(&slot.control, target, deadline::Kind::Inbound);
        }
        liveness::Observation::Awaiting { window, seen } => {
            liveness.arm_inbound(&slot.control, target, now, Some(seen), window);
        }
    }
}
