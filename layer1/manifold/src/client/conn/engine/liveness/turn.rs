use crate::client::conn::engine::ops::close::{gate, sealed::close_entry};
use crate::client::session::Observation as _;
use dope_core::dope_sys::io::reactor::event::Report;

use dope_core::driver::{
    life,
    route::Identity,
    schedule::{self, clock, ready},
};

use dope_net::Transport;

use crate::{
    app::env,
    client::{
        app::{self, resume::Mode},
        attempt,
        close::{Directive, Reason},
        conn::{
            self,
            engine::{
                self, liveness,
                ops::{close::Finalize, fail},
            },
        },
        deadline::{self, book},
    },
    network::wire,
    timing,
};

pub(in crate::client::conn::engine) fn poll<'w, 'd: 'w, ID, N, S, E, X, F>(
    peers: &mut engine::Peers<'w, 'd, ID, N, S, E, X, F>,
    target: ready::Target<'d>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    X: liveness::Schedule<'d, ID, <E::Transport as Transport>::Prepared>,
{
    let now = driver.driver_ref().clock().now();
    let state = &mut peers.state;
    if state.liveness.alarm.poll(now, target.into()).is_pending() {
        return;
    }
    if let Some(side) = X::SIDE {
        state
            .side
            .expire(side, &mut state.liveness, now, turn.maint(), driver);
    }
    expire_book(peers, target, now, turn, driver);
    peers.state.liveness.rearm(target);
}

fn expire_book<'w, 'd: 'w, ID, N, S, E, X, F>(
    peers: &mut engine::Peers<'w, 'd, ID, N, S, E, X, F>,
    target: ready::Target<'d>,
    now: clock::Moment<'d>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    X: liveness::Schedule<'d, ID, <E::Transport as Transport>::Prepared>,
{
    loop {
        let Some(permit) = turn.reborrow().maint().lease() else {
            return;
        };
        let Some(item) = peers.state.liveness.book.pop_expired(now) else {
            return;
        };
        let _ = permit.into_parts();
        let key = item.key();
        let kind = item.kind();
        let pool = &mut peers.links.pool;
        let keys = *pool.keys;
        let (slab, io) = pool.parts();
        let Ok(mut row) = slab.try_row(key) else {
            item.clear();
            continue;
        };
        if kind == deadline::Kind::Inbound {
            if let Some(active) = &row.get().state.phase
                && let app::Inbound::Awaiting(window) =
                    <N::Continuation as Mode<'w, 'd, E::Wire, N, ID>>::Observation::inbound(
                        &peers.state.app,
                        conn::Id::from_key(key),
                        &active.conn.conn_state,
                        <E::Timing as timing::Policy>::IDLE_WINDOW,
                        driver.context().region_token(),
                    )
            {
                if item.rearm_recv(now, Some(active.last_recv), window) == book::Rearm::Future {
                    continue;
                }
            } else {
                item.cancel_recv();
                continue;
            }
        } else {
            item.clear();
        }
        let rule = Directive::cut_retry(Reason::Timeout(kind));
        let slot = &mut **row.get_mut();
        let (claimed, _) = gate::apply(&mut slot.control, &mut slot.state.closing, rule);
        if claimed {
            continue;
        }
        drop(close_entry::<true, _, _, _, _, _, _>(
            &mut peers.state,
            target,
            row.select(keys),
            rule.reason(),
            io,
            turn.reborrow(),
            driver,
        ));
    }
}
