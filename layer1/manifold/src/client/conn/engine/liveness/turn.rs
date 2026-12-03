use dope_core::dope_sys::io::reactor::event::Report;
use std::{pin, task};

use dope_core::driver::{
    life,
    route::Identity,
    schedule::{self, clock, ready::wake},
};

use dope_net::Transport;

use crate::{
    app::env,
    client::{
        app::{self, resume},
        attempt,
        close::{Directive, Reason},
        conn::{
            self, claim, closing,
            engine::{
                self, liveness,
                ops::{
                    close::{self, Finalize},
                    fail,
                },
            },
        },
        deadline::{self, book},
    },
    network::wire,
    timing,
};

pub(in crate::client::conn::engine) fn poll<'w, 'd: 'w, ID, N, S, E, X, F>(
    mut machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, X, F>>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    X: liveness::Schedule<'d, ID, <E::Transport as Transport>::Prepared>,
{
    let now = driver.driver_ref().clock().now();
    let target = machine.as_ref().get_ref().drive.target();
    let wake = wake::Waker::from(target);
    let task::Poll::Ready(()) = machine
        .as_mut()
        .project()
        .state
        .liveness
        .alarm
        .poll(now, wake)
    else {
        return;
    };
    if let Some(side) = X::SIDE {
        let this = machine.as_mut().project();
        this.state
            .side
            .expire(side, &mut this.state.liveness, now, turn.maint(), driver);
    }
    expire_book(machine.as_mut(), now, turn, driver);
    machine.as_mut().project().state.liveness.rearm(target);
}

fn expire_book<'w, 'd: 'w, ID, N, S, E, X, F>(
    mut machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, X, F>>,
    now: clock::Moment<'d>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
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
        let close = {
            let this = machine.as_mut().project();
            let pool = &mut this.links.pool;
            let liveness = &mut this.state.liveness;
            let Some(item) = liveness.book.pop_expired(now) else {
                return;
            };
            let key = item.key();
            match pool.slab.get(key.parts()) {
                None => {
                    item.clear();
                    None
                }
                Some(slot) => match item.kind() {
                    deadline::Kind::Inbound => {
                        if !<N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::RESUMABLE {
                            item.cancel_recv();
                            None
                        } else if let Some(active) = &slot.state.phase {
                            match this.state.app.inbound(
                                conn::Id::from_key(key),
                                &active.conn.conn_state,
                                <E::Timing as timing::Policy>::IDLE_WINDOW,
                                driver.context().region_token(),
                            ) {
                                app::Inbound::Quiescent => {
                                    item.cancel_recv();
                                    None
                                }
                                app::Inbound::Awaiting(window) => {
                                    match item.rearm_recv(now, Some(active.last_recv), window) {
                                        book::Rearm::Future => None,
                                        book::Rearm::Expired => {
                                            Some((key, deadline::Kind::Inbound))
                                        }
                                    }
                                }
                            }
                        } else {
                            item.cancel_recv();
                            None
                        }
                    }
                    kind => {
                        item.clear();
                        Some((key, kind))
                    }
                },
            }
        };
        let _ = permit.into_parts();
        let Some((key, kind)) = close else {
            continue;
        };
        let rule = Directive::cut_retry(Reason::Timeout(kind));
        let this = machine.as_mut().project();
        let pool = &mut *this.links.pool;
        let Ok((mut resident, recv)) = pool.slab.try_entry(key) else {
            continue;
        };
        let slot = &mut **resident.get_mut();
        let claimed = matches!(
            closing::Closing::apply(slot.state.closing.state.get_mut(), rule).phase,
            conn::ClosePhase::Claimed,
        );
        if matches!(slot.state.closing.take_urgency(), claim::Urgency::Immediate) {
            slot.control.discard();
        }
        if claimed {
            continue;
        }
        drop(close::close_entry::<true, _, _, _, _, _, _>(
            this.state,
            this.drive.target(),
            resident,
            recv,
            rule.reason(),
            &pool.flights,
            &mut pool.egress,
            &mut pool.runtime,
            &pool.pending,
            turn.reborrow(),
            driver,
        ));
    }
}
