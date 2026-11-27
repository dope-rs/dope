use std::{pin, task};

use dope_core::{
    driver::{
        life, route::Identity, schedule,
        schedule::{clock, ready::wake},
    },
    io,
};

use crate::{
    app::env,
    client::{
        app, attempt,
        close::{Directive, Reason},
        conn::{self, engine::{self, liveness, ops::{close::Finalize, fail}}, state},
        deadline,
    },
    timing,
};

pub(in crate::client::conn::engine) fn poll<'w, 'd: 'w, ID, A, S, E, X>(
    mut machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, A, S, E, X>>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl io::Report>,
)
where
    ID: Identity + 'd,
    A: app::Lifecycle<'w, 'd, ID>,
    A::Continuation: liveness::Inspection<'d, ID, A>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
    X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    let now = driver.driver_ref().clock().now();
    let target = machine.as_ref().backoff();
    let wake = wake::Waker::from(target);
    let task::Poll::Ready(()) = machine.as_mut().project().links.liveness.alarm.poll(now, wake)
    else {
        return;
    };
    {
        let this = machine.as_mut().project();
        this.side.expire(&mut this.links.liveness, now, turn.maint(), driver);
    }
    expire_book(machine.as_mut(), now, turn, driver);
    machine.as_mut().project().links.liveness.rearm(target);
}

fn expire_book<'w, 'd: 'w, ID, A, S, E, X>(
    mut machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, A, S, E, X>>,
    now: clock::Moment<'d>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl io::Report>,
)
where
    ID: Identity + 'd,
    A: app::Lifecycle<'w, 'd, ID>,
    A::Continuation: liveness::Inspection<'d, ID, A>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
    X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    loop {
        let Some(permit) = turn.reborrow().maint().lease() else {
            return;
        };
        let close = {
            let this = machine.as_mut().project();
            let liveness::Links { pool, liveness, .. } = this.links;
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
                        let watch = state::ActiveRef::new(slot).map(|active| {
                            <A::Continuation as liveness::Inspection<'d, ID, A>>::inspect(
                                &*this.app, conn::Ref::new(active),
                                <E::Timing as timing::Policy>::IDLE_WINDOW, driver.context(),
                            )
                        });
                        match watch {
                            None | Some(liveness::Observation::Quiescent) => {
                                item.cancel_recv();
                                None
                            }
                            Some(liveness::Observation::Awaiting { window, seen }) => {
                                match item.rearm_recv(now, Some(seen), window) {
                                    deadline::book::Rearm::Future => None,
                                    deadline::book::Rearm::Expired => {
                                        Some((key, deadline::Kind::Inbound))
                                    }
                                }
                            }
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
        if let Some((key, kind)) = close {
            machine.as_mut().cut_close(
                key, Directive::cut_retry(Reason::Timeout(kind)), turn.reborrow(), driver,
            );
        }
    }
}
