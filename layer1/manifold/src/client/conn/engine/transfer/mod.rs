use crate::client::conn::engine::ops::close::gate;
use crate::{
    app::env,
    client::{
        app::{self, resume},
        attempt,
        close::{Directive, Reason, Request as _},
        conn::{
            self,
            engine::{
                Peers, liveness,
                ops::{close, fail},
            },
        },
        deadline,
    },
    network::{
        conn::{
            egress,
            event::SendOutcome,
            pool::{self, recv::storage::queue::Ops as _},
        },
        wire::{
            self,
            receive::{Policy, reserve::Kind},
            send::Availability,
        },
    },
    timing,
};
use dope_core::{
    Errno,
    dope_sys::io::reactor::event::{Report, kind},
    driver::{
        life,
        route::{self, Identity},
        schedule::{self, ready},
    },
    io::transfer::Len,
};

pub(in crate::client::conn::engine) mod receiver;
pub(in crate::client) mod send;

pub(in crate::client) fn complete<'w, 'd: 'w, ID: Identity + 'd, N, S, E, X, F>(
    peers: &mut Peers<'w, 'd, ID, N, S, E, X, F>,
    target: ready::Target<'d>,
    token: route::Erased<'d, kind::Send, impl route::Selection>,
    result: Result<Len, Errno>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    use crate::network::conn::pool::send::raw;
    let Peers { links, state } = peers;
    let pool::Connections {
        keys,
        flights,
        slab,
        egress,
        runtime,
        pending,
    } = &mut *links.pool;
    let Ok(parsed) = keys.parse(token) else {
        return;
    };
    let key = parsed.connection();
    let Ok((mut resident, recv)) = slab.try_entry(key) else {
        return;
    };
    let reason = {
        let (lane, queue) = egress.lanes.bind_mut(key);
        let (outcome, space) = {
            let conn = &mut **resident.get_mut();
            let control = &mut conn.control;
            let Some(active) = control.engine.active.occupied() else {
                return;
            };
            if !active.get().matches(token) {
                return;
            }
            let (active, vacant) = active.take();
            drop(vacant);
            let _ = gate::request(&state.app, control, &mut conn.state.closing);
            // SAFETY: this resident still owns the slot just taken. The close update
            // touches only state, lifecycle, receive, terminal and ready.
            unsafe {
                raw::complete(
                    control,
                    flights,
                    lane,
                    active.retire(),
                    result,
                    driver.context(),
                )
            }
        };
        if matches!(outcome, SendOutcome::Queued)
            && let Some(lease) = lane.take()
        {
            // SAFETY: complete_send validated this lane's terminal native prefix.
            let (head, bytes) = unsafe { lease.release() };
            send::release(queue, head, bytes, driver.context());
        }
        pending
            .bound(key)
            .wait_send(resident.get().send_status().is_waiting());
        <<<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Reserve as Kind<E::Wire>>::release::<
            ID,
        >(space, runtime);
        if space == Availability::Released {
            pending.release_send();
        }
        match outcome {
            SendOutcome::Terminal | SendOutcome::Queued | SendOutcome::WriteShutdown => {
                let terminal = matches!(outcome, SendOutcome::Terminal);
                let slot = &mut **resident.get_mut();
                if (terminal || slot.state.phase.is_some())
                    && !matches!(
                        slot.state.closing.status(),
                        conn::CloseStatus::Closing(
                            conn::ClosePhase::Finalized | conn::ClosePhase::Claimed,
                            _
                        ),
                    )
                {
                    if slot.state.work.has_requests() && !terminal {
                        state.liveness.arm_after(
                            &slot.control,
                            target,
                            deadline::Fixed::Send,
                            driver.driver_ref().clock().now(),
                            <E::Timing as timing::Policy>::SEND_DEADLINE,
                        );
                    } else {
                        state
                            .liveness
                            .cancel(&slot.control, target, deadline::Kind::Send);
                    }
                }
                if terminal {
                    state.finish_send(slot, flights, pending.bound(key), target, driver.context());
                } else {
                    let queued = recv.storage.has_queued();
                    let handle = pending.bound(key);
                    if let Some(active) = &mut slot.state.phase {
                        if let Some(observer) = state.app.send_events() {
                            let pending =
                                if queue.is_empty() && !slot.control.send_status().is_closing() {
                                    egress::Pending::Absent
                                } else {
                                    egress::Pending::Present
                                };
                            app::SendEvents::<N::Send, ID>::sent(
                                observer,
                                conn::Id::from_key(key),
                                pending,
                                driver.context().state_token(),
                            );
                        }
                        if <N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::wake(
                            &mut active.conn,
                        )
                        .is_ready()
                        {
                            if !slot.state.closing.is_closing() {
                                slot.state.work.request_next();
                            }
                            handle.wake();
                        }
                        state.drain(
                            slot,
                            handle,
                            queue,
                            target,
                            turn.reborrow(),
                            driver.context(),
                        );
                    }
                    send::submit(
                        state,
                        slot,
                        handle,
                        lane,
                        queue,
                        &egress.flights,
                        flights,
                        target,
                        queued,
                        turn.reborrow(),
                        driver.context(),
                    );
                }
                gate::ready(&state.app, slot, driver.context())
            }
            SendOutcome::Rejected { failure } => {
                let slot = &mut **resident.get_mut();
                conn::Closing::record(
                    &mut slot.state.closing.transmit,
                    &mut slot.state.closing.transmit_pending,
                    conn::Transmit::Rejected(failure),
                );
                let error = state
                    .controller
                    .rejected(slot.state.owner.attempt(), failure.into_error());
                let rule = Directive::from_submit(error);
                conn::Closing::apply(slot.state.closing.state.get_mut(), rule);
                Some(rule.reason())
            }
            SendOutcome::Failed { failure } => {
                let close = &mut resident.get_mut().state.closing;
                conn::Closing::record(
                    &mut close.transmit,
                    &mut close.transmit_pending,
                    conn::Transmit::Io(failure),
                );
                Some(Reason::Transport)
            }
            SendOutcome::Invalid { error } => {
                let close = &mut resident.get_mut().state.closing;
                conn::Closing::record(
                    &mut close.transmit,
                    &mut close.transmit_pending,
                    conn::Transmit::Invalid(error),
                );
                Some(Reason::Transport)
            }
            SendOutcome::Direct { .. } | SendOutcome::DirectClosed => {
                resident.get_mut().discard();
                Some(Reason::Transport)
            }
            SendOutcome::Close => Some(Reason::Transport),
            SendOutcome::Deferred => {
                pending.bound(key).wake();
                return;
            }
            SendOutcome::Pending => return,
        }
    };
    if let Some(reason) = reason {
        drop(close::close_entry::<true, _, _, _, _, _, _>(
            state, target, resident, recv, reason, flights, egress, runtime, pending, turn, driver,
        ));
    }
}
