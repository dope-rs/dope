use crate::client::conn::engine::ops::close::{gate, sealed::close_entry};
use crate::network::conn::Cause;
use crate::{
    app::env,
    client::{
        app::{self, resume},
        attempt,
        close::{Directive, Reason, Request as _},
        conn::{
            self, claim,
            engine::{
                Peers, liveness,
                ops::{close, fail},
            },
        },
        deadline,
    },
    network::{
        conn::{egress, event::SendOutcome, pool::recv::storage::queue::Ops as _},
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
    use crate::network::conn::pool::send::{done::Done, sealed};
    let Peers { links, state } = peers;
    let Ok(parsed) = links.pool.keys.parse(token) else {
        return;
    };
    let (slab, io) = links.pool.parts();
    let key = parsed.connection();
    let Ok((mut resident, recv)) = slab.try_entry(key) else {
        return;
    };
    let reason = 'reason: {
        let slot = &mut **resident.get_mut();
        let Some(mut done) = Done::select(&mut slot.control, token) else {
            return;
        };
        if let Some((_, claim::Urgency::Immediate)) =
            gate::requested(&state.app, done.control(), &mut slot.state.closing)
        {
            done.discard(slot.state.closing.cause());
        }
        let (lane, queue) = io.egress.lanes.bind_mut(key);
        let (outcome, space) = sealed::complete(done, io.flights, lane, result, driver.context());
        if let SendOutcome::Queued(prefix) = outcome {
            send::release(queue, prefix, driver.context());
        }
        let handle = io.pending.bound(key);
        handle.wait_send::<E::Wire>(slot.send_status().is_waiting());
        <<<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Reserve as Kind<E::Wire>>::release::<
            ID,
        >(space, io.runtime);
        if space == Availability::Released {
            io.pending.release_send();
        }
        let failure = match outcome {
            SendOutcome::Terminal | SendOutcome::Queued(_) | SendOutcome::Settled => {
                let terminal = matches!(outcome, SendOutcome::Terminal);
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
                    state.finish_send(slot, io.flights, handle, target, driver.context());
                } else {
                    let queued = recv.storage.has_queued();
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
                        (handle, lane, queue, &io.egress.flights, io.flights),
                        target,
                        queued,
                        turn.reborrow(),
                        driver.context(),
                    );
                }
                let Some(reason) = gate::ready(&state.app, slot, driver.context()) else {
                    return;
                };
                break 'reason reason;
            }
            SendOutcome::Rejected { failure } => {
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
                break 'reason rule.reason();
            }
            SendOutcome::Failed { failure } => conn::Transmit::Io(failure),
            SendOutcome::Invalid { error } => conn::Transmit::Invalid(error),
            SendOutcome::Direct { .. } | SendOutcome::DirectClosed => {
                slot.discard(Cause::Transport);
                break 'reason Reason::Transport;
            }
            SendOutcome::Close => break 'reason Reason::Transport,
            SendOutcome::Deferred => {
                handle.wake();
                return;
            }
            SendOutcome::Pending => return,
        };
        let closing = &mut slot.state.closing;
        conn::Closing::record(
            &mut closing.transmit,
            &mut closing.transmit_pending,
            failure,
        );
        Reason::Transport
    };
    drop(close_entry::<true, _, _, _, _, _, _>(
        state,
        target,
        (resident, recv),
        reason,
        io,
        turn,
        driver,
    ));
}
