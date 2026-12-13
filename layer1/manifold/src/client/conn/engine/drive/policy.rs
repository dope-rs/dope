use crate::client::conn::engine::Bundle;
use crate::client::conn::engine::ops::close::{gate, sealed::close_entry};
use crate::network::conn::Cause;
use crate::{
    app::{env, receive},
    client::{
        app, attempt,
        close::{Directive, LocalOrigin, Reason},
        conn::{
            self, ClosePhase, claim,
            engine::{self, liveness, ops::close, transfer::send},
        },
        side::mode::Mode,
    },
    network::{
        conn::{event, setup::Native as _, slot::types::Access as _},
        wire::{self, terminal},
    },
    service::bindings::failures::{self, end},
};
use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::driver::{
    life,
    route::Identity,
    schedule::{self, ready},
};
use std::{cell::Cell, ops::ControlFlow};

pub(in crate::client::conn::engine) fn finish<'a, 'w, 'd: 'w, ID, N, S, E, X, F>(
    state: &mut engine::State<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    target: ready::Target<'d>,
    (mut resident, recv): engine::Selected<'a, 'w, 'd, ID, N, E::Wire>,
    done: Result<receive::Outcome, event::Disposition>,
    mut io: engine::Io<'_, 'w, 'd, ID, N::Send, E::Wire>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> ControlFlow<()>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Requests: send::Policy<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    S: attempt::Retire<'d, E::Transport, ID>,
    S: close::Finalize<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    F: failures::Source<N>,
    F::Sink: end::Sink<'w, 'd, E::Wire, ID>,
{
    use crate::network::conn::pool::recv::storage::queue::Ops as _;
    use event::{ControlRecv, Disposition, ParkRecv};
    use receive::Outcome;
    use terminal::Receive;

    let key = recv.rearm.key();
    let id = conn::Id::from_key(key);
    let mut flow = ControlFlow::Break(());
    let reason = 'reason: {
        'submit: {
            match &done {
                Err(
                    Disposition::Drop
                    | Disposition::Stale(_)
                    | Disposition::Parked(ParkRecv::Deferred),
                ) => return ControlFlow::Break(()),
                Err(Disposition::Parked(ParkRecv::Closing)) => break 'reason Reason::Transport,
                Err(Disposition::Control(ControlRecv::Failed(error))) => {
                    let (control, (local, phase)) = resident.get_mut();
                    let packed = conn::Closing::apply(
                        local.closing.state.get_mut(),
                        Directive::reconnect(Reason::Transport),
                    );
                    let ready = control.0.wake_target();
                    let retiring = match packed.phase {
                        ClosePhase::Claimed => return ControlFlow::Break(()),
                        ClosePhase::Finalized => {
                            packed.claim();
                            true
                        }
                        _ => false,
                    };
                    let urgency = match phase {
                        Some(active) => {
                            state.app.io_fail(
                                *error,
                                id,
                                &mut active.conn.conn_state,
                                Cell::from_mut(packed),
                                driver.context(),
                            );
                            packed.take_urgency()
                        }
                        None => claim::Urgency::Deferred,
                    };
                    if retiring && packed.restore().is_ready() {
                        ready.wake();
                    }
                    if matches!(urgency, claim::Urgency::Immediate) {
                        control.discard(packed.rule.reason().cause());
                    }
                    break 'reason Reason::Transport;
                }
                Err(Disposition::Control(ControlRecv::Credit(cause))) => {
                    let rule = Directive::from_receive(event::ParkError::Credit(*cause));
                    let (_, (local, _)) = resident.get_mut();
                    conn::Closing::apply(local.closing.state.get_mut(), rule);
                    break 'reason rule.reason();
                }
                Ok(Outcome::Continue | Outcome::CloseAfter) => {}
                _ => {
                    if resident.get().0.fields().terminal.has_send() {
                        io.pending.bound(key).wake();
                    }
                }
            }
            let terminal = {
                let ((_, (_, fields)), _) = resident.get_mut();
                if fields.terminal.is_pending() && fields.engine.is_app_held() {
                    Receive::Pending
                } else {
                    fields.terminal.finish_recv()
                }
            };
            if matches!(terminal, Receive::Idle | Receive::Ended(_)) {
                match &done {
                    Ok(Outcome::Failed(error)) => {
                        resident.get_mut().0.discard(Cause::Application);
                        break 'reason (*error).into();
                    }
                    Err(Disposition::Parked(ParkRecv::Failed(error))) => {
                        let (control, (local, _)) = resident.get_mut();
                        control.discard(Cause::Capacity);
                        let error = match *error {
                            event::ParkError::Submit(error) => event::ParkError::Submit(
                                state.controller.rejected(local.owner.attempt(), error),
                            ),
                            error => error,
                        };
                        let rule = Directive::from_receive(error);
                        conn::Closing::apply(local.closing.state.get_mut(), rule);
                        break 'reason rule.reason();
                    }
                    _ => {}
                }
            }
            let end = match terminal {
                Receive::Failed(cause) => {
                    let (control, (local, phase)) = resident.get_mut();
                    let packed = local.closing.failed(Reason::Transport);
                    let ready = control.0.wake_target();
                    let retiring = match packed.phase {
                        ClosePhase::Claimed => return ControlFlow::Break(()),
                        ClosePhase::Finalized => {
                            packed.claim();
                            true
                        }
                        _ => false,
                    };
                    let urgency = if phase.is_some() {
                        end::Sink::fail(
                            failures::Source::get(&state.failure, &state.app),
                            id,
                            cause,
                            driver.context().region_token(),
                        );
                        packed.take_urgency()
                    } else {
                        claim::Urgency::Deferred
                    };
                    if retiring && packed.restore().is_ready() {
                        ready.wake();
                    }
                    if matches!(urgency, claim::Urgency::Immediate) {
                        control.discard(Cause::Wire);
                    }
                    break 'reason Reason::Transport;
                }
                Receive::Ended(end) => {
                    flow = ControlFlow::Continue(());
                    end
                }
                Receive::Pending => {
                    if matches!(done, Ok(Outcome::Continue | Outcome::CloseAfter))
                        && let Some(reason) =
                            gate::ready(&state.app, resident.get(), driver.context())
                    {
                        break 'reason reason;
                    }
                    return ControlFlow::Break(());
                }
                Receive::Idle => 'idle: {
                    match done {
                        Ok(Outcome::Continue) => {}
                        Ok(Outcome::CloseAfter) => {
                            let ((_, (_, fields)), _) = resident.get_mut();
                            fields.close_after(Cause::Handler);
                        }
                        Ok(Outcome::Failed(_)) | Err(Disposition::Parked(ParkRecv::Failed(_))) => {
                            return ControlFlow::Break(());
                        }
                        Err(Disposition::Control(ControlRecv::Eof)) => {
                            let fields = resident.get().0.fields();
                            if fields.engine.is_discarded() || fields.terminal.is_done() {
                                break 'reason Reason::Transport;
                            }
                            break 'idle terminal::End::Read;
                        }
                        Err(Disposition::Control(ControlRecv::Cancelled)) => {
                            break 'reason Reason::Local(LocalOrigin::OperationCancelled);
                        }
                        Err(Disposition::Control(
                            ControlRecv::NoChunk | ControlRecv::Discarded { .. },
                        )) => {
                            if let (_, (_, Some(active))) = resident.get_mut() {
                                active.last_recv = turn.clock().now();
                            }
                            break 'submit;
                        }
                        Err(
                            Disposition::Control(ControlRecv::Failed(_) | ControlRecv::Credit(_))
                            | Disposition::Parked(ParkRecv::Closing | ParkRecv::Deferred)
                            | Disposition::Drop
                            | Disposition::Stale(_),
                        ) => return ControlFlow::Break(()),
                    }
                    let Some(reason) = gate::ready(&state.app, resident.get(), driver.context())
                    else {
                        return ControlFlow::Break(());
                    };
                    break 'reason reason;
                }
            };
            let (control, (local, phase)) = resident.get_mut();
            let (_, (_, fields)) = &mut *control;
            if fields.engine.is_discarded() {
                break 'reason Reason::Transport;
            }
            let packed = conn::Closing::apply(
                local.closing.state.get_mut(),
                Directive::reconnect(Reason::Remote),
            );
            let reason = packed.rule.reason();
            fields.close_after(Cause::PeerEof);
            if matches!(packed.phase, ClosePhase::Finalized | ClosePhase::Claimed) {
                break 'reason reason;
            }
            let keep = match phase {
                Some(active) => state
                    .app
                    .eof(id, &mut active.conn.conn_state, &local.closing, end),
                None => ControlFlow::Break(()),
            };
            if matches!(
                gate::take_urgency(control, &mut local.closing),
                claim::Urgency::Immediate
            ) {
                break 'reason reason;
            }
            if keep.is_break() {
                break 'reason reason;
            }
        }
        let queued = recv.storage.has_queued();
        let (lane, queue) = io.egress.lanes.bind_mut(key);
        send::submit(
            state,
            resident.get_mut(),
            (
                io.pending.bound(key),
                lane,
                queue,
                &io.egress.flights,
                io.flights,
            ),
            target,
            queued,
            turn,
            driver.context(),
        );
        let Some(reason) = gate::ready(&state.app, resident.get(), driver.context()) else {
            if flow.is_continue() && resident.get().0.fields().terminal.has_send() {
                io.pending.bound(key).wake();
            }
            return flow;
        };
        reason
    };
    match close_entry::<true, _, _, _, _, _, _>(
        state,
        target,
        (resident, recv),
        reason,
        io.reborrow(),
        turn,
        driver,
    ) {
        Some((resident, _)) => {
            if flow.is_continue() && resident.get().0.fields().terminal.has_send() {
                io.pending.bound(key).wake();
            }
            flow
        }
        None => ControlFlow::Break(()),
    }
}
