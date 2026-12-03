use crate::{
    app::{env, receive},
    client::{
        self,
        app::{self, resume},
        attempt,
        close::{Directive, LocalOrigin, Reason},
        conn::{
            self, ClosePhase, claim, closing,
            engine::{
                self, liveness,
                ops::{close, fail},
                transfer::send,
            },
        },
        side::mode::Mode,
    },
    network::{
        conn::{
            egress::{self, flight::Lease, reserve::demand},
            event,
            pool::pending,
        },
        wire::{self, terminal},
    },
    service::bindings::failures::{self, end},
};
use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::driver::retained::flight;
use dope_core::driver::{
    life,
    route::Identity,
    schedule::{self, ready},
};
use std::{cell::Cell, ops::ControlFlow};

pub(in crate::client::conn::engine) fn finish<'a, 'w, 'd: 'w, ID, N, S, E, X, F>(
    state: &mut engine::State<'w, 'd, ID, N, S, E, X, F>,
    target: ready::Target<'d>,
    mut resident: engine::Resident<'a, 'w, 'd, ID, N, E::Wire>,
    recv: engine::Receive<'a, 'w, 'd, ID, N, E::Wire>,
    done: Result<receive::Outcome, event::Disposition>,
    flights: &flight::raw::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        N::Send,
        (),
        { client::IOV_CAP },
        demand::Fallible,
        Option<Lease<'d, { client::IOV_CAP }>>,
    >,
    runtime: &mut <E::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> ControlFlow<()>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
    N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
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
                    let (_, queue) = egress.lanes.bind_mut(key);
                    let link = &mut **resident.get_mut();
                    let packed = closing::Closing::apply(
                        link.state.closing.state.get_mut(),
                        Directive::reconnect(Reason::Transport),
                    );
                    let ready = link.control.io().wake_target();
                    let retiring = match packed.phase {
                        ClosePhase::Claimed => return ControlFlow::Break(()),
                        ClosePhase::Finalized => {
                            packed.claim();
                            true
                        }
                        _ => false,
                    };
                    let urgency = match &mut link.state.phase {
                        Some(active) => {
                            state.app.io_fail(
                                *error,
                                id,
                                &mut active.conn.conn_state,
                                Cell::from_mut(packed),
                                ready,
                                queue,
                                driver.context(),
                            );
                            packed.take_urgency()
                        }
                        None => claim::Urgency::Deferred,
                    };
                    if retiring && packed.restore() {
                        ready.wake();
                    }
                    if matches!(urgency, claim::Urgency::Immediate) {
                        link.control.discard();
                    }
                    break 'reason Reason::Transport;
                }
                Err(Disposition::Control(ControlRecv::Credit(cause))) => {
                    let rule = Directive::from_receive(event::ParkError::Credit(*cause));
                    closing::Closing::apply(resident.get_mut().state.closing.state.get_mut(), rule);
                    break 'reason rule.reason();
                }
                Ok(Outcome::Continue | Outcome::CloseAfter) => {}
                _ => {
                    if resident.get().control.terminal.has_send() {
                        pending.bound(key).wake();
                    }
                }
            }
            let terminal = {
                let control = &mut resident.get_mut().control;
                if control.terminal.is_pending() && control.io().is_app_held() {
                    Receive::Pending
                } else {
                    control.terminal.finish_recv()
                }
            };
            if matches!(terminal, Receive::Idle | Receive::Ended(_)) {
                match &done {
                    Ok(Outcome::Failed(error)) => {
                        resident.get_mut().control.discard();
                        break 'reason (*error).into();
                    }
                    Err(Disposition::Parked(ParkRecv::Failed(error))) => {
                        let link = &mut **resident.get_mut();
                        link.control.discard();
                        let error = match *error {
                            event::ParkError::Submit(error) => event::ParkError::Submit(
                                state.controller.rejected(link.state.owner.attempt(), error),
                            ),
                            error => error,
                        };
                        let rule = Directive::from_receive(error);
                        closing::Closing::apply(link.state.closing.state.get_mut(), rule);
                        break 'reason rule.reason();
                    }
                    _ => {}
                }
            }
            let end = match terminal {
                Receive::Failed(cause) => {
                    let link = &mut **resident.get_mut();
                    let packed = link.state.closing.failed(Reason::Transport);
                    let ready = link.control.io().wake_target();
                    let retiring = match packed.phase {
                        ClosePhase::Claimed => return ControlFlow::Break(()),
                        ClosePhase::Finalized => {
                            packed.claim();
                            true
                        }
                        _ => false,
                    };
                    let urgency = if link.state.phase.is_some() {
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
                    if retiring && packed.restore() {
                        ready.wake();
                    }
                    if matches!(urgency, claim::Urgency::Immediate) {
                        link.control.discard();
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
                            close::ready(&state.app, &**resident.get(), driver.context())
                    {
                        break 'reason reason;
                    }
                    return ControlFlow::Break(());
                }
                Receive::Idle => 'idle: {
                    match done {
                        Ok(Outcome::Continue) => {}
                        Ok(Outcome::CloseAfter) => {
                            resident.get_mut().control.close_after();
                        }
                        Ok(Outcome::Failed(_)) | Err(Disposition::Parked(ParkRecv::Failed(_))) => {
                            return ControlFlow::Break(());
                        }
                        Err(Disposition::Control(ControlRecv::Eof)) => {
                            let control = &resident.get().control;
                            if control.io().is_discarded() || control.terminal.is_done() {
                                break 'reason Reason::Transport;
                            }
                            break 'idle receive::End::Read;
                        }
                        Err(Disposition::Control(ControlRecv::Cancelled)) => {
                            break 'reason Reason::Local(LocalOrigin::OperationCancelled);
                        }
                        Err(Disposition::Control(
                            ControlRecv::NoChunk | ControlRecv::Discarded { .. },
                        )) => {
                            resident
                                .get_mut()
                                .state
                                .record_recv(driver.driver_ref().clock().now());
                            break 'submit;
                        }
                        Err(
                            Disposition::Control(ControlRecv::Failed(_) | ControlRecv::Credit(_))
                            | Disposition::Parked(ParkRecv::Closing | ParkRecv::Deferred)
                            | Disposition::Drop
                            | Disposition::Stale(_),
                        ) => return ControlFlow::Break(()),
                    }
                    let Some(reason) =
                        close::ready(&state.app, &**resident.get(), driver.context())
                    else {
                        return ControlFlow::Break(());
                    };
                    break 'reason reason;
                }
            };
            if resident.get().control.io().is_discarded() {
                break 'reason Reason::Transport;
            }
            let link = &mut **resident.get_mut();
            let packed = closing::Closing::apply(
                link.state.closing.state.get_mut(),
                Directive::reconnect(Reason::Remote),
            );
            let reason = packed.effective().reason();
            link.control.close_after();
            if matches!(packed.phase, ClosePhase::Finalized | ClosePhase::Claimed) {
                break 'reason reason;
            }
            let keep = match &mut link.state.phase {
                Some(active) => {
                    state
                        .app
                        .eof(id, &mut active.conn.conn_state, &link.state.closing, end)
                }
                None => false,
            };
            if matches!(link.state.closing.take_urgency(), claim::Urgency::Immediate) {
                link.control.discard();
                break 'reason reason;
            }
            if !keep {
                break 'reason reason;
            }
        }
        let queued = recv.storage.has_queued();
        let (lane, queue) = egress.lanes.bind_mut(key);
        <N::Requests as send::Policy<'w, 'd, E::Wire, ID, N>>::submit::<false, false, S, E, X>(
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
            turn,
            driver.context(),
        );
        let Some(reason) = close::ready(&state.app, &**resident.get(), driver.context()) else {
            if flow.is_continue() && resident.get().control.terminal.has_send() {
                pending.bound(key).wake();
            }
            return flow;
        };
        reason
    };
    match close::close_entry::<true, _, _, _, _, _, _>(
        state, target, resident, recv, reason, flights, egress, runtime, pending, turn, driver,
    ) {
        Some((resident, _)) => {
            if flow.is_continue() && resident.get().control.terminal.has_send() {
                pending.bound(key).wake();
            }
            flow
        }
        None => ControlFlow::Break(()),
    }
}
