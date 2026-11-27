use crate::{
    app::{env, receive},
    client::{
        self, app, attempt,
        close::{Directive, LocalOrigin, Reason},
        conn::{
            self, State, closing,
            engine::{
                self, liveness,
                ops::{close, fail},
                transfer::send,
            },
            flow, state,
        },
        side::{self, mode::Mode},
    },
    network::{
        connection::{
            egress::{self, reserve::demand},
            event,
            pool::pending,
        },
        wire::{self, terminal},
    },
};
use dope_core::driver::{self, retained::flight, route::Identity, schedule};
use send::Policy as _;
use std::marker;

pub(in crate::client::conn::engine) fn finish<'a, 'w, 'd: 'w, ID, A, S, E, X>(
    context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
    mut resident: engine::Resident<'a, 'w, 'd, ID, A>,
    recv: engine::Receive<'a, 'd, ID, A>,
    done: Result<receive::Outcome, event::Disposition>,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<'d, ID, A::Send, (), { client::IOV_CAP }, demand::Fallible>,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) -> bool
where
    ID: Identity + 'd,
    A: app::Receive<'d, ID> + app::Lifecycle<'w, 'd, ID>,
    A::Continuation: liveness::Inspection<'d, ID, A>,
    A::Requests: send::Policy<'w, 'd, ID, A>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: close::Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    use crate::network::connection::pool::recv::storage::queue::Ops as _;
    use event::{ControlRecv as Control, Disposition, ParkRecv};
    use receive::Outcome;
    use terminal::Receive;

    let key = recv.rearm.key();
    let mut repeat = false;
    let reason = 'reason: {
        'submit: {
            match &done {
                Err(
                    Disposition::Drop
                    | Disposition::Stale(_)
                    | Disposition::Parked(ParkRecv::Deferred),
                ) => return false,
                Err(Disposition::Parked(ParkRecv::Closing)) => break 'reason Reason::Transport,
                Err(Disposition::Control(Control::Failed(error))) => {
                    let (_, queue) = egress.lanes.bind_mut(key);
                    let connection = &mut **resident.get_mut();
                    closing::Closing::apply(
                        &mut connection.state.closing.state,
                        Directive::reconnect(Reason::Transport),
                    );
                    let id = conn::Id::from_key(key);
                    let ready = connection.io().wake_target();
                    let state = &mut connection.state;
                    let Some(mut closing) = state.closing.terminal::<ID>() else {
                        return false;
                    };
                    let urgency = match &mut state.phase {
                        Some(active) => {
                            context.app.io_fail(
                                conn::Io::<ID, A::Wire, A::Conn, side::Primary<'d, ID>> {
                                    id,
                                    conn: &mut active.conn,
                                    closing: closing.reborrow(),
                                    ready,
                                    spec: marker::PhantomData,
                                },
                                queue,
                                *error,
                                driver.context(),
                            );
                            closing.finish::<true>(ready)
                        }
                        None => closing.finish::<false>(ready),
                    };
                    if matches!(urgency, conn::Urgency::Immediate) {
                        connection.discard();
                    }
                    break 'reason Reason::Transport;
                }
                Err(Disposition::Control(Control::Credit(cause))) => {
                    let rule = Directive::from_receive(event::ParkError::Credit(*cause));
                    closing::Closing::apply(&mut resident.get_mut().state.closing.state, rule);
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
                if control.terminal.is_pending() && control.is_app_held() {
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
                        let connection = &mut **resident.get_mut();
                        connection.control.discard();
                        let error = match *error {
                            event::ParkError::Submit(error) => event::ParkError::Submit(
                                context
                                    .controller
                                    .rejected(connection.state.owner.attempt(), error),
                            ),
                            error => error,
                        };
                        let rule = Directive::from_receive(error);
                        closing::Closing::apply(&mut connection.state.closing.state, rule);
                        break 'reason rule.reason();
                    }
                    _ => {}
                }
            }
            let end = match terminal {
                Receive::Failed(cause) => {
                    let (_, queue) = egress.lanes.bind_mut(key);
                    let connection = &mut **resident.get_mut();
                    connection.state.closing.failed(Reason::Transport);
                    let id = conn::Id::from_key(key);
                    let ready = connection.io().wake_target();
                    let state = &mut connection.state;
                    let Some(mut closing) = state.closing.terminal::<ID>() else {
                        return false;
                    };
                    let urgency = match &mut state.phase {
                        Some(active) => {
                            context.app.wire_fail(
                                conn::Io::<ID, A::Wire, A::Conn, side::Primary<'d, ID>> {
                                    id,
                                    conn: &mut active.conn,
                                    closing: closing.reborrow(),
                                    ready,
                                    spec: marker::PhantomData,
                                },
                                queue,
                                cause,
                                driver.context(),
                            );
                            closing.finish::<true>(ready)
                        }
                        None => closing.finish::<false>(ready),
                    };
                    if matches!(urgency, conn::Urgency::Immediate) {
                        connection.discard();
                    }
                    break 'reason Reason::Transport;
                }
                Receive::Ended(end) => {
                    repeat = true;
                    end
                }
                Receive::Pending => {
                    if matches!(done, Ok(Outcome::Continue | Outcome::CloseAfter))
                        && let Some(reason) =
                            close::ready(context.app, &mut **resident.get_mut(), driver.context())
                    {
                        break 'reason reason;
                    }
                    return false;
                }
                Receive::Idle => match done {
                    Ok(Outcome::Continue) => {
                        let Some(reason) =
                            close::ready(context.app, &mut **resident.get_mut(), driver.context())
                        else {
                            return false;
                        };
                        break 'reason reason;
                    }
                    Ok(Outcome::CloseAfter) => {
                        resident.get_mut().control.close_after();
                        let Some(reason) =
                            close::ready(context.app, &mut **resident.get_mut(), driver.context())
                        else {
                            return false;
                        };
                        break 'reason reason;
                    }
                    Ok(Outcome::Failed(_)) | Err(Disposition::Parked(ParkRecv::Failed(_))) => {
                        return false;
                    }
                    Err(Disposition::Control(Control::Eof)) => {
                        let control = &resident.get().control;
                        if control.is_discarded() || control.terminal.is_done() {
                            break 'reason Reason::Transport;
                        }
                        receive::End::Read
                    }
                    Err(Disposition::Control(Control::Cancelled)) => {
                        break 'reason Reason::Local(LocalOrigin::OperationCancelled);
                    }
                    Err(Disposition::Control(Control::NoChunk | Control::Discarded { .. })) => {
                        resident
                            .get_mut()
                            .state
                            .record_recv(driver.driver_ref().clock().now());
                        break 'submit;
                    }
                    Err(
                        Disposition::Control(Control::Failed(_) | Control::Credit(_))
                        | Disposition::Parked(ParkRecv::Closing | ParkRecv::Deferred)
                        | Disposition::Drop
                        | Disposition::Stale(_),
                    ) => return false,
                },
            };
            if resident.get().control.is_discarded() {
                break 'reason Reason::Transport;
            }
            let (_, queue) = egress.lanes.bind_mut(key);
            let connection = &mut **resident.get_mut();
            let reason = connection.state.reconnect(Reason::Remote).reason();
            connection.close_after();
            match closing::Callback::new(&connection.state.closing) {
                closing::Callback::Ready => {}
                closing::Callback::Sealed => break 'reason reason,
            }
            let id = conn::Id::from_key(key);
            let ready = connection.io().wake_target();
            let outcome = match &mut connection.state.phase {
                Some(active) => {
                    let active = state::ActiveMut::<ID, A::Wire, A::Conn, side::Primary<'d, ID>> {
                        id,
                        active,
                        closing: &mut connection.state.closing,
                        ready,
                        spec: marker::PhantomData,
                    };
                    let output = app::Receive::eof(
                        context.app,
                        conn::Ctx::new(active, turn.reborrow().app()),
                        end,
                        queue,
                        driver.context(),
                    );
                    State::reconcile(
                        &mut connection.state, output,
                        &mut connection.control.engine.operations.lifecycle,
                        &mut connection.control.engine.operations.recv, &mut connection.control.terminal,
                        connection.control.engine.establish.ready_handle(),
                    )
                }
                None => flow::Flow::Continue(app::Eof::Close),
            };
            match outcome {
                flow::Flow::Continue(app::Eof::Retain) => break 'submit,
                flow::Flow::Discarded(_) | flow::Flow::Continue(app::Eof::Close) => {
                    break 'reason reason;
                }
            }
        }
        let queued = recv.storage.has_queued();
        let (lane, queue) = egress.lanes.bind_mut(key);
        A::Requests::submit_admitted::<false, false, S, E, X>(
            context.app,
            context.controller,
            &mut **resident.get_mut(),
            pending.bound(key),
            queue,
            lane,
            &egress.flights,
            flights,
            context.liveness,
            context.target,
            queued,
            turn,
            driver.context(),
        );
        let Some(reason) = close::ready(context.app, &mut **resident.get_mut(), driver.context()) else {
            if repeat && resident.get().control.terminal.has_send() {
                pending.bound(key).wake();
            }
            return repeat;
        };
        reason
    };
    match close::close_entry(
        context, resident, recv, reason, flights, egress, runtime, pending, turn, driver,
    ) {
        Some((resident, _)) => {
            if repeat && resident.get().control.terminal.has_send() {
                pending.bound(key).wake();
            }
            repeat
        }
        None => false,
    }
}
