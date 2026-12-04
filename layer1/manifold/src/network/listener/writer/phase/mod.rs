use crate::network::listener::handler::events;
use crate::network::conn::event::ParkError;
use crate::network::listener::conn::deadline::Kind;
use crate::{
    app::{env, receive},
    network::{
        conn::{
            Rearm,
            egress::{self, storage},
            event,
            pool::{
                pending,
                recv::storage::{queue::Ops as _, tail},
            },
            slot::{
                transmit::{self, outcome::Retention},
                types::{self, Readiness},
            },
        },
        listener::{
            self, conn,
            handler::{self, failures},
            writer::{self, flow, state},
        },
        wire::terminal,
    },
};
use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::driver::{self, life, route::Identity, schedule};
use o3::depot::arena::pool::recycle;
use std::{ops::ControlFlow, pin};

pub(in crate::network::listener) mod send;
mod wake;

use wake::Wake;

pub(in crate::network::listener) fn received<'w, 'd: 'w, ID, A>(
    next: Result<receive::Outcome, event::Disposition>,
    mut app: pin::Pin<&mut A>,
    app_conn: &mut A::Conn,
    mut scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
    slots: &recycle::Store<storage::Entry<{ listener::IOV_CAP }>>,
    driver: &mut driver::Local<'d>,
) -> (ControlFlow<bool, Option<flow::Flow>>, bool)
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    use event::{ControlRecv, Disposition, ParkRecv};
    use receive::Outcome;
    use terminal::Receive;

    match &next {
        Err(Disposition::Control(ControlRecv::Failed(error))) => {
            scope.state.fail(conn::Failure::Receive(*error));
            return (ControlFlow::Break(true), false);
        }
        Err(Disposition::Control(ControlRecv::Credit(cause))) => {
            scope
                .state
                .fail(conn::Failure::Park(ParkError::Credit(*cause)));
            return (ControlFlow::Break(true), false);
        }
        Err(Disposition::Parked(ParkRecv::Closing)) => return (ControlFlow::Break(true), false),
        Err(
            Disposition::Parked(ParkRecv::Deferred) | Disposition::Stale(_) | Disposition::Drop,
        ) => {
            return (ControlFlow::Break(false), false);
        }
        Ok(Outcome::Continue | Outcome::CloseAfter) => {}
        Ok(Outcome::Failed(_))
        | Err(
            Disposition::Parked(ParkRecv::Failed(_))
            | Disposition::Control(
                ControlRecv::Eof
                | ControlRecv::Cancelled
                | ControlRecv::NoChunk
                | ControlRecv::Discarded { .. },
            ),
        ) => {
            if scope.source.terminal.has_send() {
                scope.pending.wake();
            }
        }
    }

    let (wake, ended) = 'wake: {
        let end = match scope.source.terminal.finish_recv() {
            Receive::Failed(cause) => {
                <A::WireFailure as failures::Policy<'w, 'd, A, ID>>::wire_failed(
                    app, app_conn, scope, cause,
                );
                return (ControlFlow::Break(true), false);
            }
            Receive::Pending => {
                if matches!(next, Ok(Outcome::Continue | Outcome::CloseAfter)) {
                    break 'wake (Wake::Io, false);
                }
                return (ControlFlow::Break(false), false);
            }
            Receive::Ended(end) => Some(end),
            Receive::Idle => None,
        };
        let failure = match next {
            Ok(Outcome::Failed(cause)) => conn::Failure::Application(cause),
            Err(Disposition::Parked(ParkRecv::Failed(cause))) => conn::Failure::Park(cause),
            other => {
                let (end, ended) = match end {
                    Some(end) => (end, true),
                    None => match other {
                        Ok(Outcome::CloseAfter) => {
                            scope.source.close_after();
                            return (ControlFlow::Continue(None), false);
                        }
                        Err(Disposition::Control(ControlRecv::Eof)) => (terminal::End::Read, false),
                        Err(Disposition::Control(ControlRecv::Cancelled)) => {
                            return (ControlFlow::Break(true), false);
                        }
                        Err(Disposition::Control(ControlRecv::Discarded { finished })) => {
                            if finished {
                                events::Wake::Discarded.dispatch::<ID, A>(
                                    app.as_mut(),
                                    app_conn,
                                    scope.reborrow(),
                                    driver,
                                );
                            }
                            break 'wake (Wake::Progress, false);
                        }
                        _ => break 'wake (Wake::Io, false),
                    },
                };
                if scope.source.io().is_discarded() || !ended && scope.source.terminal.is_done() {
                    return (ControlFlow::Break(true), false);
                }
                scope.source.end_discard();
                scope.close_after();
                events::Wake::Eof(end).dispatch::<ID, A>(
                    app.as_mut(),
                    app_conn,
                    scope.reborrow(),
                    driver,
                );
                break 'wake (Wake::Io, ended);
            }
        };
        scope.source.discard();
        scope.state.fail(failure);
        return (ControlFlow::Break(true), false);
    };
    (
        ControlFlow::Continue(wake.advance(app, app_conn, scope, slots, driver)),
        ended,
    )
}

pub(in crate::network::listener) fn pending<'w, 'd: 'w, ID, A>(
    app: pin::Pin<&mut A>,
    app_conn: &mut A::Conn,
    scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
    recv: &mut listener::Receive<'_, 'w, 'd, ID, A>,
    slots: &recycle::Store<storage::Entry<{ listener::IOV_CAP }>>,
    driver: &mut driver::Local<'d>,
) -> Option<flow::Flow>
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    scope.source.engine.recv.pause();
    if scope.source.terminal.is_read_done() && scope.source.engine.recv.has_cancel() {
        recv.rearm.queue();
    } else {
        recv.rearm.remove();
    }
    scope.source.io().ready_handle().activate();
    Wake::Io.advance(app, app_conn, scope, slots, driver)
}

pub(in crate::network::listener) fn flush_dirty<'w, 'd: 'w, ID: Identity + 'd, A, E>(
    root: pin::Pin<&mut listener::Listener<'_, 'w, 'd, ID, A, E>>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    let mut this = root.project();
    let listener::Owner {
        pool,
        deadlines: timers,
        writes,
    } = this.owner;
    let Some((mut round, flights, egress, runtime, pending)) = pending::Round::new(&mut **pool)
    else {
        return;
    };
    while let Some((mut resident, mut recv)) = round.next(turn.reborrow().maint()) {
        let mut app = this.app.as_mut();
        let key = recv.rearm.key();
        let handle = pending.bound(key);
        let (output, queue) = egress.lanes.bind_mut(key);
        let close = 'observe: {
            let observed = 'advance: {
                let conn = &**resident.get();
                match conn.demand() {
                    types::Demand::Discard | types::Demand::Close => break 'observe true,
                    types::Demand::Barrier => {}
                    types::Demand::Terminal => {
                        let source = &mut resident.get_mut().control;
                        let scope = conn::Ctx {
                            schedule: source.io().has_owner().then_some(&mut *timers),
                            source,
                            state: &mut *output,
                            writes: &mut *writes,
                            slots: flights,
                            pending: handle,
                            queue,
                            work: turn.reborrow().app(),
                        };
                        commit_end(app.as_mut(), scope, driver.context());
                    }
                    types::Demand::Continue => {
                        let sending = conn.send_status();
                        let flow = flow::current(&sending, &output.send, queue.pending());
                        let flow = if handle.has_capacity() {
                            flow.retry()
                        } else {
                            let waiting = sending.is_waiting();
                            if !(waiting && sending.retention() == Retention::Held)
                                && !flow.is_runnable(waiting)
                            {
                                break 'advance Some(flow);
                            }
                            flow
                        };
                        let types::Entry {
                            control: source,
                            state,
                        } = &mut **resident.get_mut();
                        let scope = conn::Ctx {
                            schedule: source.io().has_owner().then_some(&mut *timers),
                            source,
                            state: &mut *output,
                            writes: &mut *writes,
                            slots: flights,
                            pending: handle,
                            queue,
                            work: turn.reborrow().app(),
                        };
                        break 'advance Wake::Maintenance(flow).advance(
                            app.as_mut(),
                            &mut state.conn,
                            scope,
                            &egress.flights,
                            driver.context(),
                        );
                    }
                }
                None
            };
            current(
                &mut resident,
                &mut recv,
                app.as_ref(),
                &output.send,
                queue,
                handle,
                observed,
            ) == Readiness::Due
        };
        if close {
            let _ = writer::finish::<false, ID, A>(
                resident,
                recv,
                ControlFlow::Break(true),
                false,
                app,
                this.accept.as_mut(),
                timers,
                writes,
                flights,
                output,
                queue,
                runtime,
                pending,
                turn.reborrow(),
                driver,
            );
        }
    }
}

pub(in crate::network::listener) fn commit_end<'scope, 'w, 'd: 'w, ID, A>(
    app: pin::Pin<&mut A>,
    mut scope: conn::Ctx<'scope, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
    driver: &mut driver::Local<'d>,
) where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let key = scope.source.key();
    let finish = transmit::finish(scope.source, scope.slots, driver);
    scope
        .pending
        .wait_send(scope.source.send_status().is_waiting());
    match finish {
        transmit::Finalize::Armed(()) => {
            if let Some(timer) = scope.schedule.as_deref_mut() {
                timer.ensure_send(scope.source.key(), driver.driver_ref().clock().now());
            }
        }
        transmit::Finalize::Rejected(failure) => {
            let closed = scope
                .state
                .send
                .retire(Some(conn::Transmit::Rejected(failure)), scope.writes);
            if let Some(schedule) = scope.schedule.as_deref_mut() {
                schedule.roots.cancel(scope.source.key(), Kind::Send);
            }
            writer::release(app, key, closed, handler::Disposition::Closed);
        }
        transmit::Finalize::Settled | transmit::Finalize::Abandoned => {
            if let Some(timer) = scope.schedule.as_deref_mut() {
                timer.roots.cancel(scope.source.key(), Kind::Send);
            }
        }
    }
}

pub(in crate::network::listener) fn current<'resident, 'queue, 'w, 'd: 'w, ID, A>(
    resident: &mut listener::Resident<'resident, 'w, 'd, ID, A>,
    recv: &mut listener::Receive<'resident, 'w, 'd, ID, A>,
    app: pin::Pin<&A>,
    send: &state::Send<'d, A::Egress, A::EgressTag>,
    queue: listener::Queue<'queue, 'd, A::Egress, A::EgressTag, A::EgressMode>,
    pending: pending::Handle<'_, 'd, ID>,
    observed: Option<flow::Flow>,
) -> Readiness
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let conn = &**resident.get();
    let gate = A::close_gate(
        app.as_ref(),
        &conn.state.conn,
        conn::Ref::new(&conn.control),
    );
    let gated = <A::Input as receive::Policy>::APPLICATION_GATED
        || <A::Input as receive::Policy>::EGRESS_COUPLED;
    let close = match observed {
        Some(flow::Flow::Inflight) => Readiness::Waiting,
        _ => conn.close_due(gate),
    };
    if conn.io().is_closing() || close == Readiness::Due && conn.terminal.is_done() {
        return close;
    }
    let sending = conn.send_status();
    let output = match observed {
        Some(flow) => flow,
        None => flow::current(&sending, send, queue.pending()),
    };
    let paused = gated
        && A::is_blocked(
            app.as_ref(),
            &conn.state.conn,
            conn::Ref::new(&conn.control),
            if matches!(output, flow::Flow::Clear) {
                egress::Pending::Absent
            } else {
                egress::Pending::Present
            },
        );
    let retry = output.is_runnable(sending.is_waiting());
    let finish = if matches!(output, flow::Flow::Clear) && close == Readiness::Due {
        Readiness::Due
    } else {
        Readiness::Waiting
    };
    if paused {
        let conn = &mut **resident.get_mut();
        if conn.control.engine.recv.pause_app().is_exhausted() {
            recv.rearm.remove();
        }
    } else if gated
        && close == Readiness::Waiting
        && (conn.io().is_app_held() || conn.terminal.is_read_done())
    {
        let tail = tail::Store::is_pending(resident);
        let conn = &mut **resident.get_mut();
        let queued = recv.storage.has_queued();
        let closing = conn.control.engine.lifecycle.is_closing();
        let ended = conn.terminal.is_read_done();
        let next = conn.control.engine.recv.resume_app(closing || ended);
        let wake = !closing
            && ((queued && (ended || next.is_some() && !conn.control.engine.recv.is_paused()))
                || tail && next.is_some()
                || conn.terminal.is_pending() && next.is_some());
        let ready = wake.then(|| conn.io().ready_handle());
        if next.is_some_and(Rearm::is_needed) && !queued {
            recv.rearm.queue();
        }
        if let Some(ready) = ready {
            ready.activate();
        }
    }
    if retry {
        pending.wake();
    }
    finish
}
