use crate::network::conn::event::ParkError;
use crate::{
    app::{env, receive},
    network::{
        conn::{
            Rearm,
            egress::{self, credit, flight},
            event,
            pool::{
                pending,
                recv::storage::{queue::Ops as _, tail},
                send::submit_queue,
            },
            slot::{
                transmit::{self, graceful, outcome},
                types::{self, Readiness},
            },
        },
        listener::{
            self, conn,
            handler::{self, failures},
            writer::{self, flow, memory::direct::advance_send, phase, state},
        },
        wire::send::reclaim,
    },
};
use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::driver::{self, life, route::Identity, schedule};
use o3::depot::arena::pool::recycle;
use std::{ops::ControlFlow, pin};
use transmit::outcome::Retention;

pub(in crate::network::listener) mod send;

#[derive(Clone, Copy)]
pub(in crate::network::listener) enum Wake {
    Maintenance(flow::Flow),
    Io,
    Progress,
}

pub(in crate::network::listener) fn received<'w, 'd: 'w, ID, A>(
    next: Result<receive::Outcome, event::Disposition>,
    mut app: pin::Pin<&mut A>,
    app_conn: &mut A::Conn,
    mut scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
    slots: &recycle::Store<flight::Entry<{ listener::IOV_CAP }>>,
    driver: &mut driver::Local<'d>,
) -> (ControlFlow<bool, Option<flow::Flow>>, bool)
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    use crate::app::receive::Outcome;
    use crate::network::wire::terminal::Receive;

    let mut ended = false;
    let step = 'apply: {
        let cause = 'wire: {
            let wake = 'wake: {
                let end = match next {
                    Ok(done @ (Outcome::Continue | Outcome::CloseAfter)) => {
                        match scope.source.terminal.finish_recv() {
                            Receive::Ended(end) => end,
                            Receive::Failed(cause) => break 'wire cause,
                            Receive::Idle if matches!(done, Outcome::CloseAfter) => {
                                scope.source.close_after();
                                break 'wake None;
                            }
                            Receive::Pending | Receive::Idle => {
                                break 'wake Some(phase::Wake::Io);
                            }
                        }
                    }
                    Ok(Outcome::Failed(cause)) => {
                        if scope.source.terminal.has_send() {
                            scope.pending.wake();
                        }
                        match scope.source.terminal.finish_recv() {
                            Receive::Failed(error) => break 'wire error,
                            Receive::Pending => break 'apply ControlFlow::Break(false),
                            Receive::Ended(_) | Receive::Idle => {
                                scope.source.discard();
                                scope.state.fail(conn::Failure::Application(cause));
                            }
                        }
                        break 'apply ControlFlow::Break(true);
                    }
                    Err(event::Disposition::Control(event::ControlRecv::Failed(cause))) => {
                        scope.state.fail(conn::Failure::Receive(cause));
                        break 'apply ControlFlow::Break(true);
                    }
                    Err(event::Disposition::Control(event::ControlRecv::Credit(cause))) => {
                        scope
                            .state
                            .fail(conn::Failure::Park(ParkError::Credit(cause)));
                        break 'apply ControlFlow::Break(true);
                    }
                    Err(event::Disposition::Control(event::ControlRecv::Eof)) => {
                        if scope.source.terminal.has_send() {
                            scope.pending.wake();
                        }
                        match scope.source.terminal.finish_recv() {
                            Receive::Ended(end) => end,
                            Receive::Failed(cause) => break 'wire cause,
                            Receive::Pending => break 'apply ControlFlow::Break(false),
                            Receive::Idle => {
                                if scope.source.io().is_discarded()
                                    || scope.source.terminal.is_done()
                                {
                                    break 'apply ControlFlow::Break(true);
                                }
                                scope.source.end_discard();
                                scope.close_after();
                                A::eof(
                                    app.as_mut(),
                                    app_conn,
                                    scope.reborrow(),
                                    receive::End::Read,
                                    driver,
                                );
                                break 'wake Some(phase::Wake::Io);
                            }
                        }
                    }
                    Err(event::Disposition::Control(event::ControlRecv::Cancelled)) => {
                        if scope.source.terminal.has_send() {
                            scope.pending.wake();
                        }
                        match scope.source.terminal.finish_recv() {
                            Receive::Ended(end) => end,
                            Receive::Failed(cause) => break 'wire cause,
                            Receive::Pending => break 'apply ControlFlow::Break(false),
                            Receive::Idle => break 'apply ControlFlow::Break(true),
                        }
                    }
                    Err(event::Disposition::Control(event::ControlRecv::NoChunk)) => {
                        if scope.source.terminal.has_send() {
                            scope.pending.wake();
                        }
                        match scope.source.terminal.finish_recv() {
                            Receive::Ended(end) => end,
                            Receive::Failed(cause) => break 'wire cause,
                            Receive::Pending => break 'apply ControlFlow::Break(false),
                            Receive::Idle => break 'wake Some(phase::Wake::Io),
                        }
                    }
                    Err(event::Disposition::Control(event::ControlRecv::Discarded {
                        finished,
                    })) => {
                        if scope.source.terminal.has_send() {
                            scope.pending.wake();
                        }
                        match scope.source.terminal.finish_recv() {
                            Receive::Ended(end) => end,
                            Receive::Failed(cause) => break 'wire cause,
                            Receive::Pending => break 'apply ControlFlow::Break(false),
                            Receive::Idle => {
                                if finished {
                                    A::discarded(app.as_mut(), app_conn, scope.reborrow(), driver);
                                }
                                break 'wake Some(phase::Wake::Progress);
                            }
                        }
                    }
                    Err(event::Disposition::Parked(event::ParkRecv::Closing)) => {
                        break 'apply ControlFlow::Break(true);
                    }
                    Err(event::Disposition::Parked(event::ParkRecv::Failed(cause))) => {
                        if scope.source.terminal.has_send() {
                            scope.pending.wake();
                        }
                        match scope.source.terminal.finish_recv() {
                            Receive::Failed(error) => break 'wire error,
                            Receive::Pending => break 'apply ControlFlow::Break(false),
                            Receive::Ended(_) | Receive::Idle => {
                                scope.source.discard();
                                scope.state.fail(conn::Failure::Park(cause));
                            }
                        }
                        break 'apply ControlFlow::Break(true);
                    }
                    Err(
                        event::Disposition::Parked(event::ParkRecv::Deferred)
                        | event::Disposition::Stale(_)
                        | event::Disposition::Drop,
                    ) => break 'apply ControlFlow::Break(false),
                };
                if scope.source.io().is_discarded() {
                    break 'apply ControlFlow::Break(true);
                }
                scope.source.end_discard();
                scope.close_after();
                A::eof(app.as_mut(), app_conn, scope.reborrow(), end, driver);
                ended = true;
                Some(phase::Wake::Io)
            };
            break 'apply ControlFlow::Continue(wake);
        };
        <A::WireFailure as failures::Policy<'w, 'd, A, ID>>::wire_failed(
            app.as_mut(),
            app_conn,
            scope.reborrow(),
            cause,
        );
        break 'apply ControlFlow::Break(true);
    };
    let step = match step {
        ControlFlow::Break(close) => ControlFlow::Break(close),
        ControlFlow::Continue(wake) => ControlFlow::Continue(match wake {
            Some(wake) => advance(app, app_conn, scope, slots, wake, driver),
            None => None,
        }),
    };
    (step, ended)
}

pub(in crate::network::listener) fn pending<'w, 'd: 'w, ID, A>(
    app: pin::Pin<&mut A>,
    app_conn: &mut A::Conn,
    scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
    recv: &mut listener::Receive<'_, 'w, 'd, ID, A>,
    slots: &recycle::Store<flight::Entry<{ listener::IOV_CAP }>>,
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
    advance(app, app_conn, scope, slots, Wake::Io, driver)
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
        let close = {
            'observe: {
                let conn = &**resident.get();
                match conn.demand() {
                    types::Demand::Discard | types::Demand::Close => break 'observe true,
                    types::Demand::Barrier => {}
                    types::Demand::Terminal => {
                        let types::Entry {
                            control: source,
                            state,
                        } = &mut **resident.get_mut();
                        let conn::State {
                            conn: _,
                            admission: _,
                        } = state;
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
                        let unheld = flow::unheld(&sending, &output.send, queue.pending());
                        let flow = unheld.observe(&sending);
                        let flow = if handle.has_capacity() {
                            flow.retry()
                        } else {
                            let waiting = sending.is_waiting();
                            if !(waiting && sending.retention() == Retention::Held)
                                && !flow.is_runnable(waiting)
                            {
                                break 'observe current(
                                    &mut resident,
                                    &mut recv,
                                    app.as_ref(),
                                    &output.send,
                                    queue,
                                    handle,
                                    Some(unheld),
                                ) == Readiness::Due;
                            }
                            flow
                        };
                        let types::Entry {
                            control: source,
                            state,
                        } = &mut **resident.get_mut();
                        let conn::State {
                            conn: app_conn,
                            admission: _,
                        } = state;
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
                        let unheld = advance(
                            app.as_mut(),
                            app_conn,
                            scope,
                            &egress.flights,
                            Wake::Maintenance(flow),
                            driver.context(),
                        );
                        break 'observe current(
                            &mut resident,
                            &mut recv,
                            app.as_ref(),
                            &output.send,
                            queue,
                            handle,
                            unheld,
                        ) == Readiness::Due;
                    }
                }
                current(
                    &mut resident,
                    &mut recv,
                    app.as_ref(),
                    &output.send,
                    queue,
                    handle,
                    None,
                ) == Readiness::Due
            }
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
                timer.ensure_send(scope.source, driver.driver_ref().clock().now());
            }
        }
        transmit::Finalize::Rejected(failure) => {
            let closed = scope
                .state
                .send
                .retire(Some(conn::Transmit::Rejected(failure)), scope.writes);
            if let Some(schedule) = scope.schedule.as_deref_mut() {
                schedule.cancel_send(scope.source);
            }
            writer::release(app, key, closed, handler::Disposition::Closed);
        }
        transmit::Finalize::Settled | transmit::Finalize::Abandoned => {
            if let Some(timer) = scope.schedule.as_deref_mut() {
                timer.cancel_send(scope.source);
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
    unheld: Option<flow::Flow>,
) -> Readiness
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let close = 'current: {
        let conn = &**resident.get();
        let gate = A::close_gate(
            app.as_ref(),
            &conn.state.conn,
            conn::Ref::new(&conn.control),
        );
        let gated = <A::Input as receive::Policy>::APPLICATION_GATED
            || <A::Input as receive::Policy>::EGRESS_COUPLED;
        let close = match unheld {
            Some(flow::Flow::Inflight) => Readiness::Waiting,
            _ => conn.close_due(gate),
        };
        if conn.io().is_closing() || close == Readiness::Due && conn.terminal.is_done() {
            break 'current close;
        }
        let sending = conn.send_status();
        let base = match unheld {
            Some(flow) => flow,
            None => flow::unheld(&sending, send, queue.pending()),
        };
        let output = base.observe(&sending);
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
    };
    close
}

pub(in crate::network::listener) fn advance<'scope, 'w, 'd: 'w, ID, A>(
    mut app: pin::Pin<&mut A>,
    app_conn: &mut A::Conn,
    mut scope: conn::Ctx<'scope, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
    slots: &recycle::Store<flight::Entry<{ listener::IOV_CAP }>>,
    wake: phase::Wake,
    driver: &mut driver::Local<'d>,
) -> Option<flow::Flow>
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let key = scope.source.key();
    let result = 'send: {
        let flow = match wake {
            phase::Wake::Maintenance(flow) => {
                if let Some(timer) = scope.schedule.as_deref_mut() {
                    timer.ensure_send(scope.source, driver.driver_ref().clock().now());
                };
                flow
            }
            phase::Wake::Io | phase::Wake::Progress => {
                if matches!(wake, phase::Wake::Progress) {
                    if let Some(timer) = scope.schedule.as_deref_mut() {
                        timer.progress(scope.source, driver.driver_ref().clock().now());
                    };
                }
                if scope.source.io().is_closing() {
                    break 'send Ok(flow::Flow::Clear);
                }
                flow::current(
                    &scope.source.send_status(),
                    &scope.state.send,
                    scope.queue.pending(),
                )
                .retry()
            }
        };
        match flow {
            flow::Flow::Inflight => Ok(flow::Flow::Inflight),
            flow::Flow::Done => Ok(flow::Flow::Done),
            flow::Flow::Plain => match advance_send(
                scope.source,
                &mut scope.state.send,
                scope.slots,
                scope.pending,
                driver,
            ) {
                outcome::Progress::Submitted => Ok(flow::Flow::Inflight),
                outcome::Progress::Idle
                | outcome::Progress::Ended
                | outcome::Progress::Discarded
                | outcome::Progress::Rejected(_) => Ok(flow::current(
                    &scope.source.send_status(),
                    &scope.state.send,
                    scope.queue.pending(),
                )),
            },
            flow::Flow::Stalled | flow::Flow::Held | flow::Flow::Clear => {
                let from = scope.state.send.source();
                let progress =
                    graceful::flush(scope.source, scope.slots, driver, key.target(), from);
                scope
                    .pending
                    .wait_send(scope.source.send_status().is_waiting());
                match progress {
                    outcome::Progress::Submitted => Ok(flow::Flow::Inflight),
                    outcome::Progress::Idle
                    | outcome::Progress::Ended
                    | outcome::Progress::Discarded => Ok(flow::current(
                        &scope.source.send_status(),
                        &scope.state.send,
                        scope.queue.pending(),
                    )),
                    outcome::Progress::Rejected(error) => {
                        scope.source.discard();
                        let failure = event::SendSource::from(Some(from)).failure(error);
                        Err(conn::Transmit::Rejected(failure))
                    }
                }
            }
            flow::Flow::Deferred => {
                let done = match submit_queue(
                    scope.source,
                    &mut scope.state.send.descriptor,
                    scope.queue,
                    slots,
                    scope.slots,
                    driver,
                ) {
                    ControlFlow::Break(done) => done,
                    ControlFlow::Continue((advance, head, mut bytes)) => {
                        let mut cursor = Some(head);
                        let (native, _) = driver.regions_mut();
                        let account = credit::Lane::new(scope.queue).account();
                        while let Some(body) =
                            scope
                                .queue
                                .acknowledge(account, &mut cursor, &mut bytes, native)
                        {
                            writer::release_payload(
                                app.as_mut(),
                                key,
                                body,
                                handler::Disposition::Sent,
                                &scope.writes.headers,
                            );
                        }
                        match advance {
                            reclaim::Advance::Ready if !scope.queue.is_empty() => {
                                transmit::Attempt::Runnable(advance)
                            }
                            _ => transmit::Attempt::Quiescent(advance),
                        }
                    }
                };
                scope
                    .pending
                    .wait_send(scope.source.send_status().is_waiting());
                match done {
                    transmit::Attempt::Runnable(
                        reclaim::Advance::Idle | reclaim::Advance::Ready,
                    ) => Ok(flow::Flow::Deferred),
                    transmit::Attempt::Waiting => {
                        if scope.source.send_status().is_inflight() {
                            Ok(flow::Flow::Inflight)
                        } else {
                            Ok(flow::Flow::Clear)
                        }
                    }
                    transmit::Attempt::Quiescent(
                        reclaim::Advance::Idle | reclaim::Advance::Ready,
                    ) => Ok(flow::Flow::Clear),
                    transmit::Attempt::Invalid(error) => Err(conn::Transmit::Invalid(error)),
                    transmit::Attempt::Rejected(
                        failure,
                        reclaim::Advance::Idle | reclaim::Advance::Ready,
                    ) => Err(conn::Transmit::Rejected(failure)),
                }
            }
        }
    };
    let result = match result {
        Ok(result) => result,
        Err(failure) => {
            let body = scope.state.send.retire(Some(failure), scope.writes);
            writer::release(app.as_mut(), key, body, handler::Disposition::Closed);
            flow::Flow::Clear
        }
    };
    if !matches!(wake, phase::Wake::Maintenance(_))
        && (matches!(result, flow::Flow::Inflight)
            || matches!(scope.queue.pending(), egress::Pending::Present))
    {
        if let Some(timer) = scope.schedule.as_deref_mut() {
            timer.ensure_send(scope.source, driver.driver_ref().clock().now());
        };
    }
    let unheld = match result {
        flow::Flow::Done => {
            if let Some(timer) = scope.schedule.as_deref_mut() {
                timer.cancel_send(scope.source);
            };
            let body = scope.state.send.sent(scope.writes);
            writer::release(app.as_mut(), key, body, handler::Disposition::Sent);
            if A::NOTIFY {
                A::send(app.as_mut(), app_conn, scope, driver);
            }
            None
        }
        flow::Flow::Plain | flow::Flow::Deferred => {
            scope.pending.wake();
            None
        }
        flow::Flow::Inflight => Some(flow::Flow::Inflight),
        _ => None,
    };
    unheld
}
