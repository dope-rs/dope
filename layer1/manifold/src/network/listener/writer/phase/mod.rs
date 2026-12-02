use crate::network::connection::event::ParkError;
use crate::{
    app::{env, receive},
    network::{
        connection::{
            duplex,
            egress::{self, credit},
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
            writer::{self, flow, phase, state},
        },
        wire::send::reclaim,
    },
};
use dope_core::driver::{self, route::Identity, schedule};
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
    app_state: &mut A::Conn,
    mut scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
    descriptors: &recycle::Store<egress::flight::Entry<{ listener::IOV_CAP }>>,
    driver: &mut driver::Local<'d>,
) -> (ControlFlow<bool, Option<flow::Flow>>, bool)
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    use crate::app::receive::Outcome;
    use crate::network::wire::terminal::Receive;

    let mut after_eof = false;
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
                                if scope.source.is_discarded() || scope.source.terminal.is_done() {
                                    break 'apply ControlFlow::Break(true);
                                }
                                scope.source.end_discard();
                                scope.close_after();
                                A::eof(
                                    app.as_mut(),
                                    app_state,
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
                                    A::discarded(app.as_mut(), app_state, scope.reborrow(), driver);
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
                if scope.source.is_discarded() {
                    break 'apply ControlFlow::Break(true);
                }
                scope.source.end_discard();
                scope.close_after();
                A::eof(app.as_mut(), app_state, scope.reborrow(), end, driver);
                after_eof = true;
                Some(phase::Wake::Io)
            };
            break 'apply ControlFlow::Continue(wake);
        };
        <A::WireFailure as failures::Policy<'w, 'd, A, ID>>::wire_failed(
            app.as_mut(),
            app_state,
            scope.reborrow(),
            cause,
        );
        break 'apply ControlFlow::Break(true);
    };
    let step = match step {
        ControlFlow::Break(close) => ControlFlow::Break(close),
        ControlFlow::Continue(wake) => ControlFlow::Continue(match wake {
            Some(wake) => advance(app, app_state, scope, descriptors, wake, driver),
            None => None,
        }),
    };
    (step, after_eof)
}

pub(in crate::network::listener) fn pending<'w, 'd: 'w, ID, A>(
    app: pin::Pin<&mut A>,
    app_state: &mut A::Conn,
    scope: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
    recv: &mut writer::Receive<'_, 'w, 'd, ID, A>,
    descriptors: &recycle::Store<egress::flight::Entry<{ listener::IOV_CAP }>>,
    driver: &mut driver::Local<'d>,
) -> Option<flow::Flow>
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    scope.source.engine.operations.recv.pause();
    if scope.source.terminal.is_read_done() && scope.source.engine.operations.recv.has_cancel() {
        recv.rearm.queue();
    } else {
        recv.rearm.remove();
    }
    scope.source.io().ready_handle().activate();
    advance(app, app_state, scope, descriptors, Wake::Io, driver)
}

pub(in crate::network::listener) fn flush_dirty<'w, 'd: 'w, ID: Identity + 'd, A, E>(
    root: pin::Pin<&mut listener::Listener<'_, 'w, 'd, ID, A, E>>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) where
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    let mut this = root.project();
    let writer::Owner {
        pool,
        deadlines,
        writes,
    } = this.owner;
    let Some((mut round, flights, egress, runtime, pending)) = pool.ready_round() else {
        return;
    };
    while let Some((mut resident, mut recv)) = round.next(turn.reborrow().maint()) {
        let mut app = this.app.as_mut();
        let key = recv.rearm.key();
        let handle = pending.bound(key);
        let (output, queue) = egress.lanes.bind_mut(key);
        let close = {
            'observe: {
                let connection = &**resident.get();
                match connection.demand() {
                    types::Demand::Discard | types::Demand::Close => break 'observe true,
                    types::Demand::Barrier => {}
                    types::Demand::Terminal => {
                        let types::Connection {
                            control: source,
                            state,
                        } = &mut **resident.get_mut();
                        let conn::State {
                            conn: _,
                            admission: _,
                        } = state;
                        let scope = conn::Ctx {
                            schedule: source.has_owner().then_some(&mut *deadlines),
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
                        let sending = connection.send_status();
                        let unheld = flow::unheld(&sending, &output.send, queue.pending());
                        let flow = unheld.observe(&sending);
                        let flow = if handle.has_capacity() {
                            flow.retry()
                        } else {
                            let waiting = sending.is_waiting();
                            if !(waiting && sending.retention() == Retention::Held)
                                && !flow.runnable(waiting)
                            {
                                break 'observe current(
                                    &mut resident,
                                    &mut recv,
                                    app.as_ref(),
                                    &output.send,
                                    queue,
                                    handle,
                                    Some(unheld),
                                );
                            }
                            flow
                        };
                        let types::Connection {
                            control: source,
                            state,
                        } = &mut **resident.get_mut();
                        let conn::State {
                            conn: app_state,
                            admission: _,
                        } = state;
                        let scope = conn::Ctx {
                            schedule: source.has_owner().then_some(&mut *deadlines),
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
                            app_state,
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
                        );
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
                )
            }
        };
        if close {
            writer::finish::<false, ID, A>(
                resident,
                recv,
                std::ops::ControlFlow::Break(true),
                false,
                app,
                this.accept.as_mut(),
                deadlines,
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
        transmit::Finalize::Armed(()) => scope.ensure_send(driver.driver_ref().clock().now()),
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
        transmit::Finalize::Settled | transmit::Finalize::Abandoned => scope.cancel_send(),
    }
}

pub(in crate::network::listener) fn current<'resident, 'queue, 'w, 'd: 'w, ID, A>(
    resident: &mut writer::Resident<'resident, 'w, 'd, ID, A>,
    recv: &mut writer::Receive<'resident, 'w, 'd, ID, A>,
    app: pin::Pin<&A>,
    send: &state::Send<'d, A::Egress, A::EgressTag>,
    queue: conn::Queue<'queue, 'd, A::Egress, A::EgressTag, A::EgressMode>,
    pending: pending::Handle<'_, 'd, ID>,
    unheld: Option<flow::Flow>,
) -> bool
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let close = 'current: {
        let connection = &**resident.get();
        let gate = A::close_gate(
            app.as_ref(),
            &connection.state.conn,
            conn::Ref::new(&connection.control),
        );
        let gated = <A::Input as receive::Policy>::APPLICATION_GATED
            || <A::Input as receive::Policy>::EGRESS_COUPLED;
        let enabled = gated && A::is_gated(&connection.state.conn);
        let paused = enabled
            && <A::Input as receive::Policy>::APPLICATION_GATED
            && A::is_blocked(
                app.as_ref(),
                &connection.state.conn,
                conn::Ref::new(&connection.control),
            );
        let close = match unheld {
            Some(flow::Flow::Inflight) => Readiness::Waiting,
            _ => connection.close_due(gate),
        };
        if connection.is_closing() || close == Readiness::Due && connection.terminal.is_done() {
            break 'current close == Readiness::Due;
        }
        let sending = connection.send_status();
        let base = match unheld {
            Some(flow) => flow,
            None => flow::unheld(&sending, send, queue.pending()),
        };
        let output = base.observe(&sending);
        let held = enabled
            && <A::Input as receive::Policy>::EGRESS_COUPLED
            && !matches!(output, flow::Flow::Clear)
            && !A::can_receive(
                app.as_ref(),
                &connection.state.conn,
                conn::Ref::new(&connection.control),
            );
        let retry = output.runnable(sending.is_waiting());
        let finish = matches!(output, flow::Flow::Clear) && close == Readiness::Due;
        if paused || held {
            let connection = &mut **resident.get_mut();
            if connection
                .control
                .engine
                .operations
                .recv
                .pause_app()
                .is_exhausted()
            {
                recv.rearm.remove();
            }
        } else if gated
            && close == Readiness::Waiting
            && (connection.is_app_held() || connection.terminal.is_read_done())
        {
            let tail = tail::Store::pending(resident);
            let connection = &mut **resident.get_mut();
            let queued = recv.storage.has_queued();
            let closing = connection.control.engine.operations.lifecycle.is_closing();
            let ended = connection.terminal.is_read_done();
            let next = connection
                .control
                .engine
                .operations
                .recv
                .resume_app(closing || ended);
            let wake = !closing
                && ((queued
                    && (ended
                        || next.is_some()
                            && !connection.control.engine.operations.recv.is_paused()))
                    || tail && next.is_some()
                    || connection.terminal.is_pending() && next.is_some());
            let ready = wake.then(|| connection.io().ready_handle());
            if next.is_some_and(duplex::Rearm::is_needed) && !queued {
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
    app_state: &mut A::Conn,
    mut scope: conn::Ctx<'scope, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
    descriptors: &recycle::Store<egress::flight::Entry<{ listener::IOV_CAP }>>,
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
                scope.ensure_send(driver.driver_ref().clock().now());
                flow
            }
            phase::Wake::Io | phase::Wake::Progress => {
                if matches!(wake, phase::Wake::Progress) {
                    scope.progress(driver.driver_ref().clock().now());
                }
                if scope.source.is_closing() {
                    break 'send Ok(flow::Flow::Clear);
                }
                scope.flow(scope.queue.pending()).retry()
            }
        };
        match flow {
            flow::Flow::Inflight => Ok(flow::Flow::Inflight),
            flow::Flow::Done => Ok(flow::Flow::Done),
            flow::Flow::Plain => match writer::memory::access::advance_send(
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
                | outcome::Progress::Rejected(_) => Ok(scope.flow(scope.queue.pending())),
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
                    | outcome::Progress::Discarded => Ok(scope.flow(scope.queue.pending())),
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
                    descriptors,
                    scope.slots,
                    driver,
                ) {
                    std::ops::ControlFlow::Break(done) => done,
                    std::ops::ControlFlow::Continue((advance, head, mut bytes)) => {
                        let mut cursor = Some(head);
                        let (native, _) = driver.regions_mut();
                        let account = credit::Lane::new(scope.queue).account();
                        while let Some(body) =
                            scope
                                .queue
                                .acknowledged_front(account, &mut cursor, &mut bytes, native)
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
        scope.ensure_send(driver.driver_ref().clock().now());
    }
    let unheld = match result {
        flow::Flow::Done => {
            scope.cancel_send();
            let body = scope.state.send.sent(scope.writes);
            writer::release(app.as_mut(), key, body, handler::Disposition::Sent);
            if A::NOTIFY || A::DRAIN_NOTIFY {
                handler::send::notify(app.as_mut(), app_state, scope, driver);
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
