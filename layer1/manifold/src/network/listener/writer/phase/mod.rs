use crate::client::conn::Transmit;
use crate::network::conn::event::ParkError;
use crate::network::conn::setup::Native;
use crate::network::listener::conn::deadline::Kind;
use crate::network::listener::handler::events;
use crate::{
    app::{env, receive},
    network::{
        conn::{
            Cause, Rearm,
            egress::{self, storage},
            event,
            pool::{
                pending,
                recv::storage::{queue::Ops as _, tail},
            },
            slot::{
                transmit::{self, outcome::Retention},
                types,
            },
            state::Closing,
        },
        listener::{
            self, conn,
            handler::{self, failures},
            writer::{flow, state, timers},
        },
        wire::{self, terminal},
    },
};
use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::driver::receive::Target as _;
use dope_core::driver::{self, life, route::Identity, schedule};
use o3::depot::arena::pool::recycle;
use std::{ops::ControlFlow, pin};

pub(in crate::network::listener) mod wake;

use wake::Wake;

pub(in crate::network::listener) fn received<'w, 'd: 'w, ID, A>(
    next: Result<receive::Outcome, event::Disposition>,
    mut app: pin::Pin<&mut A>,
    app_conn: &mut A::Conn,
    mut scope: listener::Context<'_, 'w, 'd, ID, A>,
    slots: &recycle::Store<storage::Entry<'d, { listener::IOV_CAP }>>,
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
            scope
                .egress
                .native
                .state
                .fail(conn::Failure::Receive(*error));
            return (ControlFlow::Break(true), false);
        }
        Err(Disposition::Control(ControlRecv::Credit(cause))) => {
            scope
                .egress
                .native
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
            if scope.egress.native.source.terminal.has_send() {
                scope.egress.native.pending.wake();
            }
        }
    }

    let (wake, ended) = 'wake: {
        let end = match scope.egress.native.source.terminal.finish_recv() {
            Receive::Failed(cause) => {
                scope.egress.native.source.io().close(Cause::Wire);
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
                            scope.egress.native.source.close_after(Cause::Handler);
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
                if scope.egress.native.source.io().is_discarded()
                    || !ended && scope.egress.native.source.terminal.is_done()
                {
                    return (ControlFlow::Break(true), false);
                }
                scope.egress.native.source.end_discard();
                scope.egress.native.source.close_after(Cause::PeerEof);
                events::Wake::Eof(end).dispatch::<ID, A>(
                    app.as_mut(),
                    app_conn,
                    scope.reborrow(),
                    driver,
                );
                break 'wake (Wake::Io, ended);
            }
        };
        scope.egress.native.source.discard(failure.cause());
        scope.egress.native.state.fail(failure);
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
    scope: listener::Context<'_, 'w, 'd, ID, A>,
    recv: &mut listener::Receive<'_, 'w, 'd, ID, A>,
    slots: &recycle::Store<storage::Entry<'d, { listener::IOV_CAP }>>,
    driver: &mut driver::Local<'d>,
) -> Option<flow::Flow>
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    scope.egress.native.source.engine.recv.pause();
    if scope.egress.native.source.terminal.is_read_done()
        && scope.egress.native.source.engine.recv.has_cancel()
    {
        recv.rearm.queue();
    } else {
        recv.rearm.remove();
    }
    scope.egress.native.source.engine.receiver().activate();
    Wake::Io.advance(app, app_conn, scope, slots, driver)
}

pub(in crate::network::listener) fn flush_dirty<'w, 'd: 'w, ID: Identity + 'd, A, E>(
    root: pin::Pin<&mut listener::Listener<'_, 'w, 'd, ID, A, E>>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
    A::Peer: handler::For<listener::Socket<E>>,
{
    let this = root.project();
    let keys = this.owner.pool.keys;
    let (slab, egress, mut call) = listener::Dispatch::parts(this, turn);
    let Some(mut round) = pending::Round::<ID, A::Wire, _, A::Input, (), _>::new(
        call.writer.pending,
        slab,
        keys,
        call.runtime,
    ) else {
        return;
    };
    while let Some((mut resident, recv)) = round.next(turn.reborrow().maint()) {
        let key = recv.rearm.key();
        let handle = call.writer.pending.bound(key);
        let (output, queue) = egress.lanes.bind_mut(key);
        let step = 'advance: {
            let conn = &**resident.get();
            match conn.demand() {
                types::Demand::Discard | types::Demand::Close => {
                    break 'advance ControlFlow::Break(true);
                }
                types::Demand::Barrier => {}
                types::Demand::Terminal => {
                    let source = &mut resident.get_mut().control;
                    let scope = call.writer.scope(source, output, key, queue);
                    commit_end(call.app.as_mut(), scope, driver.context());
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
                            break 'advance ControlFlow::Continue(Some(flow));
                        }
                        flow
                    };
                    let types::Entry {
                        control: source,
                        state,
                    } = &mut **resident.get_mut();
                    let scope = call.writer.scope(source, output, key, queue);
                    break 'advance ControlFlow::Continue(Wake::Maintenance(flow).advance(
                        call.app.as_mut(),
                        &mut state.conn,
                        scope,
                        &egress.flights,
                        driver.context(),
                    ));
                }
            }
            ControlFlow::Continue(None)
        };
        let _ = listener::raw::settle::<false, ID, A>(
            resident,
            recv,
            (step, false),
            &mut call,
            output,
            queue,
            driver,
        );
    }
}

pub(in crate::network::listener) fn cancel_send<'d, ID: Identity>(
    schedule: &mut Option<&mut timers::Schedule<'d, ID>>,
    source: &types::Control<'_, 'd, ID, impl wire::Spec, impl Native<'d>>,
) {
    if let Some(timer) = schedule.as_deref_mut() {
        timer.cancel(source, Kind::Send);
    }
}

pub(in crate::network::listener) fn commit_end<'scope, 'w, 'd: 'w, ID, A>(
    app: pin::Pin<&mut A>,
    mut scope: listener::Context<'scope, 'w, 'd, ID, A>,
    driver: &mut driver::Local<'d>,
) where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let key = scope.egress.native.source.key();
    let finish = transmit::finish(
        scope.egress.native.source,
        scope.egress.native.slots,
        driver,
    );
    scope
        .egress
        .native
        .pending
        .wait_send::<A::Wire>(scope.egress.native.source.send_status().is_waiting());
    let (kind, closed) = match finish {
        transmit::Finalize::Armed(()) => {
            if let Some(timer) = scope.schedule.as_deref_mut() {
                timer.ensure_send(scope.egress.native.source, driver.driver_ref());
            }
            return;
        }
        transmit::Finalize::Rejected(failure) => scope.egress.native.state.send.retire(
            Some(conn::Transmit::Send(Transmit::Rejected(failure))),
            scope.egress.writes,
        ),
        transmit::Finalize::Settled | transmit::Finalize::Abandoned => {
            (handler::Disposition::Closed, None)
        }
    };
    cancel_send(&mut scope.schedule, scope.egress.native.source);
    listener::raw::release_body(app, key, closed, kind);
}

pub(in crate::network::listener) fn is_due<'resident, 'queue, 'w, 'd: 'w, ID, A>(
    resident: &mut listener::Resident<'resident, 'w, 'd, ID, A>,
    recv: &mut listener::Receive<'resident, 'w, 'd, ID, A>,
    call: &listener::Dispatch<'_, '_, 'w, 'd, ID, A, impl listener::Capture>,
    send: &state::Send<'d, A::Egress, A::EgressTag>,
    queue: listener::Queue<'queue, 'd, A::Egress, A::EgressTag, A::EgressMode>,
    mut observed: Option<flow::Flow>,
) -> bool
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let conn = &**resident.get();
    let close = match observed {
        Some(flow::Flow::Inflight) if conn.io().is_closing() => return false,
        Some(flow::Flow::Inflight) => false,
        _ => match conn.close_status() {
            Some((Closing::Immediate, ready)) => return ready,
            Some((Closing::Drain, true)) => {
                observed = None;
                A::close_gate(
                    call.app.as_ref(),
                    &conn.state.conn,
                    conn::Ref::new(&conn.control),
                ) == types::CloseGate::Immediate
            }
            _ => false,
        },
    };
    if close && conn.terminal.is_done() {
        return true;
    }
    let sending = conn.send_status();
    let output = match observed {
        Some(flow) => flow,
        None => flow::current(&sending, send, queue.pending()),
    };
    let gated = <A::Input as receive::Policy>::APPLICATION_GATED
        || <A::Input as receive::Policy>::EGRESS_COUPLED;
    let paused = gated
        && A::is_blocked(
            call.app.as_ref(),
            &conn.state.conn,
            conn::Ref::new(&conn.control),
            if matches!(output, flow::Flow::Clear) {
                egress::Pending::Absent
            } else {
                egress::Pending::Present
            },
        );
    let retry = output.is_runnable(sending.is_waiting());
    let finish = matches!(output, flow::Flow::Clear) && close;
    if paused {
        let conn = &mut **resident.get_mut();
        if conn.control.engine.recv.pause_app().is_exhausted() {
            recv.rearm.remove();
        }
    } else if gated && !close && (conn.io().is_app_held() || conn.terminal.is_read_done()) {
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
        let ready = wake.then(|| conn.engine.receiver());
        if next.is_some_and(Rearm::is_needed) && !queued {
            recv.rearm.queue();
        }
        if let Some(ready) = ready {
            ready.activate();
        }
    }
    if retry {
        call.writer.pending.bound(recv.rearm.key()).wake();
    }
    finish
}
