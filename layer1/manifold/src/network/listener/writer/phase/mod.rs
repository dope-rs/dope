use crate::client::conn::Transmit;
use crate::network::conn::event::ParkError;
use crate::network::conn::setup::Native;
use crate::network::listener::conn::deadline::Kind;
use crate::network::listener::handler::events;
use crate::network::listener::sealed::{release_body, settle};
use crate::{
    app::receive,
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
                types::{self, Access as _},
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
use std::{ops::ControlFlow, pin};

pub(in crate::network::listener) mod wake;

use wake::Wake;

pub(in crate::network::listener) fn disposition<'a, 'w, 'd: 'w, P: listener::Spec<'w, 'd>>(
    (mut resident, recv): listener::Selected<'a, 'w, 'd, P::Id, P::App>,
    cause: event::Disposition,
    call: &mut listener::Dispatch<'_, '_, 'w, 'd, P>,
    egress: &mut listener::Egress<'w, 'd, P::Id, P::App>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> ControlFlow<()> {
    let key = recv.rearm.key();
    let (output, queue) = egress.lanes.bind_mut(key);
    let (source, (app_conn, _)) = resident.get_mut();
    let result = received::<P::Id, P::App>(
        Err(cause),
        call.app.as_mut(),
        app_conn,
        call.writer.scope(source, output, key, queue),
        &egress.flights,
        driver.context(),
    );
    settle::<false, P::Id, P::App>(resident, recv, result, call, output, queue, driver)
}

pub(in crate::network::listener) fn received<'w, 'd: 'w, ID, A>(
    next: Result<receive::Outcome, event::Disposition>,
    mut app: pin::Pin<&mut A>,
    app_conn: &mut A::Conn,
    mut scope: listener::Context<'_, 'w, 'd, ID, A>,
    slots: &storage::Flights<'d, ID, { listener::IOV_CAP }>,
    driver: &mut driver::Local<'d>,
) -> (ControlFlow<bool, Option<flow::Flow>>, bool)
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    use event::{ControlRecv, Disposition, ParkRecv};
    use receive::Outcome;
    use terminal::Receive;

    let (_, (_, fields)) = scope.egress.native.source;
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
            if fields.terminal.has_send() {
                scope.egress.native.pending.wake();
            }
        }
    }

    let (wake, ended) = 'wake: {
        let end = match fields.terminal.finish_recv() {
            Receive::Failed(cause) => {
                fields.engine.close(Cause::Wire);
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
                            fields.close_after(Cause::Handler);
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
                if fields.engine.is_discarded() || !ended && fields.terminal.is_done() {
                    return (ControlFlow::Break(true), false);
                }
                fields.end_discard();
                fields.close_after(Cause::PeerEof);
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
    slots: &storage::Flights<'d, ID, { listener::IOV_CAP }>,
    driver: &mut driver::Local<'d>,
) -> Option<flow::Flow>
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let (native, (_, fields)) = scope.egress.native.source;
    fields.engine.recv.pause();
    if fields.terminal.is_read_done() && fields.engine.recv.has_cancel() {
        recv.rearm.queue();
    } else {
        recv.rearm.remove();
    }
    native.receiver().activate();
    Wake::Io.advance(app, app_conn, scope, slots, driver)
}

pub(in crate::network::listener) fn flush_dirty<'w, 'd: 'w, P: listener::Spec<'w, 'd>>(
    root: pin::Pin<&mut listener::Listener<'_, 'w, 'd, P>>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) {
    let this = root.project();
    let Some(batch) = this.owner.pool.take_pending() else {
        return;
    };
    let (slab, egress, mut call) = listener::Dispatch::parts(this, turn);
    let mut round = pending::Round::<
        P::Id,
        listener::Wire<'w, 'd, P>,
        _,
        listener::Input<'w, 'd, P>,
        (),
        _,
    >::new(batch, call.writer.pending, slab);
    while let Some((mut resident, recv)) = round.next(turn.reborrow().maint()) {
        let key = recv.rearm.key();
        let handle = call.writer.pending.bound(key);
        let (output, queue) = egress.lanes.bind_mut(key);
        let step = 'advance: {
            let (source, (app_conn, _)) = resident.get_mut();
            match source.fields().demand() {
                types::Demand::Discard | types::Demand::Close => {
                    break 'advance ControlFlow::Break(true);
                }
                types::Demand::Barrier => {}
                types::Demand::Terminal => {
                    let scope = call.writer.scope(source, output, key, queue);
                    commit_end::<false, _, _>(call.app.as_mut(), scope, driver.context());
                }
                types::Demand::Continue => {
                    let sending = source.send_status();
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
                    let scope = call.writer.scope(source, output, key, queue);
                    break 'advance ControlFlow::Continue(Wake::Maintenance(flow).advance(
                        call.app.as_mut(),
                        app_conn,
                        scope,
                        &egress.flights,
                        driver.context(),
                    ));
                }
            }
            ControlFlow::Continue(None)
        };
        let _ = settle::<false, P::Id, P::App>(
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
    source: &crate::Control<'_, 'd, ID, impl wire::Spec, impl Native<'d>>,
) {
    if let Some(timer) = schedule.as_deref_mut() {
        timer.cancel(source, Kind::Send);
    }
}

pub(in crate::network::listener) fn commit_end<'scope, 'w, 'd: 'w, const COMPLETED: bool, ID, A>(
    app: pin::Pin<&mut A>,
    mut scope: listener::Context<'scope, 'w, 'd, ID, A>,
    driver: &mut driver::Local<'d>,
) where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let native = &mut scope.egress.native;
    let done = transmit::commit(native.source, native.slots, native.pending, driver);
    let (kind, closed) = match done {
        transmit::Finalize::Armed(()) => {
            if let Some(timer) = scope.schedule.as_deref_mut() {
                timer.ensure_send(native.source, driver.driver_ref());
            }
            return;
        }
        transmit::Finalize::Rejected(failure) => native.state.send.retire(
            Some(conn::Transmit::Send(Transmit::Rejected(failure))),
            scope.egress.writes,
            driver.state_token(),
        ),
        transmit::Finalize::Settled | transmit::Finalize::Abandoned => {
            (handler::Disposition::Closed, None)
        }
    };
    if !COMPLETED {
        cancel_send(&mut scope.schedule, native.source);
    }
    release_body(app, native.source.fields().key, closed, kind);
}

pub(in crate::network::listener) fn is_due<'resident, 'queue, 'w, 'd: 'w, ID, A>(
    resident: &mut listener::Resident<'resident, 'w, 'd, ID, A>,
    recv: &mut listener::Receive<'resident, 'w, 'd, ID, A>,
    call: &listener::Dispatch<'_, '_, 'w, 'd, impl listener::Spec<'w, 'd, Id = ID, App = A>>,
    send: &state::Send<'d, ID, A::Egress, A::EgressTag>,
    queue: listener::Queue<'queue, 'd, ID, A::Egress, A::EgressTag, A::EgressMode>,
    mut observed: Option<flow::Flow>,
) -> bool
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let (source, (app_conn, _)) = resident.get();
    let fields = source.fields();
    let close = match observed {
        Some(flow::Flow::Inflight) if fields.engine.is_closing() => return false,
        Some(flow::Flow::Inflight) => false,
        _ => match fields.close_status() {
            Some((Closing::Immediate, ready)) => return ready,
            Some((Closing::Drain, true)) => {
                observed = None;
                A::close_gate(call.app.as_ref(), app_conn, conn::Ref::new(source))
                    == types::CloseGate::Immediate
            }
            _ => false,
        },
    };
    if close && fields.terminal.is_done() {
        return true;
    }
    let sending = source.send_status();
    let output = match observed {
        Some(flow) => flow,
        None => flow::current(&sending, send, queue.pending()),
    };
    let gated = <A::Input as receive::Policy>::APPLICATION_GATED
        || <A::Input as receive::Policy>::EGRESS_COUPLED;
    let paused = gated
        && A::is_blocked(
            call.app.as_ref(),
            app_conn,
            conn::Ref::new(source),
            if matches!(output, flow::Flow::Clear) {
                egress::Pending::Absent
            } else {
                egress::Pending::Present
            },
        );
    let retry = output.is_runnable(sending.is_waiting());
    let finish = matches!(output, flow::Flow::Clear) && close;
    if paused {
        let (_, (_, fields)) = &mut resident.get_mut().0;
        if fields.engine.recv.pause_app().is_exhausted() {
            recv.rearm.remove();
        }
    } else if gated && !close && (fields.engine.is_app_held() || fields.terminal.is_read_done()) {
        let tail = tail::Store::is_pending(resident);
        let (native, (_, fields)) = &mut resident.get_mut().0;
        let queued = recv.storage.has_queued();
        let closing = fields.engine.lifecycle.is_closing();
        let ended = fields.terminal.is_read_done();
        let next = fields.engine.recv.resume_app(closing || ended);
        let wake = !closing
            && ((queued && (ended || next.is_some() && !fields.engine.recv.is_paused()))
                || tail && next.is_some()
                || fields.terminal.is_pending() && next.is_some());
        if next.is_some_and(Rearm::is_needed) && !queued {
            recv.rearm.queue();
        }
        if wake {
            native.receiver().activate();
        }
    }
    if retry {
        call.writer.pending.bound(recv.rearm.key()).wake();
    }
    finish
}
