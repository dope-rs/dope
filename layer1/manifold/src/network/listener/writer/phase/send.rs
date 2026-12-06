use crate::network::conn::egress::metadata::pool::store::index::Index;
use crate::network::conn::slot::types::Readiness;
use crate::network::listener::conn::deadline::Kind;
use crate::network::listener::handler::events;
use crate::network::wire::receive::Policy;
use crate::network::wire::receive::reserve::Kind as _;
use dope_core::dope_sys::io::reactor::event::{Report, kind};
use std::{ops::ControlFlow, pin};

use dope_core::{
    Errno,
    driver::{
        self, life,
        route::{self, Identity},
        schedule,
    },
    io::transfer::Len,
};

use crate::{
    app::env,
    network::{
        conn::{
            egress::credit,
            event::SendOutcome,
            pool::{self, send},
            slot::types,
        },
        listener::{
            self, conn, handler,
            writer::{self, memory, phase},
        },
        wire::{self, send::Availability},
    },
};

pub(in crate::network::listener) fn pump_send<'w, 'd: 'w, ID: Identity + 'd, A, E>(
    listener: pin::Pin<&mut listener::Listener<'_, 'w, 'd, ID, A, E>>,
    token: route::Erased<'d, kind::Send, impl route::Selection>,
    result: Result<Len, Errno>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    let this = listener.project();
    let keys = *this.owner.pool.keys;
    let (slab, egress, mut call) = this.parts(turn);
    let key = match keys.parse(token) {
        Ok(parsed) => parsed.connection(),
        Err(_) => return,
    };
    let (mut resident, mut recv) = match slab.try_entry(key) {
        Ok(pair) => pair,
        Err(_) => return,
    };
    let (output, queue) = egress.lanes.bind_mut(key);
    let close = {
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
            // SAFETY: this resident still owns the exact slot just taken, with
            // no intervening action that can install another native flight.
            unsafe {
                send::raw::complete(
                    control,
                    call.writer.flights,
                    &mut output.send.descriptor,
                    active.retire(),
                    result,
                    driver.context(),
                )
            }
        };
        if matches!(outcome, SendOutcome::Queued)
            && let Some(lease) = output.send.descriptor.take()
        {
            // SAFETY: complete_send validated this lane's terminal native prefix.
            let prefix = unsafe { lease.release() };
            acknowledge(
                call.app.as_mut(),
                key,
                queue,
                prefix,
                &call.writer.writes.headers,
                driver.context(),
            );
        }
        call.writer
            .pending
            .bound(key)
            .wait_send(resident.get().send_status().is_waiting());
        <<A::Wire as wire::Spec>::Receive as Policy<A::Wire>>::Reserve::release::<ID>(
            space,
            call.runtime,
        );
        if space == Availability::Released {
            call.writer.pending.release_send();
        }
        'complete: {
            let observed = 'observe: {
                'advance: {
                    let types::Entry {
                        control: source,
                        state,
                    } = &mut **resident.get_mut();
                    let conn::State {
                        conn: app_conn,
                        admission: _,
                    } = state;
                    let mut scope = call.writer.scope(source, output, key, queue);
                    let (kind, body) = 'retire: {
                        let failure = match outcome {
                            SendOutcome::Pending => return,
                            SendOutcome::Deferred => {
                                scope.pending.wake();
                                return;
                            }
                            SendOutcome::Direct { consumed } => {
                                match scope.state.send.complete(consumed) {
                                    Some(handler::Disposition::Sent) => {
                                        break 'retire (
                                            handler::Disposition::Sent,
                                            scope.state.send.sent(scope.writes),
                                        );
                                    }
                                    Some(handler::Disposition::Closed) => None,
                                    None => {
                                        if let Some(timer) = scope.schedule.as_deref_mut() {
                                            timer.cancel(scope.source, Kind::Send);
                                        };
                                        break 'advance;
                                    }
                                }
                            }
                            SendOutcome::Queued | SendOutcome::WriteShutdown => {
                                if let Some(timer) = scope.schedule.as_deref_mut() {
                                    timer.cancel(scope.source, Kind::Send);
                                };
                                if A::NOTIFY {
                                    events::Wake::Sent.dispatch::<ID, A>(
                                        call.app.as_mut(),
                                        app_conn,
                                        scope,
                                        driver.context(),
                                    );
                                }
                                break 'advance;
                            }
                            SendOutcome::Terminal => {
                                if let Some(timer) = scope.schedule.as_deref_mut() {
                                    timer.cancel(scope.source, Kind::Send);
                                };
                                phase::commit_end(call.app.as_mut(), scope, driver.context());
                                break 'observe None;
                            }
                            SendOutcome::DirectClosed => None,
                            SendOutcome::Rejected { failure } => {
                                Some(conn::Transmit::Rejected(failure))
                            }
                            SendOutcome::Failed { failure } => Some(conn::Transmit::Io(failure)),
                            SendOutcome::Invalid { error } => Some(conn::Transmit::Invalid(error)),
                            SendOutcome::Close => {
                                break 'retire (handler::Disposition::Closed, None);
                            }
                        };
                        (
                            handler::Disposition::Closed,
                            scope.state.send.retire(failure, scope.writes),
                        )
                    };
                    if let Some(schedule) = scope.schedule.as_deref_mut() {
                        schedule.cancel(scope.source, Kind::Send);
                    }
                    writer::release(call.app.as_mut(), key, body, kind);
                    if kind == handler::Disposition::Closed {
                        break 'complete true;
                    }
                    if A::NOTIFY {
                        events::Wake::Sent.dispatch::<ID, A>(
                            call.app.as_mut(),
                            app_conn,
                            scope,
                            driver.context(),
                        );
                    }
                    break 'observe None;
                }
                let types::Entry {
                    control: source,
                    state,
                } = &mut **resident.get_mut();
                let conn::State {
                    conn: app_conn,
                    admission: _,
                } = state;
                let scope = call.writer.scope(source, output, key, queue);
                phase::Wake::Io.advance(
                    call.app.as_mut(),
                    app_conn,
                    scope,
                    &egress.flights,
                    driver.context(),
                )
            };
            phase::current(
                &mut resident,
                &mut recv,
                call.app.as_ref(),
                &output.send,
                queue,
                call.writer.pending.bound(key),
                observed,
            ) == Readiness::Due
        }
    };
    if close {
        let _ = writer::finish::<false, ID, A>(
            resident,
            recv,
            (ControlFlow::Break(true), false),
            &mut call,
            output,
            queue,
            driver,
        );
    }
}

pub(super) fn acknowledge<'w, 'd: 'w, ID, A>(
    mut app: pin::Pin<&mut A>,
    key: pool::Key<'d, ID>,
    queue: listener::Queue<'_, 'd, A::Egress, A::EgressTag, A::EgressMode>,
    (head, mut bytes): (Index<'d>, Len),
    headers: &listener::raw::Gate<'d, memory::Header, ID>,
    driver: &mut driver::Local<'d>,
) where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let mut cursor = Some(head);
    let (native, _) = driver.regions_mut();
    let account = credit::Lane::new(queue).account();
    while let Some(body) = queue.acknowledge(account, &mut cursor, &mut bytes, native) {
        writer::release_payload(app.as_mut(), key, body, handler::Disposition::Sent, headers);
    }
}
