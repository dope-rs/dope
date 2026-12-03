use crate::network::conn::slot::types::Readiness;
use crate::network::wire::receive::reserve::Kind as _;
use dope_core::dope_sys::io::reactor::event::{Report, kind};
use std::{ops::ControlFlow, pin};

use dope_core::{
    Errno,
    driver::{
        life,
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
            writer::{self, phase},
        },
        wire::{receive, send::Availability},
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
    let mut this = listener.project();
    let listener::Owner {
        pool,
        deadlines: timers,
        writes,
    } = this.owner;
    let mut app = this.app;
    let pool::Connections {
        keys,
        flights,
        slab,
        egress,
        runtime,
        pending,
    } = &mut **pool;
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
                    flights,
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
            let (head, mut bytes) = unsafe { lease.release() };
            let mut cursor = Some(head);
            let (native, _) = driver.context().regions_mut();
            let account = credit::Lane::new(queue).account();
            while let Some(body) = queue.acknowledge(account, &mut cursor, &mut bytes, native) {
                writer::release_payload(
                    app.as_mut(),
                    key,
                    body,
                    handler::Disposition::Sent,
                    &writes.headers,
                );
            }
        }
        pending
            .bound(key)
            .wait_send(resident.get().send_status().is_waiting());
        receive::Reserve::<A::Wire>::release::<ID>(space, runtime);
        if space == Availability::Released {
            pending.release_send();
        }
        'complete: {
            let unheld = 'observe: {
                'advance: {
                    let types::Entry {
                        control: source,
                        state,
                    } = &mut **resident.get_mut();
                    let conn::State {
                        conn: app_conn,
                        admission: _,
                    } = state;
                    let mut scope = conn::Ctx {
                        schedule: source.io().has_owner().then_some(&mut *timers),
                        source,
                        state: &mut *output,
                        writes: &mut *writes,
                        slots: flights,
                        pending: pending.bound(key),
                        queue,
                        work: turn.reborrow().app(),
                    };
                    let (kind, body) = 'retire: {
                        let failure = match outcome {
                            SendOutcome::Pending => return,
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
                                            timer.cancel_send(scope.source);
                                        };
                                        break 'advance;
                                    }
                                }
                            }
                            SendOutcome::Queued | SendOutcome::WriteShutdown => {
                                if let Some(timer) = scope.schedule.as_deref_mut() {
                                    timer.cancel_send(scope.source);
                                };
                                if A::NOTIFY {
                                    A::send(app.as_mut(), app_conn, scope, driver.context());
                                }
                                break 'advance;
                            }
                            SendOutcome::Terminal => {
                                if let Some(timer) = scope.schedule.as_deref_mut() {
                                    timer.cancel_send(scope.source);
                                };
                                phase::commit_end(app.as_mut(), scope, driver.context());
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
                        schedule.cancel_send(scope.source);
                    }
                    writer::release(app.as_mut(), key, body, kind);
                    if kind == handler::Disposition::Closed {
                        break 'complete true;
                    }
                    if A::NOTIFY {
                        A::send(app.as_mut(), app_conn, scope, driver.context());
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
                let scope = conn::Ctx {
                    schedule: source.io().has_owner().then_some(&mut *timers),
                    source,
                    state: &mut *output,
                    writes: &mut *writes,
                    slots: flights,
                    pending: pending.bound(key),
                    queue,
                    work: turn.reborrow().app(),
                };
                phase::advance(
                    app.as_mut(),
                    app_conn,
                    scope,
                    &egress.flights,
                    phase::Wake::Io,
                    driver.context(),
                )
            };
            phase::current(
                &mut resident,
                &mut recv,
                app.as_ref(),
                &output.send,
                queue,
                pending.bound(key),
                unheld,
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
            turn,
            driver,
        );
    }
}
