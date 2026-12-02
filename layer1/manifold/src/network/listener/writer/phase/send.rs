use crate::network::wire::receive::reserve::Kind as _;
use std::pin;

use dope_core::{
    driver::{
        self,
        route::{self, Identity},
        schedule,
    },
    io::event::net::send::Completion,
};

use crate::{
    app::env,
    network::{
        connection::{
            egress::credit,
            event::SendOutcome,
            pool::{self, send::raw},
            slot::types,
        },
        listener::{
            self, conn, handler,
            writer::{self, phase},
        },
        wire::send,
    },
};

pub(in crate::network::listener) fn pump_send<'w, 'd: 'w, ID: Identity + 'd, A, E>(
    listener: pin::Pin<&mut listener::Listener<'_, 'w, 'd, ID, A, E>>,
    done: Completion<'d, impl route::Selection>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) where
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    let mut this = listener.project();
    let writer::Owner {
        pool,
        deadlines,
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
    let (token, result) = done.into_parts();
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
            let connection = &mut **resident.get_mut();
            let control = &mut connection.control;
            let Some(active) = control.engine.operations.sending.active.occupied() else {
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
                raw::complete_send(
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
            while let Some(body) =
                queue.acknowledged_front(account, &mut cursor, &mut bytes, native)
            {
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
        crate::network::wire::receive::Reserve::<A::Wire>::release::<ID>(space, runtime);
        if space == send::Availability::Released {
            pending.release_send();
        }
        'complete: {
            let unheld = 'observe: {
                'advance: {
                    let types::Connection {
                        control: source,
                        state,
                    } = &mut **resident.get_mut();
                    let conn::State {
                        conn: app_state,
                        admission: _,
                    } = state;
                    let mut scope = conn::Ctx {
                        schedule: source.has_owner().then_some(&mut *deadlines),
                        source,
                        state: &mut *output,
                        writes: &mut *writes,
                        slots: flights,
                        pending: pending.bound(key),
                        queue,
                        work: turn.reborrow().app(),
                    };
                    let (disposition, body) = 'retire: {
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
                                        scope.cancel_send();
                                        break 'advance;
                                    }
                                }
                            }
                            SendOutcome::Queued | SendOutcome::WriteShutdown => {
                                scope.cancel_send();
                                if A::NOTIFY || A::DRAIN_NOTIFY {
                                    handler::send::notify(
                                        app.as_mut(),
                                        app_state,
                                        scope,
                                        driver.context(),
                                    );
                                }
                                break 'advance;
                            }
                            SendOutcome::Terminal => {
                                scope.cancel_send();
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
                    writer::release(app.as_mut(), key, body, disposition);
                    if disposition == handler::Disposition::Closed {
                        break 'complete true;
                    }
                    if A::NOTIFY || A::DRAIN_NOTIFY {
                        handler::send::notify(app.as_mut(), app_state, scope, driver.context());
                    }
                    break 'observe None;
                }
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
                    pending: pending.bound(key),
                    queue,
                    work: turn.reborrow().app(),
                };
                phase::advance(
                    app.as_mut(),
                    app_state,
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
            turn,
            driver,
        );
    }
}
