use std::pin;

use dope_core::{
    driver::{self, route::{self, Identity}, schedule},
    io::event::net::send::Completion,
};

use crate::{
    app::env,
    network::{
        connection::{
            egress::credit,
            event::SendOutcome,
            pool::{self, recv::input, send::complete_send},
            slot::types,
        },
        listener::{self, conn, handler, writer::{self, phase}},
        wire::send,
    },
};

pub(in crate::network::listener) fn pump_send<'w, 'd: 'w, ID: Identity + 'd, A, E>(
    listener: pin::Pin<&mut listener::Listener<'_, 'w, 'd, ID, A, E>>,
    done: Completion<'d, impl route::Selection>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::Context<'_, 'd>,
) where
    A: handler::Runtime<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    let mut this = listener.project();
    let writer::Owner { pool, deadlines, writes } = this.owner;
    let mut app = this.app;
    let pool::Connections { keys, flights, slab, egress, runtime, pending } = &mut **pool;
    let (token, result) = done.into_parts();
    let key = match keys.parse(token) {
        Ok(parsed) => parsed.connection(),
        Err(_) => return,
    };
    let (mut resident, mut recv) = match slab.try_entry(key) {
        Ok(pair) => pair,
        Err(_) => return,
    };
    let inflight = {
        let connection = &mut **resident.get_mut();
        let Some(active) = connection.control.engine.operations.sending.active.occupied() else {
            return;
        };
        if !active.get().matches(token) {
            return;
        }
        active.take().0.retire()
    };
    let close = {
        let (lane, queue) = egress.lanes.bind_mut(key);
        let (outcome, space, acknowledged) = {
            let connection = &mut **resident.get_mut();
            complete_send(&mut connection.control, flights, lane, inflight, result, driver)
        };
        if let Some((head, mut bytes)) = acknowledged {
            let mut cursor = Some(head);
            let (native, _) = driver.reborrow().into_regions();
            let account = credit::Lane::new(queue).account();
            while let Some(body) =
                queue.acknowledged_front(account, &mut cursor, &mut bytes, native)
            {
                writer::release_payload(
                    app.as_mut(), key, body, handler::Disposition::Sent, &writes.headers,
                );
            }
        }
        pending.bound(key).wait_send(resident.get().send_status().is_waiting());
        <<A::Input as input::Mode<A::Wire>>::Ingress as input::Dispatch<A::Wire>>::release::<ID>(
            space, runtime,
        );
        if space == send::Availability::Released {
            pending.release_send();
        }
        'complete: {
            let unheld = 'observe: {
                'advance: {
                    let types::Connection { control: source, state } = &mut **resident.get_mut();
                    let conn::State { conn: app_state, admission: _, control: state } = state;
                    let mut scope = conn::Ctx {
                        schedule: source.has_owner().then_some(&mut *deadlines),
                        source, state, writes: &mut *writes, slots: flights,
                        pending: pending.bound(key), queue, work: turn.reborrow().app(),
                    };
                    let (disposition, body) = 'retire: {
                        let failure = match outcome {
                            SendOutcome::Pending => return,
                            SendOutcome::Direct { consumed } =>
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
                                },
                            SendOutcome::Queued { .. } | SendOutcome::WriteShutdown => {
                                scope.cancel_send();
                                if <A::Send as handler::send::Policy<'d, ID, A>>::NOTIFY {
                                    <A::Send as handler::send::Policy<'d, ID, A>>::send(app.as_mut(), app_state, scope, driver);
                                }
                                break 'advance;
                            }
                            SendOutcome::Terminal => {
                                scope.cancel_send();
                                phase::commit_end(app.as_mut(), scope, driver);
                                break 'observe None;
                            }
                            SendOutcome::DirectClosed => None,
                            SendOutcome::Rejected { failure } =>
                                Some(conn::Transmit::Rejected(failure)),
                            SendOutcome::Failed { failure } => Some(conn::Transmit::Io(failure)),
                            SendOutcome::Invalid { error } => Some(conn::Transmit::Invalid(error)),
                            SendOutcome::Close =>
                                break 'retire (handler::Disposition::Closed, None),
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
                    if <A::Send as handler::send::Policy<'d, ID, A>>::NOTIFY {
                        <A::Send as handler::send::Policy<'d, ID, A>>::send(app.as_mut(), app_state, scope, driver);
                    }
                    break 'observe None;
                }
                let types::Connection { control: source, state } = &mut **resident.get_mut();
                let conn::State { conn: app_state, admission: _, control: state } = state;
                let scope = conn::Ctx {
                    schedule: source.has_owner().then_some(&mut *deadlines),
                    source, state, writes: &mut *writes, slots: flights,
                    pending: pending.bound(key), queue, work: turn.reborrow().app(),
                };
                phase::advance(
                    app.as_mut(), app_state, scope, lane, &egress.flights, phase::Wake::Io, driver,
                )
            };
            phase::current(
                &mut resident, &mut recv, app.as_ref(), queue, pending.bound(key), unheld,
            )
        }
    };
    if close {
        drop(writer::close(
            resident, recv, writes, app, this.accept.as_mut(), deadlines,
            flights, egress, runtime, pending, turn, driver,
        ));
    }
}
