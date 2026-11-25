use std::{mem::MaybeUninit, task::Poll};

use dope_core::driver::{
    self, result, retained::flight, receive::credit as recv_credit, route::Identity, schedule,
};
use crate::network::{connection::event, wire};
use o3::mem::slot;

use crate::{
    app::env,
    client::{
        self, app, attempt,
        close::{Directive, Reason},
        conn::{
            self, claim, closing, drain, state,
            engine::{self, liveness, ops::fail},
        },
        deadline, side, side::mode::Mode,
    },
    network::connection::{
        duplex::{self, state::Ownership},
        egress::{self, credit, reserve::demand},
        pool::{
            change::{close, raw},
            pending,
            recv::{input, storage::{queue::Ops as _, tail}},
        },
        setup,
        slot::transmit,
    },
    timing,
};

pub(super) enum Outcome<R> {
    Retired(Directive),
    Pending(R),
    Obsolete(R),
}

pub(in crate::client::conn::engine) fn fail<'a, 'w, 'd: 'w, ID, A, S, E, X>(
    context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
    mut resident: engine::Resident<'a, 'w, 'd, ID, A>,
    recv: engine::Receive<'a, 'd, ID, A>,
    owner: attempt::Id<'d, ID>,
    cause: event::ConnectError,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd, ID, A::Send, (), { client::IOV_CAP }, demand::Fallible,
    >,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::Context<'_, 'd>,
)
where
    ID: Identity + 'd,
    A: app::Lifecycle<'w, 'd, ID>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    <A::Failure as fail::Fail<'d, ID, A, S, E::Transport>>::fail(
        context.controller, context.app, owner, cause, driver,
    );
    let key = recv.rearm.key();
    let connection = &mut **resident.get_mut();
    let drain = match connection.state.closing.cut(Directive::cut_retry(Reason::Transport)) {
        closing::CutState::Issued(claim, urgency) => {
            let drain = drain::Drain::new(conn::Id::from_key(key), claim);
            if matches!(urgency, claim::Urgency::Immediate) {
                connection.discard();
            }
            drain
        }
        closing::CutState::Owned(urgency) => {
            if matches!(urgency, claim::Urgency::Immediate) {
                connection.discard();
            }
            return;
        }
    };
    context.liveness.clear(&connection.control, context.target);
    drop(drain_close(
        context, resident, recv, drain, flights, egress, runtime, pending, turn, driver,
    ));
}


pub(super) fn drain_close<'a, 'w, 'd: 'w, ID, A, S, E, X>(
    context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
    mut resident: engine::Resident<'a, 'w, 'd, ID, A>,
    mut recv: engine::Receive<'a, 'd, ID, A>,
    drain: drain::Drain<'d, ID>,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd, ID, A::Send, (), { client::IOV_CAP }, demand::Fallible,
    >,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::Context<'_, 'd>,
) -> Outcome<(engine::Resident<'a, 'w, 'd, ID, A>, engine::Receive<'a, 'd, ID, A>)>
where
    ID: Identity + 'd,
    A: app::Lifecycle<'w, 'd, ID>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    let key = drain.key();
    let (lane, queue) = egress.lanes.bind_mut(key);
    queue.cancel_wait(driver.region_token());
    let retry = 'close: {
        match close::prepare::<ID, A::Wire, _, A::Input>(
            &mut resident, &mut recv, runtime, pending, driver,
        ) {
            Ok(Poll::Pending) => {
                return match drain.release(&mut **resident.get_mut()) {
                    drain::Restore::Current(_) => {
                        Outcome::Pending((resident, recv))
                    }
                    drain::Restore::Stale => {
                        Outcome::Obsolete((resident, recv))
                    }
                };
            }
            Ok(Poll::Ready(())) => {}
            Err(error) => {
                let connection = &mut **resident.get_mut();
                match state::Io::new(connection) {
                    state::Io::Attached(conn) => {
                        context.app.io_fail::<side::Primary<'d, ID>>(
                            conn, queue, error, driver,
                        );
                    }
                    state::Io::Opening(owner) => {
                        <A::Failure as fail::Fail<'d, ID, A, S, E::Transport>>::fail(
                            context.controller, context.app, owner.attempt(),
                            event::ConnectError::Receive(error), driver,
                        );
                    }
                }
                crate::client::conn::closing::Closing::apply(&mut connection.state.closing.state, Directive::reconnect(Reason::Transport));
                break 'close Some(connection.io().wake_target());
            }
        }
        let connection = &mut **resident.get_mut();
        match connection.control.engine.operations.lifecycle.close.owner {
            Ownership::Held => {
                let Some(wire) = connection.state.closing.authorize() else {
                    if !connection.send_status().is_waiting() {
                        pending.bound(key).wait_send(false);
                    }
                    close::release_send::<ID, A::Wire>(pending, runtime);
                    drop(drain);
                    return Outcome::Obsolete((resident, recv));
                };
                if connection.state.is_attached()
                    && matches!(wire, claim::Transport::Preserved)
                    && !connection.control.terminal.is_done()
                {
                    context.liveness.ensure_after(
                        &connection.control, context.target, deadline::Fixed::Send,
                        driver.driver_ref().clock().now(),
                        <E::Timing as timing::Policy>::SEND_DEADLINE,
                    );
                    match transmit::seal(&mut connection.control, flights, driver) {
                        transmit::Finalize::Armed(()) => {
                            let waiting = connection.send_status().is_waiting();
                            pending.bound(key).wait_send(waiting);
                            close::release_send::<ID, A::Wire>(pending, runtime);
                            if !waiting {
                                connection.io().wake_target().wake();
                            }
                            return match drain.release(connection) {
                                drain::Restore::Current(_) => {
                                    Outcome::Pending((resident, recv))
                                }
                                drain::Restore::Stale => {
                                    Outcome::Obsolete((resident, recv))
                                }
                            };
                        }
                        transmit::Finalize::Rejected(failure) => match failure.into_error().cause() {
                            result::SubmitCause::Full => {
                                break 'close Some(connection.io().wake_target());
                            }
                            result::SubmitCause::IdentityExhausted => {
                                connection.state.fail(conn::Transmit::Rejected(failure));
                                let error = context.controller.rejected(
                                    connection.state.owner.attempt(), failure.into_error(),
                                );
                                crate::client::conn::closing::Closing::apply(&mut connection.state.closing.state, Directive::from_submit(error));
                                connection.discard();
                            }
                        },
                        transmit::Finalize::Settled | transmit::Finalize::Abandoned => {}
                    }
                }
                if connection.control.terminal.is_pending() {
                    break 'close None;
                }
                context.liveness.clear(&connection.control, context.target);
                connection.control.engine.operations.lifecycle.close.owner.release();
            }
            Ownership::Released => {}
            Ownership::Claimed => {
                if !connection.send_status().is_waiting() {
                    pending.bound(key).wait_send(false);
                }
                close::release_send::<ID, A::Wire>(pending, runtime);
                drop(drain);
                return Outcome::Obsolete((resident, recv));
            }
        }
        queue.cancel_wait(driver.region_token());
        if lane.is_some() {
            break 'close None;
        }
        if let Some(index) = queue.state().links.head() {
            let Some(_permit) = turn.reborrow().maint().permit() else {
                break 'close Some(connection.io().wake_target());
            };
            let node = queue.pool.store.node(index);
            let (native, app_token) = driver.reborrow().into_regions();
            let (_, body) = unsafe {
                node.retire(queue, credit::Lane::new(queue).account(), index, native)
            };
            if !connection.send_status().is_waiting() {
                pending.bound(key).wait_send(false);
            }
            close::release_send::<ID, A::Wire>(pending, runtime);
            let mut body = std::mem::ManuallyDrop::new(body);
            let (payload, _) = body.get_mut();
            let backing = unsafe {
                &mut *std::ptr::from_mut(payload).cast::<MaybeUninit<A::Send>>()
            };
            let payload = unsafe { slot::Vacant::new(backing).assume_init() };
            context.app.cancel(payload, app_token);
            connection.io().wake_target().wake();
            return match drain.release(connection) {
                drain::Restore::Current(_) => {
                    Outcome::Pending((resident, recv))
                }
                drain::Restore::Stale => {
                    Outcome::Obsolete((resident, recv))
                }
            };
        }
        let operations = &mut connection.control.engine.operations;
        if operations.sending.is_inflight()
            || connection.control.engine.establish.pending_fd().is_some()
            || operations.recv.is_armed()
        {
            break 'close None;
        }
        let active = <<A::Input as input::Mode<A::Wire>>::Ingress as input::Dispatch<A::Wire>>::credit::<
            input::Receipt<A::Wire, A::Input>,
        >(&recv.storage).is_some_and(recv_credit::Slot::is_active);
        if active || recv.storage.has_queued() {
            break 'close None;
        }
        let duplex::state::Claim::Ready(owner) = connection.control.engine.operations.lifecycle.close.owner.claim()
        else {
            if !connection.send_status().is_waiting() {
                pending.bound(key).wait_send(false);
            }
            close::release_send::<ID, A::Wire>(pending, runtime);
            drop(drain);
            return Outcome::Obsolete((resident, recv));
        };
        let setup = connection.control.engine.establish.take();
        match setup.retire() {
            setup::Retire::Pending(setup) => {
                let ready = setup.ready_handle().target();
                connection.control.engine.establish = setup;
                connection.control.engine.operations.lifecycle.close.owner.restore(owner);
                break 'close Some(ready);
            }
            setup::Retire::Unavailable(setup) => {
                connection.control.engine.establish = setup;
                connection.control.engine.operations.lifecycle.close.owner.restore(owner);
                if !connection.send_status().is_waiting() {
                    pending.bound(key).wait_send(false);
                }
                close::release_send::<ID, A::Wire>(pending, runtime);
                drop(drain);
                return Outcome::Obsolete((resident, recv));
            }
            setup::Retire::Ready { close, handle } => {
                let Some(rule) = connection.state.closing.commit() else {
                    connection.control.engine.establish = close.restore();
                    connection.control.engine.operations.lifecycle.close.owner.restore(owner);
                    if !connection.send_status().is_waiting() {
                        pending.bound(key).wait_send(false);
                    }
                    close::release_send::<ID, A::Wire>(pending, runtime);
                    drop(drain);
                    return Outcome::Obsolete((resident, recv));
                };
                let pointer = std::ptr::from_mut(&mut *connection);
                let approved = match connection.state.phase.as_mut() {
                    Some(active) => {
                        let app_conn = std::ptr::from_mut(&mut active.conn);
                        match context.app.quiesce(app::Barrier::new(&drain), driver).resolve() {
                            app::Resolution::Pending => {
                                let ready = handle.target();
                                connection.control.engine.establish = close.restore();
                                connection.control.engine.operations.lifecycle.close.owner.restore(owner);
                                break 'close Some(ready);
                            }
                            app::Resolution::Ready(proof) => Some((app_conn, proof)),
                        }
                    }
                    None => None,
                };
                let transmit = connection.state.closing.transmit;
                let tail::Slot { entry, tail: _ } = resident;
                recv.rearm.remove();
                let backing = entry.retire().into_uninit();
                handle.set_target(key.target().dispatch());
                close.close(driver);
                let send = unsafe { raw::release(pointer) };
                <<A::Input as input::Mode<A::Wire>>::Ingress as input::Dispatch<A::Wire>>::release::<ID>(
                    send, runtime,
                );
                drop(recv.storage);
                pending.retire(key);
                close::release_send::<ID, A::Wire>(pending, runtime);
                if let Some((app_conn, proof)) = approved {
                    context.app.drained(
                        conn::Retired::new(proof, rule.reason(), transmit),
                        unsafe { &mut *app_conn }, driver,
                    );
                }
                unsafe { raw::drop_state(pointer) };
                drop(backing);
                drop(drain);
                return Outcome::Retired(rule);
            }
        }
    };
    if !resident.get().send_status().is_waiting() {
        pending.bound(key).wait_send(false);
    }
    close::release_send::<ID, A::Wire>(pending, runtime);
    if let Some(retry) = retry {
        retry.wake();
    }
    match drain.release(&mut **resident.get_mut()) {
        drain::Restore::Current(_) => {
            Outcome::Pending((resident, recv))
        }
        drain::Restore::Stale => {
            Outcome::Obsolete((resident, recv))
        }
    }
}
