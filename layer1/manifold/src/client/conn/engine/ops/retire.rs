use std::{mem::MaybeUninit, task::Poll};

use attempt::Report as _;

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
            engine::{self, liveness, ops::{close::Finalize, fail}},
        },
        deadline, open as opening, side, side::mode::Mode,
    },
    network::connection::{
        duplex::state::Ownership,
        egress::{self, credit, reserve::demand},
        pool::{
            change::{close, raw},
            pending,
            recv::{input, storage::{queue::Ops as _, tail}},
        },
        slot::transmit,
    },
    timing,
};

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
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
)
where
    ID: Identity + 'd,
    A: app::Lifecycle<'w, 'd, ID>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    <A::Failure as fail::Fail<'d, ID, A, S, E::Transport>>::fail(
        context.controller, context.app, owner, cause, driver.context(),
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
    drop(drain_close::<false, _, _, _, _, _>(
        context, resident, recv, drain, flights, egress, runtime, pending, turn, driver,
    ));
}

pub(super) fn drain_close<'a, 'w, 'd: 'w, const FINALIZE: bool, ID, A, S, E, X>(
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
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) -> Option<(engine::Resident<'a, 'w, 'd, ID, A>, engine::Receive<'a, 'd, ID, A>)>
where
    ID: Identity + 'd,
    A: app::Lifecycle<'w, 'd, ID>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    let time = if FINALIZE {
        Some(<S::Mode as Finalize<'d, ID, A, S, E::Transport>>::time(driver.context()))
    } else {
        None
    };
    let owner = resident.get().state.owner.attempt();
    let key = drain.key();
    let (lane, queue) = egress.lanes.bind_mut(key);
    queue.cancel_wait(driver.context().region_token());
    let (live, result) = 'attempt: {
        'obsolete: {
            'release: {
                let retry = 'close: {
                    match close::prepare::<ID, A::Wire, _, A::Input>(
                        &mut resident, &mut recv, runtime, pending, driver,
                    ) {
                        Ok(Poll::Pending) => break 'release,
                        Ok(Poll::Ready(())) => {}
                        Err(error) => {
                            let connection = &mut **resident.get_mut();
                            match state::Io::new(connection) {
                                state::Io::Attached(conn) => {
                                    context.app.io_fail::<side::Primary<'d, ID>>(
                                        conn, queue, error, driver.context(),
                                    );
                                }
                                state::Io::Opening(owner) => {
                                    <A::Failure as fail::Fail<'d, ID, A, S, E::Transport>>::fail(
                                        context.controller, context.app, owner.attempt(),
                                        event::ConnectError::Receive(error), driver.context(),
                                    );
                                }
                            }
                            closing::Closing::apply(
                                &mut connection.state.closing.state,
                                Directive::reconnect(Reason::Transport),
                            );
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
                                break 'obsolete;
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
                                match transmit::seal(&mut connection.control, flights, driver.context()) {
                                    transmit::Finalize::Armed(()) => {
                                        let waiting = connection.send_status().is_waiting();
                                        pending.bound(key).wait_send(waiting);
                                        close::release_send::<ID, A::Wire>(pending, runtime);
                                        if !waiting {
                                            connection.io().wake_target().wake();
                                        }
                                        break 'release;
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
                                            closing::Closing::apply(
                                                &mut connection.state.closing.state,
                                                Directive::from_submit(error),
                                            );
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
                            connection.control.engine.operations.lifecycle.close.owner = Ownership::Released;
                        }
                        Ownership::Released => {}
                    }
                    queue.cancel_wait(driver.context().region_token());
                    if lane.is_some() {
                        break 'close None;
                    }
                    if let Some(index) = queue.state().links.head() {
                        let Some(_permit) = turn.reborrow().maint().permit() else {
                            break 'close Some(connection.io().wake_target());
                        };
                        let node = queue.pool.store.node(index);
                        let (native, app_token) = driver.context().regions_mut();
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
                        break 'release;
                    }
                    if connection.control.engine.operations.sending.is_inflight() {
                        break 'close None;
                    }
                    let Some((native, handle, _)) = connection.control.engine.establish.terminal() else {
                        break 'close None;
                    };
                    if connection.control.engine.operations.recv.is_armed() {
                        break 'close None;
                    }
                    let active = <<A::Input as input::Mode<A::Wire>>::Ingress as input::Dispatch<A::Wire>>::credit::<
                        input::Receipt<A::Wire, A::Input>,
                    >(&recv.storage).is_some_and(recv_credit::Slot::is_active);
                    if active || recv.storage.has_queued() {
                        break 'close None;
                    }
                    let pointer = std::ptr::from_mut(&mut *connection);
                    let Some(rule) = connection.state.closing.commit() else {
                        if !connection.send_status().is_waiting() {
                            pending.bound(key).wait_send(false);
                        }
                        close::release_send::<ID, A::Wire>(pending, runtime);
                        drop(drain);
                        break 'obsolete;
                    };
                    let rule = std::ptr::from_ref(rule);
                    let transmit = std::ptr::from_mut(&mut connection.state.closing.transmit);
                    let approved = match connection.state.phase.as_mut() {
                        Some(active) => {
                            let app_conn = std::ptr::from_mut(&mut active.conn);
                            match context.app.quiesce(app::Barrier::new(&drain), driver.context()).resolve() {
                                app::Resolution::Pending => break 'close Some(handle.target()),
                                app::Resolution::Ready(proof) => Some((app_conn, proof)),
                            }
                        }
                        None => None,
                    };
                    let tail::Slot { entry, tail: _ } = resident;
                    recv.rearm.remove();
                    let backing = entry.retire().into_uninit();
                    handle.set_target(key.target().dispatch());
                    unsafe { native.consume(driver) };
                    let send = unsafe { raw::release::<true, _, _, _>(pointer) };
                    <<A::Input as input::Mode<A::Wire>>::Ingress as input::Dispatch<A::Wire>>::release::<ID>(
                        send, runtime,
                    );
                    drop(recv.storage);
                    pending.retire(key);
                    close::release_send::<ID, A::Wire>(pending, runtime);
                    // The native fields are consumed, but this original backing still owns
                    // the disjoint C, directive, and diagnostic fields selected above.
                    let rule = unsafe { &*rule };
                    if let Some((app_conn, proof)) = approved {
                        context.app.drained(
                            conn::Retired::new(proof),
                            unsafe { &mut *app_conn }, &rule.reason,
                            unsafe { &mut *transmit }, driver.context(),
                        );
                        unsafe { std::ptr::drop_in_place(app_conn) };
                    }
                    // Client State's Primary/options/Closing/Work/last_recv fields have no
                    // destruction effect; dropping the whole State would destroy C twice.
                    let result = match time {
                        Some(time) => match rule.policy() {
                            crate::client::close::Policy::Permanent
                            | crate::client::close::Policy::ImmediatePermanent => {
                                let cause = match rule.reason() {
                                    Reason::Capacity(crate::client::close::Capacity::IdentityExhausted) => {
                                        Some(opening::Exhaustion::Identity)
                                    }
                                    Reason::Receive(event::ParkError::Submit(error))
                                        if error.cause() == result::SubmitCause::IdentityExhausted =>
                                    {
                                        Some(opening::Exhaustion::Submission(error))
                                    }
                                    _ => None,
                                };
                                context.controller.kill(owner, cause)
                            }
                            crate::client::close::Policy::Reconnect
                            | crate::client::close::Policy::ImmediateReconnect => {
                                <S::Mode as Finalize<'d, ID, A, S, E::Transport>>::retry(
                                    context.controller, owner, rule.reason(), time,
                                )
                            }
                        },
                        None => Ok(()),
                    };
                    drop(backing);
                    drop(drain);
                    break 'attempt (None, result);
                };
                if !resident.get().send_status().is_waiting() {
                    pending.bound(key).wait_send(false);
                }
                close::release_send::<ID, A::Wire>(pending, runtime);
                if let Some(retry) = retry {
                    retry.wake();
                }
            }
            match drain.release(&mut **resident.get_mut()) {
                drain::Restore::Current(_) => return Some((resident, recv)),
                drain::Restore::Stale => {}
            }
        }
        if !FINALIZE {
            return Some((resident, recv));
        }
        (Some((resident, recv)), context.controller.kill(owner, None))
    };
    if FINALIZE {
        if let Err(cause) = result {
            cause.retire(
                attempt::Completion::reported(owner, context.controller), context.app, driver.context(),
            );
        }
        if context.shutdown.is_open() && context.controller.is_pending() {
            context.target.wake();
        }
    }
    live
}
