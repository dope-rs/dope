use crate::client::conn::{
    engine::ops::close::{Finalize, gate},
    open,
};
use dope_core::dope_sys::io::reactor::event::Report;
use std::{cell::Cell, mem, task::Poll};

use o3::mem::slot;

use dope_core::driver::{
    life,
    receive::credit::Slot,
    result,
    route::Identity,
    schedule::{self, ready},
};
use dope_net::Transport;

use crate::client::conn::engine::Bundle;
use crate::{
    app::env,
    client::{
        Destination,
        app::{self, resume},
        attempt,
        close::{Capacity, Directive, Policy, Reason},
        conn::{
            self, claim,
            engine::{self, liveness, ops::fail},
        },
        deadline,
        side::mode::Mode,
    },
    network::{
        conn::{
            event,
            pool::{
                Io,
                change::close,
                recv::storage::{self, tail},
            },
            setup::Native as _,
            slot::{transmit, types::Access as _},
            state::Ownership,
        },
        wire,
    },
    timing,
};

pub(in crate::client::conn::engine) fn close_entry<
    'a,
    'w,
    'd: 'w,
    const FINALIZE: bool,
    ID,
    N,
    S,
    E,
    X,
    F,
>(
    state: &mut engine::State<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    target: ready::Target<'d>,
    (mut resident, mut recv): engine::Selected<'a, 'w, 'd, ID, N, E::Wire>,
    reason: Reason,
    io: engine::Io<'_, 'w, 'd, ID, N::Send, E::Wire>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> Option<engine::Selected<'a, 'w, 'd, ID, N, E::Wire>>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    S: attempt::Retire<'d, E::Transport, ID>,
    S: Finalize<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as Transport>::Prepared>,
{
    let Io {
        flights,
        egress,
        runtime,
        pending,
    } = io;
    let key = recv.rearm.key();
    let id = conn::Id::from_key(key);
    let ((control, (local, phase)), tail) = tail::Store::bind(&mut resident);
    let closing = &mut local.closing;
    let owner;
    let packed;
    let time;
    if FINALIZE {
        let ready = control.0.wake_target();
        let _ = gate::request(&state.app, control, closing);
        if reason == Reason::EndpointRetired
            && closing.is_withdrawn()
            && let Some(active) = phase.as_mut()
            && matches!(
                state.app.withdraw(id, &mut active.conn.conn_state),
                app::Fence::Pending,
            )
        {
            return Some((resident, recv));
        }
        let fields = control.fields();
        let terminal = fields.terminal.is_pending();
        let wake = if terminal {
            fields.terminal.has_send()
        } else {
            !fields.engine.is_discarded() && local.work.has_next()
        };
        owner = local.owner.attempt();
        packed = conn::Closing::apply(closing.state.get_mut(), Directive::reconnect(reason));
        let rule = packed.rule;
        time = Some(<S as Finalize<'w, 'd, Bundle<ID, N, S, E, X, F>>>::prepare(
            &mut state.controller,
            &mut state.app,
            owner,
            rule.reason(),
            driver.context(),
        ));
        if terminal || wake {
            if wake {
                pending.bound(key).wake();
            }
            return Some((resident, recv));
        }
        'cleanup: {
            match packed.phase {
                conn::ClosePhase::Claimed => return Some((resident, recv)),
                conn::ClosePhase::Finalized => {
                    packed.claim();
                    break 'cleanup;
                }
                conn::ClosePhase::Withdrawing
                | conn::ClosePhase::Requested
                | conn::ClosePhase::Quarantining
                | conn::ClosePhase::Retiring
                | conn::ClosePhase::Draining
                | conn::ClosePhase::Settled => {}
            }
            let output = Destination {
                id,
                ready,
                queue: egress.lanes.queue(key),
            };
            output
                .queue()
                .row
                .account()
                .cancel(driver.context().region_token());
            let rule = match phase.as_mut() {
                Some(active) => {
                    let work = turn.reborrow().app();
                    let pending = pending.bound(key);
                    let reason = rule.reason();
                    let context = driver.context();
                    if (!<N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::RESUMABLE
                        || mem::take(&mut closing.transmit_pending))
                        && let Some(failure) = closing.transmit.take()
                    {
                        closing.transmit =
                            state.app.send_failed(id, failure, context.regions_mut());
                    }
                    let done = <N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::close(
                        (&mut state.app, &state.ingress, &mut active.conn),
                        packed,
                        work,
                        pending,
                        output,
                        reason,
                        context,
                    );
                    if done.is_pending() {
                        if matches!(packed.take_urgency(), claim::Urgency::Immediate) {
                            control.discard(packed.rule.reason().cause());
                        }
                        return Some((resident, recv));
                    }
                    let reason = packed.rule.reason();
                    let policy = state.app.policy(
                        id,
                        &active.conn.conn_state,
                        reason,
                        driver.context().region_token(),
                    );
                    Directive::with_policy(reason, policy)
                }
                None => rule,
            };
            let (before, after) = packed.complete(rule);
            if matches!(before, claim::Urgency::Immediate) {
                control.discard(rule.reason().cause());
            }
            state.liveness.closing(
                control,
                target,
                driver.driver_ref().clock().now(),
                <E::Timing as timing::Policy>::SEND_DEADLINE,
            );
            if matches!(after, claim::Urgency::Immediate) {
                control.discard(rule.reason().cause());
            }
        }
    } else {
        packed = conn::Closing::apply(
            closing.state.get_mut(),
            Directive::cut_retry(Reason::Transport),
        );
        if packed.phase == conn::ClosePhase::Claimed {
            if matches!(packed.take_urgency(), claim::Urgency::Immediate) {
                control.discard(packed.rule.reason().cause());
            }
            return Some((resident, recv));
        }
        if matches!(packed.finalize(), claim::Urgency::Immediate) {
            control.discard(packed.rule.reason().cause());
        }
        state.liveness.clear(control, target);
        owner = local.owner.attempt();
        time = None;
    }
    let (lane, queue) = egress.lanes.bind_mut(key);
    queue.row.account().cancel(driver.context().region_token());
    let result = 'retired: {
        'retained: {
            let retry = 'close: {
                let mut control = match close::prepare::<
                    ID,
                    E::Wire,
                    engine::Input,
                    engine::Receipt<'w, 'd, ID, N, E::Wire>,
                    _,
                >(
                    control, tail, &mut recv, runtime, pending, driver
                ) {
                    Ok(Poll::Pending) => break 'retained,
                    Ok(Poll::Ready(ready)) => ready,
                    Err(error) => {
                        let ready = control.0.wake_target();
                        match phase.as_mut() {
                            Some(active) => state.app.io_fail(
                                error,
                                id,
                                &mut active.conn.conn_state,
                                Cell::from_mut(packed),
                                driver.context(),
                            ),
                            None => {
                                <S as fail::Fail<'w, 'd, Bundle<ID, N, S, E, X, F>, N::Failure>>::fail(
                                    &mut state.controller,
                                    &mut state.app,
                                    owner,
                                    event::ConnectError::Receive(error),
                                    driver.context(),
                                );
                            }
                        }
                        packed.apply(Directive::reconnect(Reason::Transport));
                        break 'close Some(ready);
                    }
                };
                match control.fields().engine.lifecycle.close.owner {
                    Ownership::Held => {
                        if phase.is_some()
                            && packed.is_preserved()
                            && !control.fields().terminal.is_done()
                        {
                            state.liveness.ensure_after(
                                &control,
                                target,
                                deadline::Fixed::Send,
                                driver.driver_ref().clock().now(),
                                <E::Timing as timing::Policy>::SEND_DEADLINE,
                            );
                            match control.seal(flights, driver.context()) {
                                transmit::Finalize::Armed(()) => {
                                    let waiting = control.send_status().is_waiting();
                                    pending.bound(key).wait_send::<E::Wire>(waiting);
                                    close::release_send::<ID, E::Wire>(pending, runtime);
                                    if !waiting {
                                        control.0.wake_target().wake();
                                    }
                                    break 'retained;
                                }
                                transmit::Finalize::Rejected(failure) => {
                                    match failure.into_error().cause() {
                                        result::SubmitCause::Full => {
                                            break 'close Some(control.0.wake_target());
                                        }
                                        result::SubmitCause::IdentityExhausted
                                        | result::SubmitCause::Reactor(_) => {
                                            conn::Closing::record(
                                                &mut closing.transmit,
                                                &mut closing.transmit_pending,
                                                conn::Transmit::Rejected(failure),
                                            );
                                            let error = state
                                                .controller
                                                .rejected(owner, failure.into_error());
                                            packed.apply(Directive::from_submit(error));
                                        }
                                    }
                                }
                                transmit::Finalize::Settled | transmit::Finalize::Abandoned => {}
                            }
                        }
                        if control.fields().terminal.is_pending() {
                            break 'close None;
                        }
                        state.liveness.clear(&control, target);
                        control.release();
                    }
                    Ownership::Released => {}
                }
                if lane.is_some() {
                    break 'close None;
                }
                let (native, app_id) = driver.context().regions_mut();
                if let Some(head) = queue.front(native) {
                    let Some(_permit) = turn.reborrow().maint().permit() else {
                        break 'close Some(control.0.wake_target());
                    };
                    let body = head.pop();
                    if !control.send_status().is_waiting() {
                        pending.bound(key).wait_send::<E::Wire>(false);
                    }
                    close::release_send::<ID, E::Wire>(pending, runtime);
                    app::cancel::<_, ID>(state.app.send_events(), body.split().0, app_id);
                    control.0.wake_target().wake();
                    break 'retained;
                }
                if control.fields().engine.recv.is_armed() {
                    break 'close None;
                }
                let active = <engine::RecvStore<E::Wire> as storage::Mode>::credit::<
                    engine::Receipt<'w, 'd, ID, N, E::Wire>,
                >(&recv.storage)
                .is_some_and(Slot::is_active);
                if active {
                    break 'close None;
                }
                if phase.is_some() && state.app.quiesce(id, driver.context()).is_pending() {
                    break 'close Some(control.0.wake_target());
                }
                let rule = packed.rule;
                let closed = control.withdraw(recv);
                break 'retired resident.into_entry().retire().split(|row| {
                    let (control, record) = row.split();
                    closed.settle(control, pending, runtime, driver);
                    let (mut local, phase) = record.split();
                    if let Some(session) =
                        Option::<slot::Occupied<'_, conn::Attached<'d, _>>>::from(phase)
                    {
                        state.app.disconnect(
                            conn::Retired::new(id),
                            session,
                            &rule.reason,
                            &mut local.get_mut().closing.transmit,
                            driver.context(),
                        );
                    }
                    match time {
                        Some(time) => match rule.policy() {
                            Policy::Permanent | Policy::ImmediatePermanent => {
                                let cause = match rule.reason() {
                                    Reason::Capacity(Capacity::IdentityExhausted) => {
                                        Some(open::Exhaustion::Identity)
                                    }
                                    Reason::Receive(event::ParkError::Submit(error))
                                        if error.cause() != result::SubmitCause::Full =>
                                    {
                                        Some(open::Exhaustion::Submission(error))
                                    }
                                    _ => None,
                                };
                                state.controller.kill(owner, cause)
                            }
                            Policy::Reconnect | Policy::ImmediateReconnect => {
                                <S as Finalize<'w, 'd, Bundle<ID, N, S, E, X, F>>>::retry(
                                    &mut state.controller,
                                    owner,
                                    rule.reason(),
                                    time,
                                )
                            }
                        },
                        None => Ok(()),
                    }
                });
            };
            if !control.send_status().is_waiting() {
                pending.bound(key).wait_send::<E::Wire>(false);
            }
            close::release_send::<ID, E::Wire>(pending, runtime);
            if let Some(retry) = retry {
                retry.wake();
            }
        }
        if packed.restore().is_ready() {
            control.0.wake_target().wake();
        }
        return Some((resident, recv));
    };
    if FINALIZE {
        if let Err(cause) = result {
            <S as Finalize<'w, 'd, Bundle<ID, N, S, E, X, F>>>::report::<true>(
                &state.controller,
                cause,
                &mut state.app,
                driver.context(),
            );
        }
        if state.shutdown.is_open() && state.controller.is_pending() {
            target.wake();
        }
    }
    None
}
