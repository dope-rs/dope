use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::driver::retained::flight;
use std::{
    cell::Cell,
    mem::{self, MaybeUninit},
    ptr,
    task::Poll,
};

use o3::mem::slot;

use dope_core::driver::{
    self, life,
    receive::credit::Slot,
    result,
    route::Identity,
    schedule::{self, ready},
};
use dope_net::{Transport, link::egress::lane};

use crate::{
    app::{env, receive::Owned},
    client::{
        self,
        app::{self, resume},
        attempt,
        close::{Capacity, Directive, Policy, Reason},
        conn::{
            self, claim, closing,
            engine::{self, liveness, ops::fail},
        },
        deadline, open,
        side::mode::Mode,
    },
    network::{
        conn::{
            egress::{self, credit, flight::Lease, metadata, reserve::demand},
            event,
            pool::{
                change::{self, close},
                pending,
                recv::{
                    input,
                    storage::{self, queue::Ops as _, tail},
                },
            },
            slot::{
                transmit,
                types::{CloseGate, Readiness},
            },
            state::Ownership,
        },
        wire::{
            self,
            receive::{self, publication, reserve::Kind as _},
        },
    },
    timing,
};

mod finalize;
pub(in crate::client) use finalize::Finalize;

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
    state: &mut engine::State<'w, 'd, ID, N, S, E, X, F>,
    target: ready::Target<'d>,
    mut resident: engine::Resident<'a, 'w, 'd, ID, N, E::Wire>,
    mut recv: engine::Receive<'a, 'w, 'd, ID, N, E::Wire>,
    reason: Reason,
    flights: &flight::raw::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        N::Send,
        (),
        { client::IOV_CAP },
        demand::Fallible,
        Option<Lease<'d, { client::IOV_CAP }>>,
    >,
    runtime: &mut <E::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> Option<(
    engine::Resident<'a, 'w, 'd, ID, N, E::Wire>,
    engine::Receive<'a, 'w, 'd, ID, N, E::Wire>,
)>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as Transport>::Prepared>,
{
    let key = recv.rearm.key();
    let id = conn::Id::from_key(key);
    let (entry, tail) = tail::Store::bind(&mut resident);
    let entry = &mut **entry;
    let control = &mut entry.control;
    let local = &mut entry.state;
    let closing = &mut local.closing;
    let owner;
    let packed;
    let time;
    if FINALIZE {
        let ready = control.io().wake_target();
        if let Some(rule) = state.app.take_close(id) {
            ready.wake();
            closing::Closing::apply(closing.state.get_mut(), rule);
            if matches!(closing.take_urgency(), claim::Urgency::Immediate) {
                control.discard();
            }
        }
        if reason == Reason::EndpointRetired
            && closing.is_withdrawing()
            && let Some(active) = &mut local.phase
            && matches!(
                state.app.withdraw(id, &mut active.conn.conn_state),
                app::Fence::Pending,
            )
        {
            return Some((resident, recv));
        }
        let terminal = control.terminal.is_pending();
        let wake = if terminal {
            control.terminal.has_send()
        } else {
            !control.io().is_discarded() && local.work.has_next()
        };
        owner = local.owner.attempt();
        packed = closing::Closing::apply(closing.state.get_mut(), Directive::reconnect(reason));
        let rule = packed.effective();
        time = Some(<S::Mode as Finalize<
            'w,
            'd,
            E::Wire,
            ID,
            N,
            S,
            E::Transport,
        >>::prepare(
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
            let queue = metadata::Queue {
                pool: &egress.lanes.pool,
                lane: lane::Lane::from_slot(key.lane()),
            };
            credit::Lane::new(queue).cancel(driver.context().region_token());
            let rule = match &mut local.phase {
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
                            state
                                .app
                                .transmit_failed(id, failure, context.regions_mut());
                    }
                    let done = <N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::close(
                        &mut state.app,
                        &state.ingress,
                        &mut active.conn,
                        packed,
                        work,
                        pending,
                        id,
                        ready,
                        queue,
                        reason,
                        context,
                    );
                    if !done {
                        if matches!(packed.take_urgency(), claim::Urgency::Immediate) {
                            control.discard();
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
                control.discard();
            }
            state.liveness.closing(
                control,
                target,
                driver.driver_ref().clock().now(),
                <E::Timing as timing::Policy>::SEND_DEADLINE,
            );
            if matches!(after, claim::Urgency::Immediate) {
                control.discard();
            }
        }
    } else {
        packed = closing::Closing::apply(
            closing.state.get_mut(),
            Directive::cut_retry(Reason::Transport),
        );
        if packed.phase == conn::ClosePhase::Claimed {
            if matches!(packed.take_urgency(), claim::Urgency::Immediate) {
                control.discard();
            }
            return Some((resident, recv));
        }
        if matches!(packed.finalize(), claim::Urgency::Immediate) {
            control.discard();
        }
        state.liveness.clear(control, target);
        owner = local.owner.attempt();
        time = None;
    }
    let (lane, queue) = egress.lanes.bind_mut(key);
    credit::Lane::new(queue).cancel(driver.context().region_token());
    let result = 'retired: {
        'retained: {
            let retry = 'close: {
                match close::prepare::<ID, E::Wire, Owned, publication::Receipt<E::Wire, N::Receipt>>(
                    control, tail, &mut recv, runtime, pending, driver,
                ) {
                    Ok(Poll::Pending) => break 'retained,
                    Ok(Poll::Ready(())) => {}
                    Err(error) => {
                        let ready = control.io().wake_target();
                        match &mut local.phase {
                            Some(active) => state.app.io_fail(
                                error,
                                id,
                                &mut active.conn.conn_state,
                                Cell::from_mut(packed),
                                ready,
                                queue,
                                driver.context(),
                            ),
                            None => {
                                <N::Failure as fail::Fail<
                                    'w,
                                    'd,
                                    E::Wire,
                                    ID,
                                    N,
                                    S,
                                    E::Transport,
                                >>::fail(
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
                }
                match control.engine.lifecycle.close.owner {
                    Ownership::Held => {
                        if local.phase.is_some()
                            && packed.preserved()
                            && !control.terminal.is_done()
                        {
                            state.liveness.ensure_after(
                                control,
                                target,
                                deadline::Fixed::Send,
                                driver.driver_ref().clock().now(),
                                <E::Timing as timing::Policy>::SEND_DEADLINE,
                            );
                            match transmit::seal(control, flights, driver.context()) {
                                transmit::Finalize::Armed(()) => {
                                    let waiting = control.send_status().is_waiting();
                                    pending.bound(key).wait_send(waiting);
                                    close::release_send::<ID, E::Wire>(pending, runtime);
                                    if !waiting {
                                        control.io().wake_target().wake();
                                    }
                                    break 'retained;
                                }
                                transmit::Finalize::Rejected(failure) => {
                                    match failure.into_error().cause() {
                                        result::SubmitCause::Full => {
                                            break 'close Some(control.io().wake_target());
                                        }
                                        result::SubmitCause::IdentityExhausted => {
                                            closing::Closing::record(
                                                &mut closing.transmit,
                                                &mut closing.transmit_pending,
                                                conn::Transmit::Rejected(failure),
                                            );
                                            let error = state
                                                .controller
                                                .rejected(owner, failure.into_error());
                                            packed.apply(Directive::from_submit(error));
                                            control.discard();
                                        }
                                    }
                                }
                                transmit::Finalize::Settled | transmit::Finalize::Abandoned => {}
                            }
                        }
                        if control.terminal.is_pending() {
                            break 'close None;
                        }
                        state.liveness.clear(control, target);
                        control.engine.lifecycle.close.owner = Ownership::Released;
                    }
                    Ownership::Released => {}
                }
                credit::Lane::new(queue).cancel(driver.context().region_token());
                if lane.is_some() {
                    break 'close None;
                }
                if let Some(index) = queue.state().links.head() {
                    let Some(_permit) = turn.reborrow().maint().permit() else {
                        break 'close Some(control.io().wake_target());
                    };
                    let node = queue.pool.store.node(index);
                    let (native, app_id) = driver.context().regions_mut();
                    let (_, body) = unsafe {
                        node.retire(queue, credit::Lane::new(queue).account(), index, native)
                    };
                    if !control.send_status().is_waiting() {
                        pending.bound(key).wait_send(false);
                    }
                    close::release_send::<ID, E::Wire>(pending, runtime);
                    let mut body = mem::ManuallyDrop::new(body);
                    let (payload, _) = body.get_mut();
                    let backing =
                        unsafe { &mut *ptr::from_mut(payload).cast::<MaybeUninit<N::Send>>() };
                    let payload = unsafe { slot::raw::Vacant::new(backing).assume_init() };
                    state.app.cancel(payload, app_id);
                    control.io().wake_target().wake();
                    break 'retained;
                }
                if control.engine.active.get().is_some() {
                    break 'close None;
                }
                let Some((native, handle, _)) = control.engine.establish.terminal() else {
                    break 'close None;
                };
                if control.engine.recv.is_armed() {
                    break 'close None;
                }
                let active = <input::Ingress<E::Wire, Owned> as storage::raw::Mode>::credit::<
                    publication::Receipt<E::Wire, N::Receipt>,
                >(&recv.storage)
                .is_some_and(Slot::is_active);
                if active || recv.storage.has_queued() {
                    break 'close None;
                }
                let pointer = ptr::from_mut(&mut *control);
                let rule = ptr::from_ref(&packed.rule);
                let transmit = ptr::from_mut(&mut closing.transmit);
                let app_conn = match local.phase.as_mut() {
                    Some(active) => {
                        let app_conn = ptr::from_mut(&mut active.conn);
                        match state.app.quiesce(id, driver.context()) {
                            Poll::Pending => break 'close Some(handle.target()),
                            Poll::Ready(()) => Some(app_conn),
                        }
                    }
                    None => None,
                };
                let tail::Slot { entry, tail: () } = resident;
                recv.rearm.remove();
                let backing = entry.retire().into_uninit();
                handle.set_target(key.target().dispatch());
                unsafe { native.consume(driver) };
                let send = unsafe { change::raw::release::<true, _, _>(pointer) };
                receive::Reserve::<E::Wire>::release::<ID>(send, runtime);
                drop(recv.storage);
                pending.retire(key);
                close::release_send::<ID, E::Wire>(pending, runtime);
                let rule = unsafe { &*rule };
                if let Some(app_conn) = app_conn {
                    state.app.disconnect(
                        conn::Retired::new(id),
                        unsafe { &mut (*app_conn).conn_state },
                        &rule.reason,
                        unsafe { &mut *transmit },
                        driver.context(),
                    );
                    unsafe { ptr::drop_in_place(app_conn) };
                }
                let result = match time {
                    Some(time) => match rule.policy() {
                        Policy::Permanent | Policy::ImmediatePermanent => {
                            let cause = match rule.reason() {
                                Reason::Capacity(Capacity::IdentityExhausted) => {
                                    Some(open::Exhaustion::Identity)
                                }
                                Reason::Receive(event::ParkError::Submit(error))
                                    if error.cause() == result::SubmitCause::IdentityExhausted =>
                                {
                                    Some(open::Exhaustion::Submission(error))
                                }
                                _ => None,
                            };
                            state.controller.kill(owner, cause)
                        }
                        Policy::Reconnect | Policy::ImmediateReconnect => {
                            <S::Mode as Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>>::retry(
                                &mut state.controller,
                                owner,
                                rule.reason(),
                                time,
                            )
                        }
                    },
                    None => Ok(()),
                };
                drop(backing);
                break 'retired result;
            };
            if !control.send_status().is_waiting() {
                pending.bound(key).wait_send(false);
            }
            close::release_send::<ID, E::Wire>(pending, runtime);
            if let Some(retry) = retry {
                retry.wake();
            }
        }
        if packed.restore() {
            control.io().wake_target().wake();
        }
        return Some((resident, recv));
    };
    if FINALIZE {
        if let Err(cause) = result {
            <S::Error as attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>>::retire(
                cause,
                attempt::Completion::reported(owner, &state.controller),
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

pub(in crate::client::conn::engine) fn ready<'w, 'd: 'w, ID, N, W>(
    app: &N,
    slot: &engine::Slot<'w, 'd, ID, N, W>,
    driver: &mut driver::Local<'d>,
) -> Option<Reason>
where
    ID: Identity + 'd,
    W: wire::Spec + 'd,
    N: app::Application<'w, 'd, W, ID>,
    N::Continuation: resume::Mode<'w, 'd, W, N, ID>,
{
    if !slot.state.closing.is_withdrawing() {
        if matches!(slot.close_due(CloseGate::Immediate), Readiness::Waiting) {
            return None;
        }
        if slot.io().is_draining()
            && let Some(active) = &slot.state.phase
            && matches!(
                app.fence(
                    conn::Id::from_key(slot.key()),
                    &active.conn.conn_state,
                    driver.region_token(),
                ),
                app::Fence::Pending,
            )
        {
            return None;
        }
    }
    slot.state.closing.reason()
}
