use crate::network::connection::pool::recv::storage::queue::Ops as _;

use dope_core::driver::{
    self, retained::flight, route::Identity, schedule,
};
use dope_net::link::egress::data;
use o3::depot::arena::pool::recycle;

use crate::{
    app::env,
    client::{
        self,
        app::{self, request},
        attempt,
        close::{Directive, Reason},
        conn::{
            self, State, closing, state,
            engine::{self, liveness::{self, refresh}, ops::{close, fail}},
            flow,
        },
        side::mode::Mode,
    },
    network::{
        connection::{
            egress::{self, credit, metadata, reserve::demand},
            pool::{pending, send::submit_queue},
            slot::transmit::{self, outcome},
        },
        wire::{self, send::{self, reclaim::{self, Policy as _}}},
    },
    timing,
};

mod deadline;
pub(in crate::client) use deadline::Deadline;

pub(in crate::client) trait Policy<'w, 'd: 'w, ID: Identity + 'd, A>:
    request::Mode + Sized
where
    A: app::Receive<'d, ID>
        + app::Lifecycle<'w, 'd, ID>
        + app::Application<'d, ID, Requests = Self>,
{
    const ENABLED: bool = false;

    fn drain<E, X>(
        _: &mut A,
        _: &mut engine::Slot<'w, 'd, ID, A>,
        _: pending::Handle<'_, 'd, ID>,
        _: metadata::Queue<'_, 'd, A::Send, (), credit::Ready<'d>, demand::Fallible, <A::Send as data::raw::Payload<'d>>::Position>,
        _: &mut liveness::State<'d, ID, <E::Transport as dope_net::Transport>::Prepared, X>,
        _: schedule::ready::Target<'d>,
        _: schedule::Turn<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) where
        E: env::Spec<Wire = A::Wire>,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    {
    }

    fn finish_admitted<S, E, X>(
        app: &mut A,
        controller: &mut S,
        slot: &mut engine::Slot<'w, 'd, ID, A>,
        flights: &flight::Slots<'d, ID>,
        handle: pending::Handle<'_, 'd, ID>,
        liveness: &mut liveness::State<'d, ID, <E::Transport as dope_net::Transport>::Prepared, X>,
        target: schedule::ready::Target<'d>,
        driver: &mut driver::Local<'d>,
    ) where
        S: attempt::Control<'d, E::Transport, ID>,
        E: env::Spec<Wire = A::Wire>,
        E::Transport: dope_net::Transport,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    {
        let _ = State::poll_close(
            &mut slot.state, slot.control.key, app,
            &mut slot.control.engine.operations.lifecycle,
            &mut slot.control.engine.operations.recv, &mut slot.control.terminal,
            slot.control.engine.establish.ready_handle(),
        );
        let done = transmit::finish(&mut slot.control, flights, driver);
        handle.wait_send(slot.send_status().is_waiting());
        let update = match done {
            transmit::Finalize::Armed(()) => Deadline::Ensure,
            transmit::Finalize::Settled | transmit::Finalize::Abandoned => Deadline::Cancel,
            transmit::Finalize::Rejected(failure) => {
                slot.state.fail(conn::Transmit::Rejected(failure));
                let error = controller.rejected(slot.state.owner.attempt(), failure.into_error());
                crate::client::conn::closing::Closing::apply(&mut slot.state.closing.state, Directive::from_submit(error));
                Deadline::Cancel
            }
        };
        if matches!(
            closing::Callback::new(&slot.state.closing),
            closing::Callback::Ready
        ) {
            update.apply(
                liveness, &slot.control, target,
                driver.driver_ref().clock().now(),
                <E::Timing as timing::Policy>::SEND_DEADLINE,
            );
        }
    }

    fn submit_entry<'a, const SENT: bool, const DRAIN: bool, S, E, X>(
        context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
        mut resident: engine::Resident<'a, 'w, 'd, ID, A>,
        recv: engine::Receive<'a, 'd, ID, A>,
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
        A::Continuation: liveness::Inspection<'d, ID, A>,
        A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
        S: attempt::Control<'d, E::Transport, ID>,
        S::Error: attempt::Report<'d, ID, A>,
        S::Mode: close::Finalize<'d, ID, A, S, E::Transport>,
        E: env::Spec<Wire = A::Wire>,
        E::Transport: dope_net::Transport,
        X: Mode<'d, ID>
            + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    {
        let key = recv.rearm.key();
        let queued = recv.storage.has_queued();
        {
            let (lane, queue) = egress.lanes.bind_mut(key);
            Self::submit_admitted::<SENT, DRAIN, S, E, X>(
                context.app, context.controller, &mut **resident.get_mut(),
                pending.bound(key), queue, lane, &egress.flights, flights,
                context.liveness, context.target, queued, turn.reborrow(), driver.context(),
            );
        }
        close::maybe_entry(
            context, resident, recv, flights, egress, runtime, pending, turn, driver,
        )
    }

    fn submit_admitted<const SENT: bool, const DRAIN: bool, S, E, X>(
        app: &mut A,
        controller: &mut S,
        slot: &mut engine::Slot<'w, 'd, ID, A>,
        handle: pending::Handle<'_, 'd, ID>,
        queue: metadata::Queue<'_, 'd, A::Send, (), credit::Ready<'d>, demand::Fallible, <A::Send as data::raw::Payload<'d>>::Position>,
        lane: &mut Option<egress::flight::Lease<'d, { client::IOV_CAP }>>,
        descriptors: &recycle::Store<egress::flight::Entry<{ client::IOV_CAP }>>,
        flights: &flight::Slots<'d, ID>,
        liveness: &mut liveness::State<'d, ID, <E::Transport as dope_net::Transport>::Prepared, X>,
        target: schedule::ready::Target<'d>,
        queued: bool,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) where
        A::Continuation: liveness::Inspection<'d, ID, A>,
        S: attempt::Control<'d, E::Transport, ID>,
        E: env::Spec<Wire = A::Wire>,
        E::Transport: dope_net::Transport,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    {
        let key = slot.key();
        'submit: {
            {
                let drain = if SENT {
                    if slot.state.is_attached() {
                        let pending = if queue.is_empty() && !slot.send_status().is_closing() {
                            egress::Pending::Absent
                        } else {
                            egress::Pending::Present
                        };
                        app.sent(conn::Id::from_key(key), pending, driver.state_token());
                        if <A::Continuation as liveness::Inspection<'d, ID, A>>::wake(app, slot) {
                            handle.wake();
                        }
                        true
                    } else {
                        false
                    }
                } else {
                    DRAIN
                };
                if drain && Self::ENABLED {
                    Self::drain::<E, X>(app, slot, handle, queue, liveness, target, turn.reborrow(), driver);
                }
            }
            if slot.is_closing() {
                let _ = State::poll_close(
                    &mut slot.state, slot.control.key, app,
                    &mut slot.control.engine.operations.lifecycle,
                    &mut slot.control.engine.operations.recv, &mut slot.control.terminal,
                    slot.control.engine.establish.ready_handle(),
                );
                break 'submit;
            }
            if !slot.is_connected() {
                break 'submit;
            }
            let active = match closing::Callback::new(&slot.state.closing) {
                closing::Callback::Sealed => flow::Active::Sealed,
                closing::Callback::Ready => {
                    let id = conn::Id::from_key(key);
                    let ready = slot.io().wake_target();
                    let (state, control) = slot.split();
                    match &mut state.phase {
                        None => flow::Active::Opening,
                        Some(active) => {
                            app.prepare(
                                conn::Ctx::new(
                                    state::ActiveMut::<ID, A::Wire, A::Conn, crate::client::side::Primary<'d, ID>> {
                                        id,
                                        active,
                                        closing: &mut state.closing,
                                        ready,
                                        spec: std::marker::PhantomData,
                                    },
                                    turn.reborrow().app(),
                                ),
                                queued,
                                queue,
                                driver,
                                control.wire(),
                            );
                            flow::Active::Ready(State::reconcile(
                                &mut slot.state, (),
                                &mut slot.control.engine.operations.lifecycle,
                                &mut slot.control.engine.operations.recv, &mut slot.control.terminal,
                                slot.control.engine.establish.ready_handle(),
                            ))
                        }
                    }
                }
            };
            match State::poll_close(
                &mut slot.state, slot.control.key, app,
                &mut slot.control.engine.operations.lifecycle,
                &mut slot.control.engine.operations.recv, &mut slot.control.terminal,
                slot.control.engine.establish.ready_handle(),
            ) {
                flow::Apply::Applied(flow::Flow::Continue(())) => {}
                flow::Apply::Applied(flow::Flow::Discarded(())) | flow::Apply::Sealed => {
                    break 'submit;
                }
            }
            let bound = match active {
                flow::Active::Ready(flow::Flow::Continue(())) => true,
                flow::Active::Opening => false,
                flow::Active::Ready(flow::Flow::Discarded(())) => {
                    handle.wake();
                    break 'submit;
                }
                flow::Active::Sealed => break 'submit,
            };
            if slot.state.closing.is_closing() {
                handle.wake();
            }
            let armed = slot.send_status().is_inflight();
            let done = match submit_queue(
                &mut slot.control, lane, queue, descriptors, flights, driver,
            ) {
                std::ops::ControlFlow::Break(done) => done,
                std::ops::ControlFlow::Continue((advance, head, mut bytes)) => {
                    let mut cursor = Some(head);
                    let (native, _) = driver.regions_mut();
                    let account = credit::Lane::new(queue).account();
                    while let Some(body) = queue.acknowledged_front(
                        account, &mut cursor, &mut bytes, native,
                    ) {
                        drop(body);
                    }
                    match advance {
                        reclaim::Advance::Ready if !queue.is_empty() => {
                            transmit::Attempt::Runnable(advance)
                        }
                        _ => transmit::Attempt::Quiescent(advance),
                    }
                }
            };
            handle.wait_send(slot.send_status().is_waiting());
            let status = slot.send_status();
            let live = slot.state.work.has_requests()
                || !queue.is_empty()
                || status.is_inflight()
                || status.retention() == outcome::Retention::Held
                || status.is_closing();
            let (advance, update) = match done {
                transmit::Attempt::Runnable(advance) => {
                    handle.wake();
                    (
                        advance,
                        if live {
                            Deadline::Progress
                        } else {
                            Deadline::Cancel
                        },
                    )
                }
                transmit::Attempt::Quiescent(reclaim::Advance::Ready) => (
                    reclaim::Advance::Ready,
                    if live {
                        Deadline::Progress
                    } else {
                        Deadline::Cancel
                    },
                ),
                transmit::Attempt::Waiting
                | transmit::Attempt::Quiescent(reclaim::Advance::Idle) => (
                    reclaim::Advance::Idle,
                    if !live {
                        Deadline::Cancel
                    } else if !armed && status.is_inflight() {
                        Deadline::Progress
                    } else {
                        Deadline::Ensure
                    },
                ),
                transmit::Attempt::Invalid(error) => {
                    slot.state.fail(conn::Transmit::Invalid(error));
                    crate::client::conn::closing::Closing::apply(&mut slot.state.closing.state, Directive::reconnect(Reason::Transport));
                    handle.wake();
                    (reclaim::Advance::Idle, Deadline::None)
                }
                transmit::Attempt::Rejected(failure, advance) => {
                    slot.state.fail(conn::Transmit::Rejected(failure));
                    let error =
                        controller.rejected(slot.state.owner.attempt(), failure.into_error());
                    crate::client::conn::closing::Closing::apply(&mut slot.state.closing.state, Directive::from_submit(error));
                    handle.wake();
                    (advance, Deadline::None)
                }
            };
            update.apply(
                liveness, &slot.control, target,
                driver.driver_ref().clock().now(),
                <E::Timing as timing::Policy>::SEND_DEADLINE,
            );
            if bound && Self::ENABLED
                && !<<A::Wire as wire::Spec>::Send as send::Policy<A::Wire>>::Reclaim::RETAINS_DIRECT_INPUT
                && matches!(advance, reclaim::Advance::Ready)
            {
                Self::drain::<E, X>(app, slot, handle, queue, liveness, target, turn.reborrow(), driver);
            }

            if bound {
                refresh::inspect::<ID, A, E, X>(
                    app, slot, liveness, target,
                    driver.driver_ref().clock().now(),
                    driver,
                );
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, A> Policy<'w, 'd, ID, A> for request::Enabled
where
    A: app::Receive<'d, ID> + app::Lifecycle<'w, 'd, ID> + app::Requests<'d, ID>,
    A::Continuation: liveness::Inspection<'d, ID, A>,
{
    const ENABLED: bool = true;

    fn drain<E, X>(
        app: &mut A,
        slot: &mut engine::Slot<'w, 'd, ID, A>,
        handle: pending::Handle<'_, 'd, ID>,
        queue: metadata::Queue<'_, 'd, A::Send, (), credit::Ready<'d>, demand::Fallible, <A::Send as data::raw::Payload<'d>>::Position>,
        liveness: &mut liveness::State<'d, ID, <E::Transport as dope_net::Transport>::Prepared, X>,
        target: schedule::ready::Target<'d>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) where
        E: env::Spec<Wire = A::Wire>,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    {
        let key = slot.key();
        match slot.state.closing.status() {
            conn::CloseStatus::Closing(
                conn::ClosePhase::Finalized | conn::ClosePhase::Claimed,
                _,
            ) => {
                return;
            }
            conn::CloseStatus::Open | conn::CloseStatus::Closing(..) => {}
        }
        let wake = slot.io().wake_target();
        if <A::Continuation as liveness::Inspection<'d, ID, A>>::RESUMABLE
            && slot.state.work.resume_first()
            && !slot.is_discarded()
        {
            slot.state.work.drain();
            handle.wake();
            return;
        }
        let Some(conn) = slot.state.conn_mut() else {
            return;
        };
        let before = if <A::Continuation as liveness::Inspection<'d, ID, A>>::RESUMABLE {
            turn.reborrow().app().remaining()
        } else {
            0
        };
        let mut reqs = request::Turn::new(
            conn::Id::from_key(key),
            conn,
            queue,
            turn.reborrow().app(),
            wake,
            &mut *driver,
        );
        app.drain(&mut reqs);
        let (done, close) = reqs.finish();
        let served = <A::Continuation as liveness::Inspection<'d, ID, A>>::RESUMABLE
            && turn.reborrow().app().remaining() < before;
        slot.state.work.drained(
            done.contains(request::Flag::Waiting) || done.contains(request::Flag::Exhausted),
            served,
        );
        let queued = !queue.is_empty();
        let update = 'deadline: {
            let flow = match close {
                None => flow::Flow::Continue(()),
                Some(rule) => match State::apply(
                    &mut slot.state, rule,
                    &mut slot.control.engine.operations.lifecycle,
                    &mut slot.control.engine.operations.recv, &mut slot.control.terminal,
                    slot.control.engine.establish.ready_handle(),
                ) {
                    flow::Apply::Applied(flow) => flow,
                    flow::Apply::Sealed => {
                        handle.wake();
                        break 'deadline Deadline::Cancel;
                    }
                },
            };
            if done.contains(request::Flag::WriteShutdown) {
                slot.shutdown();
            }
            if done.contains(request::Flag::Exhausted) {
                slot.state.work.drain();
            }
            if close.is_some()
                || done.contains(request::Flag::WriteShutdown)
                || done.contains(request::Flag::Exhausted)
                || queued
            {
                handle.wake();
            }
            if matches!(flow, flow::Flow::Discarded(())) {
                break 'deadline Deadline::Cancel;
            }
            let status = slot.send_status();
            if slot.state.work.has_requests()
                || queued
                || status.is_inflight()
                || status.retention() == outcome::Retention::Held
                || status.is_closing()
            {
                Deadline::Ensure
            } else {
                Deadline::Cancel
            }
        };
        update.apply(
            liveness, &slot.control, target,
            driver.driver_ref().clock().now(),
            <E::Timing as timing::Policy>::SEND_DEADLINE,
        );
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, A> Policy<'w, 'd, ID, A> for request::Disabled
where
    A: app::Receive<'d, ID> + app::Lifecycle<'w, 'd, ID>,
    A: app::Application<'d, ID, Requests = request::Disabled>,
    A::Continuation: liveness::Inspection<'d, ID, A>,
{
}
