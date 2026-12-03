use crate::client::close::Request as _;
use dope_core::driver::retained::flight;

use dope_core::driver::{
    self,
    route::Identity,
    schedule::{self, ready},
};
use dope_net::link::egress::data;
use o3::depot::arena::pool::recycle;
use std::ops::ControlFlow;

use crate::{
    app::env,
    client::{
        self,
        app::{self, request, resume},
        attempt,
        close::{Directive, Reason},
        conn::{
            self, claim, closing,
            engine::{
                self,
                liveness::{self, refresh},
            },
        },
    },
    network::{
        conn::{
            egress::{
                self, credit,
                flight::{Entry, Lease},
                metadata,
                reserve::demand,
            },
            pool::{pending, send::submit_queue},
            slot::transmit::{self, outcome},
        },
        wire::{
            self,
            send::reclaim::{self, Policy as _},
        },
    },
    timing,
};

mod deadline;
pub(in crate::client) use deadline::Deadline;

pub(in crate::client) trait Policy<'w, 'd: 'w, W, ID: Identity + 'd, N>:
    request::Mode + Sized
where
    W: wire::Spec + 'd,
    N: app::Application<'w, 'd, W, ID, Requests = Self>,
    N::Continuation: resume::Mode<'w, 'd, W, N, ID>,
{
    fn drain<E, X>(
        self,
        _: &mut N,
        _: &mut engine::Slot<'w, 'd, ID, N, W>,
        _: pending::Handle<'_, 'd, ID>,
        _: metadata::Queue<
            '_,
            'd,
            N::Send,
            (),
            credit::Ready<'d>,
            demand::Fallible,
            <N::Send as data::raw::Payload<'d>>::Position,
        >,
        _: &mut liveness::State<'d, ID, <E::Transport as dope_net::Transport>::Prepared, X>,
        _: ready::Target<'d>,
        _: schedule::Turn<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) where
        E: env::Spec<Wire = W>,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>;

    fn finish<S, E, X>(
        app: &mut N,
        control: &mut S,
        slot: &mut engine::Slot<'w, 'd, ID, N, W>,
        flights: &flight::raw::Slots<'d, ID>,
        handle: pending::Handle<'_, 'd, ID>,
        liveness: &mut liveness::State<'d, ID, <E::Transport as dope_net::Transport>::Prepared, X>,
        target: ready::Target<'d>,
        driver: &mut driver::Local<'d>,
    ) where
        S: attempt::Control<'d, E::Transport, ID>,
        E: env::Spec<Wire = W>,
        E::Transport: dope_net::Transport,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    {
        if let Some(rule) = app.take_close(conn::Id::from_key(slot.key())) {
            slot.control.io().wake_target().wake();
            closing::Closing::apply(slot.state.closing.state.get_mut(), rule);
            if matches!(slot.state.closing.take_urgency(), claim::Urgency::Immediate) {
                slot.control.discard();
            }
        }
        let done = transmit::finish(&mut slot.control, flights, driver);
        handle.wait_send(slot.send_status().is_waiting());
        let update = match done {
            transmit::Finalize::Armed(()) => Deadline::Ensure,
            transmit::Finalize::Settled | transmit::Finalize::Abandoned => Deadline::Cancel,
            transmit::Finalize::Rejected(failure) => {
                conn::Closing::record(
                    &mut slot.state.closing.transmit,
                    &mut slot.state.closing.transmit_pending,
                    conn::Transmit::Rejected(failure),
                );
                let error = control.rejected(slot.state.owner.attempt(), failure.into_error());
                closing::Closing::apply(
                    slot.state.closing.state.get_mut(),
                    Directive::from_submit(error),
                );
                Deadline::Cancel
            }
        };
        if !matches!(
            slot.state.closing.status(),
            conn::CloseStatus::Closing(conn::ClosePhase::Finalized | conn::ClosePhase::Claimed, _),
        ) {
            update.apply(
                liveness,
                &slot.control,
                target,
                driver.driver_ref().clock().now(),
                <E::Timing as timing::Policy>::SEND_DEADLINE,
            );
        }
    }

    fn submit<const SENT: bool, const DRAIN: bool, S, E, X>(
        app: &mut N,
        control: &mut S,
        slot: &mut engine::Slot<'w, 'd, ID, N, W>,
        handle: pending::Handle<'_, 'd, ID>,
        queue: metadata::Queue<
            '_,
            'd,
            N::Send,
            (),
            credit::Ready<'d>,
            demand::Fallible,
            <N::Send as data::raw::Payload<'d>>::Position,
        >,
        lane: &mut Option<Lease<'d, { client::IOV_CAP }>>,
        slots: &recycle::Store<Entry<{ client::IOV_CAP }>>,
        flights: &flight::raw::Slots<'d, ID>,
        liveness: &mut liveness::State<'d, ID, <E::Transport as dope_net::Transport>::Prepared, X>,
        target: ready::Target<'d>,
        queued: bool,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) where
        S: attempt::Control<'d, E::Transport, ID>,
        E: env::Spec<Wire = W>,
        E::Transport: dope_net::Transport,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    {
        let key = slot.key();
        'submit: {
            {
                let drain = if SENT {
                    if let Some(active) = &mut slot.state.phase {
                        let pending =
                            if queue.is_empty() && !slot.control.send_status().is_closing() {
                                egress::Pending::Absent
                            } else {
                                egress::Pending::Present
                            };
                        app.sent(conn::Id::from_key(key), pending, driver.state_token());
                        if <N::Continuation as resume::Mode<'w, 'd, W, N, ID>>::wake(
                            &mut active.conn,
                        ) {
                            if !slot.control.io().is_closing() {
                                slot.state.work.request_next();
                            }
                            handle.wake();
                        }
                        true
                    } else {
                        false
                    }
                } else {
                    DRAIN
                };
                if drain && let Some(request) = Self::ENABLED {
                    Self::drain::<E, X>(
                        request,
                        app,
                        slot,
                        handle,
                        queue,
                        liveness,
                        target,
                        turn.reborrow(),
                        driver,
                    );
                }
            }
            if slot.io().is_closing() {
                if let Some(rule) = app.take_close(conn::Id::from_key(key)) {
                    slot.control.io().wake_target().wake();
                    closing::Closing::apply(slot.state.closing.state.get_mut(), rule);
                    if matches!(slot.state.closing.take_urgency(), claim::Urgency::Immediate) {
                        slot.control.discard();
                    }
                }
                break 'submit;
            }
            if !slot.io().is_connected() {
                break 'submit;
            }
            let urgency = if matches!(
                slot.state.closing.status(),
                conn::CloseStatus::Closing(
                    conn::ClosePhase::Finalized | conn::ClosePhase::Claimed,
                    _
                ),
            ) {
                claim::Urgency::Deferred
            } else if let Some(active) = &mut slot.state.phase {
                let input = <N::Continuation as resume::Mode<'w, 'd, W, N, ID>>::input(
                    &active.conn,
                    queued,
                );
                app.flush(
                    conn::Id::from_key(key),
                    &mut active.conn.conn_state,
                    &slot.state.closing,
                    slot.control.io().wake_target(),
                    queue,
                    driver,
                    input,
                    slot.control.wire(),
                );
                let urgency = slot.state.closing.take_urgency();
                if matches!(urgency, claim::Urgency::Immediate) {
                    slot.control.discard();
                }
                urgency
            } else {
                claim::Urgency::Deferred
            };
            if let Some(rule) = app.take_close(conn::Id::from_key(key)) {
                slot.control.io().wake_target().wake();
                let claimed = closing::Closing::apply(slot.state.closing.state.get_mut(), rule)
                    .phase
                    == conn::ClosePhase::Claimed;
                let urgency = slot.state.closing.take_urgency();
                if matches!(urgency, claim::Urgency::Immediate) {
                    slot.control.discard();
                }
                if claimed || matches!(urgency, claim::Urgency::Immediate) {
                    break 'submit;
                }
            }
            if matches!(urgency, claim::Urgency::Immediate) {
                handle.wake();
                break 'submit;
            }
            if matches!(
                slot.state.closing.status(),
                conn::CloseStatus::Closing(
                    conn::ClosePhase::Finalized | conn::ClosePhase::Claimed,
                    _
                ),
            ) {
                break 'submit;
            }
            let bound = slot.state.phase.is_some();
            if slot.state.closing.is_closing() {
                handle.wake();
            }
            let armed = slot.send_status().is_inflight();
            let done = match submit_queue(&mut slot.control, lane, queue, slots, flights, driver) {
                ControlFlow::Break(done) => done,
                ControlFlow::Continue((advance, head, mut bytes)) => {
                    let mut cursor = Some(head);
                    let (native, _) = driver.regions_mut();
                    let account = credit::Lane::new(queue).account();
                    while let Some(body) =
                        queue.acknowledge(account, &mut cursor, &mut bytes, native)
                    {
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
                    conn::Closing::record(
                        &mut slot.state.closing.transmit,
                        &mut slot.state.closing.transmit_pending,
                        conn::Transmit::Invalid(error),
                    );
                    closing::Closing::apply(
                        slot.state.closing.state.get_mut(),
                        Directive::reconnect(Reason::Transport),
                    );
                    handle.wake();
                    (reclaim::Advance::Idle, Deadline::None)
                }
                transmit::Attempt::Rejected(failure, advance) => {
                    conn::Closing::record(
                        &mut slot.state.closing.transmit,
                        &mut slot.state.closing.transmit_pending,
                        conn::Transmit::Rejected(failure),
                    );
                    let error = control.rejected(slot.state.owner.attempt(), failure.into_error());
                    closing::Closing::apply(
                        slot.state.closing.state.get_mut(),
                        Directive::from_submit(error),
                    );
                    handle.wake();
                    (advance, Deadline::None)
                }
            };
            update.apply(
                liveness,
                &slot.control,
                target,
                driver.driver_ref().clock().now(),
                <E::Timing as timing::Policy>::SEND_DEADLINE,
            );
            if bound
                && let Some(request) = Self::ENABLED
                && !W::Reclaim::RETAINS_DIRECT_INPUT
                && matches!(advance, reclaim::Advance::Ready)
            {
                Self::drain::<E, X>(
                    request,
                    app,
                    slot,
                    handle,
                    queue,
                    liveness,
                    target,
                    turn.reborrow(),
                    driver,
                );
            }

            if bound {
                refresh::inspect::<ID, N, E, X>(
                    app,
                    slot,
                    liveness,
                    target,
                    driver.driver_ref().clock().now(),
                    driver,
                );
            }
        }
    }
}

impl<'w, 'd: 'w, W, ID: Identity + 'd, N> Policy<'w, 'd, W, ID, N> for request::Enabled
where
    W: wire::Spec + 'd,
    N: app::Requests<'w, 'd, W, ID>,
    N::Continuation: resume::Mode<'w, 'd, W, N, ID>,
{
    fn drain<E, X>(
        self,
        app: &mut N,
        slot: &mut engine::Slot<'w, 'd, ID, N, W>,
        handle: pending::Handle<'_, 'd, ID>,
        queue: metadata::Queue<
            '_,
            'd,
            N::Send,
            (),
            credit::Ready<'d>,
            demand::Fallible,
            <N::Send as data::raw::Payload<'d>>::Position,
        >,
        liveness: &mut liveness::State<'d, ID, <E::Transport as dope_net::Transport>::Prepared, X>,
        target: ready::Target<'d>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) where
        E: env::Spec<Wire = W>,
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
        if <N::Continuation as resume::Mode<'w, 'd, W, N, ID>>::RESUMABLE
            && slot.state.work.resume_first()
            && !slot.io().is_discarded()
        {
            slot.state.work.drain();
            handle.wake();
            return;
        }
        let Some(active) = &mut slot.state.phase else {
            return;
        };
        let before = if <N::Continuation as resume::Mode<'w, 'd, W, N, ID>>::RESUMABLE {
            turn.reborrow().app().remaining()
        } else {
            0
        };
        let (region, token) = driver.regions_mut();
        let mut requests = request::Requests {
            connection: conn::Id::from_key(key),
            queue,
            work: turn.reborrow().app(),
            wake,
            region,
            state: request::State::EMPTY,
            close: None,
        };
        app.drain(&mut active.conn, &mut requests, token);
        if !requests.state.contains(request::Flag::Waiting) {
            credit::Lane::new(queue).cancel(requests.region);
        }
        let served = <N::Continuation as resume::Mode<'w, 'd, W, N, ID>>::RESUMABLE
            && turn.reborrow().app().remaining() < before;
        slot.state.work.drained(
            requests.state.contains(request::Flag::Waiting)
                || requests.state.contains(request::Flag::Exhausted),
            served,
        );
        let queued = !queue.is_empty();
        let update = 'deadline: {
            let urgency = match requests.close {
                None => claim::Urgency::Deferred,
                Some(rule) => {
                    let claimed = closing::Closing::apply(slot.state.closing.state.get_mut(), rule)
                        .phase
                        == conn::ClosePhase::Claimed;
                    let urgency = slot.state.closing.take_urgency();
                    if matches!(urgency, claim::Urgency::Immediate) {
                        slot.control.discard();
                    }
                    if claimed {
                        handle.wake();
                        break 'deadline Deadline::Cancel;
                    }
                    urgency
                }
            };
            if requests.state.contains(request::Flag::WriteShutdown) {
                slot.shutdown();
            }
            if requests.state.contains(request::Flag::Exhausted) {
                slot.state.work.drain();
            }
            if requests.close.is_some()
                || requests.state.contains(request::Flag::WriteShutdown)
                || requests.state.contains(request::Flag::Exhausted)
                || queued
            {
                handle.wake();
            }
            if matches!(urgency, claim::Urgency::Immediate) {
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
            liveness,
            &slot.control,
            target,
            driver.driver_ref().clock().now(),
            <E::Timing as timing::Policy>::SEND_DEADLINE,
        );
    }
}

impl<'w, 'd: 'w, W, ID: Identity + 'd, N> Policy<'w, 'd, W, ID, N> for request::Disabled
where
    W: wire::Spec + 'd,
    N: app::Application<'w, 'd, W, ID, Requests = request::Disabled>,
    N::Continuation: resume::Mode<'w, 'd, W, N, ID>,
{
    fn drain<E, X>(
        self,
        _: &mut N,
        _: &mut engine::Slot<'w, 'd, ID, N, W>,
        _: pending::Handle<'_, 'd, ID>,
        _: metadata::Queue<
            '_,
            'd,
            N::Send,
            (),
            credit::Ready<'d>,
            demand::Fallible,
            <N::Send as data::raw::Payload<'d>>::Position,
        >,
        _: &mut liveness::State<'d, ID, <E::Transport as dope_net::Transport>::Prepared, X>,
        _: ready::Target<'d>,
        _: schedule::Turn<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) where
        E: env::Spec<Wire = W>,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    {
        match self {}
    }
}
