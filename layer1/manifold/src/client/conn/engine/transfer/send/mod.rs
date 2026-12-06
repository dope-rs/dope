use crate::client::close::Request as _;
use crate::network::conn::egress::metadata::pool::store::index::Index;
use dope_core::driver::retained::flight;
use dope_core::io::transfer::Len;
use dope_net::link::egress::data;

use dope_core::driver::{
    self,
    route::Identity,
    schedule::{self, ready},
};
use o3::depot::arena::pool::recycle;
use std::ops::ControlFlow;

use crate::{
    app::env,
    client::{
        self,
        app::{self, Prepare as _, request, resume},
        attempt,
        close::{Directive, Reason},
        conn::{
            self, claim,
            engine::{
                self,
                liveness::{self, refresh},
                ops::close::gate,
            },
        },
    },
    network::{
        conn::{
            egress::{
                credit,
                storage::{Entry, Lease},
            },
            pool::{pending, send},
            slot::transmit::{self, outcome},
        },
        wire::{
            self,
            send::reclaim::{self, Proof as _},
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
{
    fn drain<E, X, S, F>(
        self,
        _: &mut engine::State<'w, 'd, ID, N, S, E, X, F>,
        _: &mut engine::Slot<'w, 'd, ID, N, W>,
        _: (pending::Handle<'_, 'd, ID>, engine::Queue<'_, 'd, N::Send>),
        _: ready::Target<'d>,
        _: schedule::Turn<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) where
        E: env::Spec<Wire = W>,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>;
}

type Submission<'a, 'd, ID, B> = (
    pending::Handle<'a, 'd, ID>,
    &'a mut Option<Lease<'d, { client::IOV_CAP }>>,
    engine::Queue<'a, 'd, B>,
    &'a recycle::Store<Entry<'d, { client::IOV_CAP }>>,
    &'a flight::raw::Slots<'d, ID>,
);

pub(in crate::client::conn::engine) fn submit<'w, 'd: 'w, ID: Identity + 'd, N, S, E, X, F, W>(
    state: &mut engine::State<'w, 'd, ID, N, S, E, X, F>,
    slot: &mut engine::Slot<'w, 'd, ID, N, W>,
    (handle, lane, queue, slots, flights): Submission<'_, 'd, ID, N::Send>,
    target: ready::Target<'d>,
    queued: bool,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::Local<'d>,
) where
    E: env::Spec<Wire = W>,
    W: wire::Spec + 'd,
    S: attempt::Control<'d, E::Transport, ID>,
    N: app::Application<'w, 'd, W, ID>,
    N::Requests: Policy<'w, 'd, W, ID, N>,
    X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    let closing = slot.io().is_closing();
    if !closing && !slot.io().is_connected() {
        return;
    }
    if closing
        || matches!(
            slot.state.closing.status(),
            conn::CloseStatus::Closing(conn::ClosePhase::Finalized | conn::ClosePhase::Claimed, _),
        )
    {
        let _ = gate::request(&state.app, &mut slot.control, &mut slot.state.closing);
        return;
    }
    let key = slot.key();
    let (bound, urgency) = if let Some(active) = &mut slot.state.phase {
        if let Some(owner) = state.app.output() {
            let input =
                <N::Continuation as resume::Mode<'w, 'd, W, N, ID>>::input(&active.conn, queued);
            owner.prepare(app::Output {
                id: conn::Id::from_key(key),
                state: &mut active.conn.conn_state,
                close: &slot.state.closing,
                queue,
                driver,
                input,
            });
        }
        (
            true,
            gate::take_urgency(&mut slot.control, &mut slot.state.closing),
        )
    } else {
        (false, claim::Urgency::Deferred)
    };
    if gate::request(&state.app, &mut slot.control, &mut slot.state.closing).is_break() {
        return;
    }
    if matches!(urgency, claim::Urgency::Immediate) {
        handle.wake();
        return;
    }
    if slot.state.closing.is_closing() {
        handle.wake();
    }
    let armed = slot.send_status().is_inflight();
    let done = match send::raw::submit_queue(&mut slot.control, lane, queue, slots, flights, driver)
    {
        ControlFlow::Break(done) => done,
        ControlFlow::Continue((advance, head, bytes)) => {
            release(queue, head, bytes, driver);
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
        transmit::Attempt::Waiting | transmit::Attempt::Quiescent(reclaim::Advance::Idle) => (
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
            conn::Closing::apply(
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
            let error = state
                .controller
                .rejected(slot.state.owner.attempt(), failure.into_error());
            conn::Closing::apply(
                slot.state.closing.state.get_mut(),
                Directive::from_submit(error),
            );
            handle.wake();
            (advance, Deadline::None)
        }
    };
    update.apply(
        &mut state.liveness,
        &slot.control,
        target,
        driver.driver_ref().clock().now(),
        <E::Timing as timing::Policy>::SEND_DEADLINE,
    );
    if bound
        && !W::SendStorage::<'w>::RETAINS_DIRECT_INPUT
        && matches!(advance, reclaim::Advance::Ready)
    {
        state.drain(slot, handle, queue, target, turn.reborrow(), driver);
    }

    if bound {
        refresh::inspect::<ID, N, E, X>(
            &state.app,
            slot,
            &mut state.liveness,
            target,
            driver.driver_ref().clock().now(),
            driver,
        );
    }
}

pub(super) fn release<'d, T: data::raw::Payload<'d>>(
    queue: engine::Queue<'_, 'd, T>,
    head: Index<'d>,
    mut bytes: Len,
    driver: &mut driver::Local<'d>,
) {
    let mut cursor = Some(head);
    let token = driver.region_token();
    let account = credit::Lane::new(queue).account();
    while let Some(body) = queue.acknowledge(account, &mut cursor, &mut bytes, token) {
        drop(body);
    }
}

impl<'w, 'd: 'w, W, ID: Identity + 'd, N> Policy<'w, 'd, W, ID, N> for request::Enabled
where
    W: wire::Spec + 'd,
    N: app::Requests<'w, 'd, W, ID>,
{
    fn drain<E, X, S, F>(
        self,
        state: &mut engine::State<'w, 'd, ID, N, S, E, X, F>,
        slot: &mut engine::Slot<'w, 'd, ID, N, W>,
        (handle, queue): (pending::Handle<'_, 'd, ID>, engine::Queue<'_, 'd, N::Send>),
        target: ready::Target<'d>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) where
        E: env::Spec<Wire = W>,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    {
        let app = &mut state.app;
        let liveness = &mut state.liveness;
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
            && slot.state.work.has_priority()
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
                    let (claimed, urgency) =
                        gate::apply(&mut slot.control, &mut slot.state.closing, rule);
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
{
    fn drain<E, X, S, F>(
        self,
        _: &mut engine::State<'w, 'd, ID, N, S, E, X, F>,
        _: &mut engine::Slot<'w, 'd, ID, N, W>,
        _: (pending::Handle<'_, 'd, ID>, engine::Queue<'_, 'd, N::Send>),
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
