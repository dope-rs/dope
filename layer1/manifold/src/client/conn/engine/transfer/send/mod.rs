use crate::client::close::Request as _;
use dope_core::driver::retained::flight;
use dope_core::io::transfer::NonZero;
use dope_net::link::egress::data;
use o3::base::cell::region;

use dope_core::driver::{
    self,
    route::Identity,
    schedule::{self, ready},
};
use std::ops::ControlFlow;

use crate::client::conn::engine::{Bundle, Spec};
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
        session,
    },
    network::{
        conn::{
            egress::{
                self,
                storage::{Flights, Lease},
            },
            pool::{pending, send::sealed},
            setup::Native as _,
            slot::{
                transmit::{self, outcome},
                types::Access as _,
            },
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

type Sent<'w, 'd, P> = <<P as Spec<'w, 'd>>::App as app::Application<
    'w,
    'd,
    <P as Spec<'w, 'd>>::Wire,
    <P as Spec<'w, 'd>>::Id,
>>::Send;

pub(in crate::client) trait Policy<'w, 'd: 'w, P: Spec<'w, 'd>>:
    request::Mode
{
    fn drain(
        self,
        _: &P::App,
        _: &mut session::Connection<'w, 'd, P::Id, P::App, P::Wire>,
        _: &mut request::Requests<'_, '_, 'd, Sent<'w, 'd, P>, P::Id>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) -> request::State;
}

type Submission<'a, 'd, ID, B> = (
    pending::Handle<'a, 'd, ID>,
    &'a mut Option<Lease<'d, ID, { client::IOV_CAP }>>,
    engine::Queue<'a, 'd, B>,
    &'a Flights<'d, ID, { client::IOV_CAP }>,
    &'a flight::raw::Slots<'d, ID>,
);

pub(in crate::client::conn::engine) fn submit<'w, 'd: 'w, ID: Identity + 'd, N, S, E, X, F, W>(
    state: &mut engine::State<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    slot: &mut engine::Slot<'w, 'd, ID, N, W>,
    (handle, lane, queue, slots, flights): Submission<'_, 'd, ID, N::Send>,
    target: ready::Target<'d>,
    queued: bool,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::Local<'d>,
) where
    E: env::Spec<Wire = W>,
    W: wire::Spec + 'd,
    S: attempt::Retire<'d, E::Transport, ID>,
    N: app::Application<'w, 'd, W, ID>,
    N::Requests: Policy<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    let (control, (local, phase)) = slot;
    let fields = control.fields();
    let closing = fields.engine.is_closing();
    if !closing && !control.0.is_connected() {
        return;
    }
    if closing || local.closing.is_final() {
        let _ = gate::request(&state.app, control, &mut local.closing);
        return;
    }
    let key = fields.key;
    let (bound, urgency) = if let Some(active) = phase {
        if let Some(owner) = state.app.output() {
            let input =
                <N::Continuation as resume::Mode<'w, 'd, W, N, ID>>::input(&active.conn, queued);
            owner.prepare(app::Output {
                id: conn::Id::from_key(key),
                state: &mut active.conn.conn_state,
                close: &local.closing,
                queue,
                driver,
                input,
            });
        }
        (true, gate::take_urgency(control, &mut local.closing))
    } else {
        (false, claim::Urgency::Deferred)
    };
    if gate::request(&state.app, control, &mut local.closing).is_break() {
        return;
    }
    if matches!(urgency, claim::Urgency::Immediate) {
        handle.wake();
        return;
    }
    if local.closing.is_closing() {
        handle.wake();
    }
    let armed = control.send_status().is_inflight();
    let done = match sealed::submit_queue(control, lane, (queue, &()), slots, flights, driver) {
        ControlFlow::Break(done) => done,
        ControlFlow::Continue(prefix) => {
            release(queue, prefix, driver);
            transmit::Attempt::Reclaimed(queue.pending())
        }
    };
    let status = control.send_status();
    handle.wait_send::<E::Wire>(status.is_waiting());
    let live = local.work.has_requests()
        || !queue.is_empty()
        || status.is_inflight()
        || status.retention() == outcome::Retention::Held
        || status.is_closing();
    let progress = if live {
        Deadline::Progress
    } else {
        Deadline::Cancel
    };
    let (advance, update) = match done {
        transmit::Attempt::Runnable => {
            handle.wake();
            (reclaim::Advance::Idle, progress)
        }
        transmit::Attempt::Reclaimed(pending) => {
            if pending == egress::Pending::Present {
                handle.wake();
            }
            (reclaim::Advance::Ready, progress)
        }
        transmit::Attempt::Waiting | transmit::Attempt::Quiescent => (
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
                &mut local.closing.transmit,
                &mut local.closing.transmit_pending,
                conn::Transmit::Invalid(error),
            );
            conn::Closing::apply(
                local.closing.state.get_mut(),
                Directive::reconnect(Reason::Transport),
            );
            handle.wake();
            (reclaim::Advance::Idle, Deadline::None)
        }
        transmit::Attempt::Rejected(failure, advance) => {
            conn::Closing::record(
                &mut local.closing.transmit,
                &mut local.closing.transmit_pending,
                conn::Transmit::Rejected(failure),
            );
            let error = state
                .controller
                .rejected(local.owner.attempt(), failure.into_error());
            conn::Closing::apply(local.closing.state.get_mut(), Directive::from_submit(error));
            handle.wake();
            (advance, Deadline::None)
        }
    };
    let now = turn.clock().now();
    update.apply(
        &mut state.liveness,
        control,
        target,
        now,
        <E::Timing as timing::Policy>::SEND_DEADLINE,
    );
    if bound {
        if !W::SendStorage::<'w>::RETAINS_DIRECT_INPUT && matches!(advance, reclaim::Advance::Ready)
        {
            state.drain(slot, handle, queue, target, turn.reborrow(), driver);
        }
        refresh::inspect::<ID, N, E, X>(&state.app, slot, &mut state.liveness, target, now, driver);
    }
}

pub(super) fn release<'d, T: data::Payload<'d>>(
    queue: engine::Queue<'_, 'd, T>,
    bytes: NonZero,
    driver: &mut driver::Local<'d>,
) {
    let mut cursor = queue.acks(driver.region_token(), bytes);
    while let Some(body) = cursor.pop() {
        drop(body);
    }
}

impl<'w, 'd: 'w, P: Spec<'w, 'd>> Policy<'w, 'd, P> for request::Enabled
where
    P::App: app::Requests<'w, 'd, P::Wire, P::Id>,
{
    fn drain(
        self,
        app: &P::App,
        conn: &mut session::Connection<'w, 'd, P::Id, P::App, P::Wire>,
        requests: &mut request::Requests<'_, '_, 'd, Sent<'w, 'd, P>, P::Id>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) -> request::State {
        app::Requests::drain(app, conn, requests, token);
        requests.lane.state
    }
}

impl<'w, 'd: 'w, P: Spec<'w, 'd>> Policy<'w, 'd, P> for request::Disabled {
    fn drain(
        self,
        _: &P::App,
        _: &mut session::Connection<'w, 'd, P::Id, P::App, P::Wire>,
        _: &mut request::Requests<'_, '_, 'd, Sent<'w, 'd, P>, P::Id>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) -> request::State {
        match self {}
    }
}
