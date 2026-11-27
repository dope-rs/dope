use std::marker;

use dope_core::{
    driver::{self, route::Identity, schedule::{self, clock}},
    io::socket,
};
use o3::{base::time::Positive, mem::rc};

use crate::{
    app::env,
    client::{
        app::{self, admit::Dispatch as _, connect::{Full, Peer}},
        attempt,
        close::Reason,
        conn::{
            self, State, closing, flow, state,
            engine::{self, drive::cycle, liveness},
        },
        deadline,
        side::mode::Mode,
    },
    network::connection::{egress, pool::{outbound::AddressTable, pending}},
};

pub(super) enum Disposition<F> {
    Active,
    Closing,
    Discarded,
    Retire(Reason),
    Exhausted,
    Failed(rc::Error),
    Rejected(F),
}

impl<F> Disposition<F> {
    fn attached<'w, 'd: 'w, ID, A>(
        slot: &mut engine::Slot<'w, 'd, ID, A>,
        handle: pending::Handle<'_, 'd, ID>,
    ) -> Self
    where
        ID: Identity + 'd,
        A: app::Application<'d, ID>,
    {
        match State::reconcile(
            &mut slot.state, (),
            &mut slot.control.engine.operations.lifecycle,
            &mut slot.control.engine.operations.recv, &mut slot.control.terminal,
            slot.control.engine.establish.ready_handle(),
        ) {
            flow::Flow::Continue(()) if slot.state.closing.is_closing() => {
                handle.wake();
                Self::Closing
            }
            flow::Flow::Continue(()) => Self::Active,
            flow::Flow::Discarded(()) => Self::Discarded,
        }
    }
}

pub(super) trait Phase<'w, 'd: 'w, ID, A, S, E, X>
where
    ID: Identity + 'd,
    A: app::Receive<'d, ID> + app::Lifecycle<'w, 'd, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    type Addr;

    fn peer(
        addresses: &AddressTable<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
        slot: &engine::Slot<'w, 'd, ID, A>,
    ) -> Self::Addr;

    fn connected(
        context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
        slot: &mut engine::Slot<'w, 'd, ID, A>,
        queue: egress::Queue<'_, 'd, A::Send>,
        handle: pending::Handle<'_, 'd, ID>,
        control: &cycle::Cycle<'d, ID>,
        lifetime: Option<Positive>,
        owner: attempt::Id<'d, ID>,
        peer: Self::Addr,
        now: clock::Moment<'d>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> Disposition<S::Error>;
}

impl<'w, 'd: 'w, ID, A, S, E, X> Phase<'w, 'd, ID, A, S, E, X> for Full
where
    ID: Identity + 'd,
    A: app::Receive<'d, ID>
        + app::Lifecycle<'w, 'd, ID, Connect = Full>
        + app::Connected<'d, ID>,
    S: attempt::Connected<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    type Addr = socket::Addr;

    fn peer(
        addresses: &AddressTable<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
        slot: &engine::Slot<'w, 'd, ID, A>,
    ) -> Self::Addr {
        socket::Addr::copy_from(addresses.prepared(slot))
    }

    fn connected(
        context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
        slot: &mut engine::Slot<'w, 'd, ID, A>,
        queue: egress::Queue<'_, 'd, A::Send>,
        handle: pending::Handle<'_, 'd, ID>,
        control: &cycle::Cycle<'d, ID>,
        lifetime: Option<Positive>,
        owner: attempt::Id<'d, ID>,
        peer: Self::Addr,
        now: clock::Moment<'d>,
        _turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> Disposition<S::Error> {
        match context.controller.connected(owner, driver.state_token()) {
            Err(cause) => return Disposition::Rejected(cause),
            Ok(attempt::Connection::Applied(())) => {}
            Ok(attempt::Connection::Stale) => return Disposition::Retire(Reason::Transport),
            Ok(attempt::Connection::Disabled | attempt::Connection::Retired) => {
                return Disposition::Retire(Reason::EndpointRetired);
            }
            Ok(attempt::Connection::Exhausted) => return Disposition::Exhausted,
        }
        if context.controller.is_pending() {
            control.activate();
        }
        let expiry = lifetime.map(|ttl| now.clamp_add(ttl));
        if let Some(at) = expiry {
            context.liveness.arm_at(
                &slot.control, context.target, deadline::Fixed::Lifetime, at,
            );
        }
        let receipt = attempt::Completion::reported(owner, context.controller);
        let start = conn::Activation::new(
            &receipt, conn::Id::from_key(slot.key()), slot.io().wake_target(),
        );
        if slot.state.phase.is_some() {
            return Disposition::Active;
        }
        let conn = match context.app.try_conn() {
            Ok(conn) => conn,
            Err(error) => return Disposition::Failed(error),
        };
        match A::Activation::admit(context.app, &start) {
            app::Admission::Attached => {}
            app::Admission::Rejected(rule) => {
                let flow = State::apply(
                    &mut slot.state, rule,
                    &mut slot.control.engine.operations.lifecycle,
                    &mut slot.control.engine.operations.recv, &mut slot.control.terminal,
                    slot.control.engine.establish.ready_handle(),
                );
                handle.wake();
                return match flow {
                    flow::Apply::Applied(flow::Flow::Continue(())) | flow::Apply::Sealed => {
                        Disposition::Closing
                    }
                    flow::Apply::Applied(flow::Flow::Discarded(())) => Disposition::Discarded,
                };
            }
        }
        let id = conn::Id::from_key(slot.key());
        let ready = slot.io().wake_target();
        let state = &mut slot.state;
        let active = state.phase.insert(state::Attached { conn, last_recv: now });
        if matches!(closing::Callback::new(&state.closing), closing::Callback::Sealed) {
            return Disposition::Closing;
        }
        app::Connected::connected(
            context.app,
            attempt::Completion::reported(start.attempt(), context.controller),
            peer,
            conn::Established::new(
                state::ActiveMut::<ID, A::Wire, A::Conn, crate::client::side::Primary<'d, ID>> {
                    id, active, closing: &mut state.closing, ready, spec: marker::PhantomData,
                },
                expiry,
            ),
            queue,
            driver,
        );
        Disposition::attached::<ID, A>(slot, handle)
    }
}

impl<'w, 'd: 'w, ID, A, S, E, X> Phase<'w, 'd, ID, A, S, E, X> for Peer
where
    ID: Identity + 'd,
    A: app::Receive<'d, ID>
        + app::Lifecycle<'w, 'd, ID, Connect = Peer>
        + app::Peer<'d, ID, Addr = <S as attempt::Peer<'d, <E as env::Spec>::Transport, ID>>::Target>,
    S: attempt::Peer<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    type Addr = ();

    fn peer(
        _: &AddressTable<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
        _: &engine::Slot<'w, 'd, ID, A>,
    ) {}

    fn connected(
        context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
        slot: &mut engine::Slot<'w, 'd, ID, A>,
        queue: egress::Queue<'_, 'd, A::Send>,
        handle: pending::Handle<'_, 'd, ID>,
        control: &cycle::Cycle<'d, ID>,
        lifetime: Option<Positive>,
        owner: attempt::Id<'d, ID>,
        (): (),
        now: clock::Moment<'d>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> Disposition<S::Error> {
        let peer = match context.controller.attach(owner, driver.state_token()) {
            attempt::Connection::Applied(peer) => peer,
            attempt::Connection::Stale => return Disposition::Retire(Reason::Transport),
            attempt::Connection::Disabled | attempt::Connection::Retired => {
                return Disposition::Retire(Reason::EndpointRetired);
            }
            attempt::Connection::Exhausted => return Disposition::Exhausted,
        };
        if context.controller.is_pending() {
            control.activate();
        }
        if let Some(at) = lifetime.map(|ttl| now.clamp_add(ttl)) {
            context.liveness.arm_at(
                &slot.control, context.target, deadline::Fixed::Lifetime, at,
            );
        }
        if slot.state.phase.is_some() {
            return Disposition::Active;
        }
        let conn = match context.app.try_conn() {
            Ok(conn) => conn,
            Err(error) => return Disposition::Failed(error),
        };
        let id = conn::Id::from_key(slot.key());
        let ready = slot.io().wake_target();
        let state = &mut slot.state;
        let active = state.phase.insert(state::Attached { conn, last_recv: now });
        if matches!(closing::Callback::new(&state.closing), closing::Callback::Sealed) {
            return Disposition::Closing;
        }
        app::Peer::connected(
            context.app, peer,
            conn::Ctx::new(
                state::ActiveMut::<ID, A::Wire, A::Conn, crate::client::side::Primary<'d, ID>> {
                    id, active, closing: &mut state.closing, ready, spec: marker::PhantomData,
                },
                turn.app(),
            ),
            queue, driver,
        );
        Disposition::attached::<ID, A>(slot, handle)
    }
}
