use crate::client::close::Request as _;
use dope_core::dope_sys::io::reactor::event::Report;

use dope_core::driver::{
    self,
    retained::flight,
    route::Identity,
    schedule::{self, clock},
};

use crate::{
    app::env,
    client::{
        self, app, attempt,
        close::{Capacity, Directive, Reason},
        conn::{
            self, claim, closing,
            engine::{
                self,
                liveness::{self, refresh},
                ops::{close, fail},
                transfer::send,
            },
        },
        deadline,
        side::mode::Mode,
    },
    network::{
        conn::{
            egress::{self, reserve::demand},
            event,
            pool::{outbound::AddressTable, pending, recv::storage::queue::Ops as _},
        },
        wire,
    },
};

pub(in crate::client) fn connected<'a, 'w, 'd: 'w, ID, N, S, E, X, F>(
    state: &mut engine::State<'w, 'd, ID, N, S, E, X, F>,
    target: schedule::ready::Target<'d>,
    mut resident: engine::Resident<'a, 'w, 'd, ID, N, E::Wire>,
    recv: engine::Receive<'a, 'w, 'd, ID, N, E::Wire>,
    addresses: &AddressTable<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    cycle: &engine::Drive<'d, ID>,
    owner: attempt::Id<'d, ID>,
    now: clock::Moment<'d>,
    flights: &flight::raw::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        N::Send,
        (),
        { client::IOV_CAP },
        demand::Fallible,
        Option<egress::flight::Lease<'d, { client::IOV_CAP }>>,
    >,
    runtime: &mut <E::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Connected<'w, 'd, E::Wire, ID, S::Receipt, S::Target>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Connected<
            'd,
            E::Transport,
            ID,
            <N as app::Application<'w, 'd, E::Wire, ID>>::Connect,
        >,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    let peer = 'connected: {
        let reason = match state
            .controller
            .connected(owner, driver.context().state_token())
        {
            Err(cause) => {
                <S::Error as attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>>::report(
                    cause,
                    attempt::Completion::reported(owner, &state.controller),
                    &mut state.app,
                    driver.context(),
                );
                Reason::Transport
            }
            Ok(attempt::Connection::Applied(peer)) => break 'connected peer,
            Ok(attempt::Connection::Stale) => Reason::Transport,
            Ok(attempt::Connection::Disabled | attempt::Connection::Retired) => {
                Reason::EndpointRetired
            }
            Ok(attempt::Connection::Exhausted) => {
                let connection = &mut **resident.get_mut();
                let rule = Directive::cut_final(Reason::Capacity(Capacity::IdentityExhausted));
                let claimed =
                    closing::Closing::apply(connection.state.closing.state.get_mut(), rule).phase
                        == conn::ClosePhase::Claimed;
                if matches!(
                    connection.state.closing.take_urgency(),
                    claim::Urgency::Immediate
                ) {
                    connection.control.discard();
                }
                if claimed {
                    return;
                }
                rule.reason()
            }
        };
        drop(close::close_entry::<true, _, _, _, _, _, _>(
            state, target, resident, recv, reason, flights, egress, runtime, pending, turn, driver,
        ));
        return;
    };
    if state.controller.is_pending() {
        cycle.activate();
    }
    let expiry = state.connection_lifetime.map(|ttl| now.clamp_add(ttl));
    if let Some(at) = expiry {
        state.liveness.arm_at(
            &resident.get().control,
            target,
            deadline::Fixed::Lifetime,
            at,
        );
    }
    let key = recv.rearm.key();
    let id = conn::Id::from_key(key);
    let ready = resident.get().control.io().wake_target();
    if resident.get().state.phase.is_some() {
        submitted::<true, _, _, _, _, _, _>(
            state, target, resident, recv, now, flights, egress, runtime, pending, turn, driver,
        );
        return;
    }
    let connection = &mut **resident.get_mut();
    let active = match <N::Continuation as app::resume::Mode<'w, 'd, E::Wire, N, ID>>::initialize(
        &state.app,
        &state.ingress,
        &mut connection.state.phase,
        now,
    ) {
        Ok(active) => active,
        Err(cause) => {
            <N::Failure as fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>>::fail(
                &mut state.controller,
                &mut state.app,
                owner,
                event::ConnectError::State(cause),
                driver.context(),
            );
            drop(close::close_entry::<false, _, _, _, _, _, _>(
                state,
                target,
                resident,
                recv,
                Reason::Transport,
                flights,
                egress,
                runtime,
                pending,
                turn,
                driver,
            ));
            return;
        }
    };
    let start = state.controller.activation(
        owner,
        peer,
        &connection.control,
        addresses,
        conn::Lifetime::new(id, expiry),
        ready,
    );
    match state.app.register(&start) {
        app::Admission::Attached => {}
        app::Admission::Rejected(rule) => {
            drop(start);
            let claimed = closing::Closing::apply(connection.state.closing.state.get_mut(), rule)
                .phase
                == conn::ClosePhase::Claimed;
            let urgency = connection.state.closing.take_urgency();
            if matches!(urgency, claim::Urgency::Immediate) {
                connection.control.discard();
            }
            pending.bound(key).wake();
            drop(connection.state.phase.take());
            if claimed || !matches!(urgency, claim::Urgency::Immediate) {
                submitted::<false, _, _, _, _, _, _>(
                    state, target, resident, recv, now, flights, egress, runtime, pending, turn,
                    driver,
                );
            } else if let Some(reason) = close::ready(&state.app, connection, driver.context()) {
                drop(close::close_entry::<true, _, _, _, _, _, _>(
                    state, target, resident, recv, reason, flights, egress, runtime, pending, turn,
                    driver,
                ));
            }
            return;
        }
    }
    {
        if matches!(
            connection.state.closing.state.get(),
            Some(packed) if matches!(packed.phase, conn::ClosePhase::Finalized | conn::ClosePhase::Claimed),
        ) {
            drop(start);
            submitted::<false, _, _, _, _, _, _>(
                state, target, resident, recv, now, flights, egress, runtime, pending, turn, driver,
            );
            return;
        }
        let (_, queue) = egress.lanes.bind_mut(key);
        state.app.connect(
            start,
            &mut active.conn.conn_state,
            &connection.state.closing,
            queue,
            driver.context(),
        );
    }
    observe(
        state, target, resident, recv, now, flights, egress, runtime, pending, turn, driver,
    );
}

fn observe<'a, 'w, 'd: 'w, ID, N, S, E, X, F>(
    state: &mut engine::State<'w, 'd, ID, N, S, E, X, F>,
    target: schedule::ready::Target<'d>,
    mut resident: engine::Resident<'a, 'w, 'd, ID, N, E::Wire>,
    recv: engine::Receive<'a, 'w, 'd, ID, N, E::Wire>,
    now: clock::Moment<'d>,
    flights: &flight::raw::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        N::Send,
        (),
        { client::IOV_CAP },
        demand::Fallible,
        Option<egress::flight::Lease<'d, { client::IOV_CAP }>>,
    >,
    runtime: &mut <E::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    let key = recv.rearm.key();
    let connection = &mut **resident.get_mut();
    if matches!(
        connection.state.closing.take_urgency(),
        claim::Urgency::Immediate
    ) {
        connection.control.discard();
        if let Some(reason) = close::ready(&state.app, connection, driver.context()) {
            drop(close::close_entry::<true, _, _, _, _, _, _>(
                state, target, resident, recv, reason, flights, egress, runtime, pending, turn,
                driver,
            ));
        }
    } else if connection.state.closing.is_closing() {
        pending.bound(key).wake();
        submitted::<false, _, _, _, _, _, _>(
            state, target, resident, recv, now, flights, egress, runtime, pending, turn, driver,
        );
    } else {
        submitted::<true, _, _, _, _, _, _>(
            state, target, resident, recv, now, flights, egress, runtime, pending, turn, driver,
        );
    }
}

fn submitted<'a, 'w, 'd: 'w, const DRAIN: bool, ID, N, S, E, X, F>(
    state: &mut engine::State<'w, 'd, ID, N, S, E, X, F>,
    target: schedule::ready::Target<'d>,
    mut resident: engine::Resident<'a, 'w, 'd, ID, N, E::Wire>,
    mut recv: engine::Receive<'a, 'w, 'd, ID, N, E::Wire>,
    now: clock::Moment<'d>,
    flights: &flight::raw::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        N::Send,
        (),
        { client::IOV_CAP },
        demand::Fallible,
        Option<egress::flight::Lease<'d, { client::IOV_CAP }>>,
    >,
    runtime: &mut <E::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    let key = recv.rearm.key();
    let queued = recv.storage.has_queued();
    let (lane, queue) = egress.lanes.bind_mut(key);
    <N::Requests as send::Policy<'w, 'd, E::Wire, ID, N>>::submit::<false, DRAIN, S, E, X>(
        &mut state.app,
        &mut state.controller,
        &mut **resident.get_mut(),
        pending.bound(key),
        queue,
        lane,
        &egress.flights,
        flights,
        &mut state.liveness,
        target,
        queued,
        turn.reborrow(),
        driver.context(),
    );
    if let Some(reason) = close::ready(&state.app, &**resident.get(), driver.context()) {
        let Some(pair) = close::close_entry::<true, _, _, _, _, _, _>(
            state, target, resident, recv, reason, flights, egress, runtime, pending, turn, driver,
        ) else {
            return;
        };
        (resident, recv) = pair;
    }
    if DRAIN {
        refresh::inspect::<ID, N, E, X>(
            &state.app,
            &**resident.get(),
            &mut state.liveness,
            target,
            now,
            driver.context(),
        );
        if let Some(reason) = close::ready(&state.app, &**resident.get(), driver.context()) {
            drop(close::close_entry::<true, _, _, _, _, _, _>(
                state, target, resident, recv, reason, flights, egress, runtime, pending, turn,
                driver,
            ));
        }
    }
}
