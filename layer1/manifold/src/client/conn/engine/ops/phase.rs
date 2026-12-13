use crate::client::close::Request as _;
use crate::client::conn::engine::ops::close::{gate, sealed::close_entry};
use dope_core::dope_sys::io::reactor::event::Report;

use dope_core::driver::{
    life,
    route::Identity,
    schedule::{self, clock, ready},
};

use crate::client::conn::engine::Bundle;
use crate::{
    app::env,
    client::{
        app::{self, resume},
        attempt,
        close::{Capacity, Directive, Reason},
        conn::{
            self, claim,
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
        conn::{event, pool::recv::storage::queue::Ops as _, setup::Native as _},
        wire,
    },
};

type Connected<'a, 'd, ID, T> = (
    &'a <T as dope_net::Transport>::Prepared,
    &'a engine::Drive<'d, ID>,
    attempt::Id<'d, ID>,
    clock::Moment<'d>,
);

pub(in crate::client) fn connected<'a, 'w, 'd: 'w, ID, N, S, E, X, F>(
    state: &mut engine::State<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    target: ready::Target<'d>,
    (mut resident, recv): engine::Selected<'a, 'w, 'd, ID, N, E::Wire>,
    (address, cycle, owner, now): Connected<'_, 'd, ID, E::Transport>,
    io: engine::Io<'_, 'w, 'd, ID, N::Send, E::Wire>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Connected<'w, 'd, E::Wire, ID, <S as attempt::Contract<'d, ID>>::Receipt, S::Target>,
    N::Requests: send::Policy<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    S: attempt::Connected<
            'd,
            E::Transport,
            ID,
            <N as app::Application<'w, 'd, E::Wire, ID>>::Connect,
        >,
    S: close::Finalize<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    let peer = 'connected: {
        let reason = match state
            .controller
            .connected(owner, driver.context().state_token())
        {
            Err(cause) => {
                <S as close::Finalize<'w, 'd, Bundle<ID, N, S, E, X, F>>>::report::<false>(
                    &state.controller,
                    cause,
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
                let (control, (local, _)) = resident.get_mut();
                let rule = Directive::cut_final(Reason::Capacity(Capacity::IdentityExhausted));
                let (claimed, _) = gate::apply(control, &mut local.closing, rule);
                if claimed {
                    return;
                }
                rule.reason()
            }
        };
        drop(close_entry::<true, _, _, _, _, _, _>(
            state,
            target,
            (resident, recv),
            reason,
            io,
            turn,
            driver,
        ));
        return;
    };
    if state.controller.is_pending() {
        cycle.activate();
    }
    let expiry = state.ttl.map(|ttl| now.clamp_add(ttl));
    if let Some(at) = expiry {
        state
            .liveness
            .arm_at(&resident.get().0, target, deadline::Fixed::Lifetime, at);
    }
    let key = recv.rearm.key();
    let id = conn::Id::from_key(key);
    let conn = resident.get_mut();
    let (control, (local, phase)) = conn;
    let ready = control.0.wake_target();
    if phase.is_some() {
        submitted::<true, _, _, _, _, _, _>(state, target, (resident, recv), now, io, turn, driver);
        return;
    }
    let active = match <N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::initialize(
        &state.app,
        &state.ingress,
        phase,
        now,
    ) {
        Ok(active) => active,
        Err(cause) => {
            <S as fail::Fail<'w, 'd, Bundle<ID, N, S, E, X, F>, N::Failure>>::fail(
                &mut state.controller,
                &mut state.app,
                owner,
                event::ConnectError::State(cause),
                driver.context(),
            );
            drop(close_entry::<false, _, _, _, _, _, _>(
                state,
                target,
                (resident, recv),
                Reason::Transport,
                io,
                turn,
                driver,
            ));
            return;
        }
    };
    let start =
        state
            .controller
            .activation(owner, peer, address, conn::Lifetime::new(id, expiry), ready);
    match state.app.register(&start) {
        app::Admission::Attached => {}
        app::Admission::Rejected(rule) => {
            drop(start);
            let (claimed, urgency) = gate::apply(control, &mut local.closing, rule);
            io.pending.bound(key).wake();
            drop(phase.take());
            if claimed || !matches!(urgency, claim::Urgency::Immediate) {
                submitted::<false, _, _, _, _, _, _>(
                    state,
                    target,
                    (resident, recv),
                    now,
                    io,
                    turn,
                    driver,
                );
            } else if let Some(reason) = gate::ready(&state.app, conn, driver.context()) {
                drop(close_entry::<true, _, _, _, _, _, _>(
                    state,
                    target,
                    (resident, recv),
                    reason,
                    io,
                    turn,
                    driver,
                ));
            }
            return;
        }
    }
    {
        if matches!(
            local.closing.state.get(),
            Some(packed) if matches!(packed.phase, conn::ClosePhase::Finalized | conn::ClosePhase::Claimed),
        ) {
            drop(start);
            submitted::<false, _, _, _, _, _, _>(
                state,
                target,
                (resident, recv),
                now,
                io,
                turn,
                driver,
            );
            return;
        }
        let (_, queue) = io.egress.lanes.bind_mut(key);
        state.app.connect(
            start,
            &mut active.conn.conn_state,
            &local.closing,
            queue,
            driver.context(),
        );
    }
    observe(state, target, (resident, recv), now, io, turn, driver);
}

fn observe<'a, 'w, 'd: 'w, ID, N, S, E, X, F>(
    state: &mut engine::State<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    target: ready::Target<'d>,
    (mut resident, recv): engine::Selected<'a, 'w, 'd, ID, N, E::Wire>,
    now: clock::Moment<'d>,
    io: engine::Io<'_, 'w, 'd, ID, N::Send, E::Wire>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Requests: send::Policy<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    S: attempt::Retire<'d, E::Transport, ID>,
    S: close::Finalize<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    let key = recv.rearm.key();
    let conn = resident.get_mut();
    let (control, (local, _)) = conn;
    if matches!(
        gate::take_urgency(control, &mut local.closing),
        claim::Urgency::Immediate
    ) {
        if let Some(reason) = gate::ready(&state.app, conn, driver.context()) {
            drop(close_entry::<true, _, _, _, _, _, _>(
                state,
                target,
                (resident, recv),
                reason,
                io,
                turn,
                driver,
            ));
        }
    } else if local.closing.is_closing() {
        io.pending.bound(key).wake();
        submitted::<false, _, _, _, _, _, _>(
            state,
            target,
            (resident, recv),
            now,
            io,
            turn,
            driver,
        );
    } else {
        submitted::<true, _, _, _, _, _, _>(state, target, (resident, recv), now, io, turn, driver);
    }
}

fn submitted<'a, 'w, 'd: 'w, const DRAIN: bool, ID, N, S, E, X, F>(
    state: &mut engine::State<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    target: ready::Target<'d>,
    (mut resident, mut recv): engine::Selected<'a, 'w, 'd, ID, N, E::Wire>,
    now: clock::Moment<'d>,
    mut io: engine::Io<'_, 'w, 'd, ID, N::Send, E::Wire>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Requests: send::Policy<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    S: attempt::Retire<'d, E::Transport, ID>,
    S: close::Finalize<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    let key = recv.rearm.key();
    let queued = recv.storage.has_queued();
    let (lane, queue) = io.egress.lanes.bind_mut(key);
    let handle = io.pending.bound(key);
    if DRAIN {
        state.drain(
            resident.get_mut(),
            handle,
            queue,
            target,
            turn.reborrow(),
            driver.context(),
        );
    }
    send::submit(
        state,
        resident.get_mut(),
        (handle, lane, queue, &io.egress.flights, io.flights),
        target,
        queued,
        turn.reborrow(),
        driver.context(),
    );
    if let Some(reason) = gate::ready(&state.app, resident.get(), driver.context()) {
        let Some(pair) = close_entry::<true, _, _, _, _, _, _>(
            state,
            target,
            (resident, recv),
            reason,
            io.reborrow(),
            turn,
            driver,
        ) else {
            return;
        };
        (resident, recv) = pair;
    }
    if DRAIN {
        refresh::inspect::<ID, N, E, X>(
            &state.app,
            resident.get(),
            &mut state.liveness,
            target,
            now,
            driver.context(),
        );
        if let Some(reason) = gate::ready(&state.app, resident.get(), driver.context()) {
            drop(close_entry::<true, _, _, _, _, _, _>(
                state,
                target,
                (resident, recv),
                reason,
                io,
                turn,
                driver,
            ));
        }
    }
}
