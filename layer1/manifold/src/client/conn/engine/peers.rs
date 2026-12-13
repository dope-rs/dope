use crate::client::conn::engine::ops::close::{gate, sealed::close_entry};
use crate::client::conn::engine::{
    Bundle, Input, RecvStore, Spec, State,
    drive::policy::finish,
    liveness::{self, Links},
    ops::close,
    transfer::{receiver, send},
};
use crate::client::session::Observation as _;
use crate::{
    app::env,
    client::{
        app::{self, resume::Mode},
        attempt,
        close::{Directive, Request as _},
        conn,
        side::mode,
    },
    network::{
        conn::{
            event,
            pool::{
                self,
                recv::{
                    controls::{self, Control},
                    delivery, reserve,
                    storage::{self, queue::Ops as _},
                },
            },
            slot::types::Access as _,
        },
        wire::{
            self,
            receive::{Policy, publish::Policy as _},
        },
    },
    service::bindings::failures::{self, end},
};
use dope_core::{
    dope_sys::io::reactor::event::{Report, kind},
    driver::{
        life,
        route::{self, Identity},
        schedule::{self, ready},
    },
    io::event::Member,
    io::event::{Entry, Item},
};
use o3::mem::slot;
use std::{mem::MaybeUninit, ops::ControlFlow};

pub(in crate::client) struct Peers<'w, 'd: 'w, P: Spec<'w, 'd>> {
    pub(super) links: Links<'w, 'd, P::Id, P::App, P::Env>,
    pub(super) state: State<'w, 'd, P>,
}

impl<'w, 'd, ID: Identity + 'd, N, S, E, X, F> Peers<'w, 'd, Bundle<ID, N, S, E, X, F>>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    S: attempt::Retire<'d, E::Transport, ID>,
    X: mode::Mode<'d, ID>,
{
    pub(in crate::client) fn flush_recv(
        &mut self,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let pool = &mut self.links.pool;
        let work = turn.maint();
        let Some(passes) = pool.retry_recv(work) else {
            return;
        };
        if let Err(((mut resident, recv), cause)) =
            storage::flush(&mut pool.slab, &pool.flights, work, passes, driver)
        {
            let (_, (state, _)) = resident.get_mut();
            let error = self.state.controller.rejected(state.owner.attempt(), cause);
            conn::Closing::apply(
                state.closing.state.get_mut(),
                Directive::from_receive(event::ParkError::Submit(error)),
            );
            pool.pending.bound(recv.rearm.key()).wake();
        }
    }
}

impl<'w, 'd, ID: Identity + 'd, N, S, E, X, F> Peers<'w, 'd, Bundle<ID, N, S, E, X, F>>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    S: attempt::Retire<'d, E::Transport, ID>,
    X: mode::Mode<'d, ID>,
    S: close::Finalize<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    N::Requests: send::Policy<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    F: failures::Source<N>,
    F::Sink: end::Sink<'w, 'd, E::Wire, ID>,
    <<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Credit:
        delivery::Ownership<E::Wire, RecvStore<E::Wire>>,
{
    pub(super) fn control<'event, T, K: route::Selection>(
        &mut self,
        target: ready::Target<'d>,
        member: Member<'event, 'd, Entry<'d, kind::Recv, Item<T>>, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        T: Control<'d>,
    {
        let (token, flow, value) = member.take().0.into_batch();
        let keys = self.links.pool.keys;
        let (slab, io) = self.links.pool.parts();
        let entry = keys
            .parse(token)
            .ok()
            .and_then(|parsed| slab.try_entry(parsed.connection()).ok());
        let Some((mut resident, mut recv)) = entry else {
            driver.received(token, flow, value.result());
            return;
        };
        if let Some(next) = controls::control::<true, ID, E::Wire, Input, _, T>(
            (&mut resident.get_mut().0, &mut recv, io.pending),
            (token, flow, value),
            driver,
        ) {
            let _ = finish(
                &mut self.state,
                target,
                (resident, recv),
                Err(next),
                io,
                turn,
                driver,
            );
        }
    }

    pub(super) fn data<'event, K: route::Selection>(
        &mut self,
        target: ready::Target<'d>,
        member: Member<'event, 'd, Entry<'d, kind::Recv, Item<crate::Received<'d>>>, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let (token, flow, bytes) = member.consume();
        let keys = self.links.pool.keys;
        let (slab, io) = self.links.pool.parts();
        let state = &mut self.state;
        let Ok(key) = keys.parse(token) else {
            drop(bytes);
            return;
        };
        let Ok((mut resident, recv)) = slab.try_entry(key.connection()) else {
            drop(bytes);
            return;
        };
        let arm = match reserve::observe(&mut resident.get_mut().0, token.erase_route(), flow) {
            Ok(arm) => arm,
            Err(cause) => {
                drop(bytes);
                let done = Err(cause);
                let _ = finish(state, target, (resident, recv), done, io, turn, driver);
                return;
            }
        };
        let (_, (_, phase)) = resident.get();
        let receipt = match (
            <<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Publication::OBSERVE,
            phase,
        ) {
            (Some(observe), Some(active)) => {
                observe.observe(
                    <N::Continuation as Mode<'w, 'd, E::Wire, N, ID>>::Observation::receipt(
                        &state.app,
                        conn::Id::from_key(recv.rearm.key()),
                        &active.conn.conn_state,
                        driver.context().region_token(),
                    ),
                )
            }
            _ => Default::default(),
        };
        receiver::read::<true, ID, N, S, E, X, F>(
            state,
            target,
            (resident, recv),
            (bytes, receipt, arm),
            io,
            turn,
            driver,
        );
    }

    fn resume(
        &mut self,
        wake: ready::Target<'d>,
        target: route::Target<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let Ok(ready) = self.links.pool.resume_recv(target) else {
            return;
        };
        let key = pool::Parsed::from_target(target);
        let mut first = true;
        loop {
            let (slab, io) = self.links.pool.parts();
            let state = &mut self.state;
            let Ok((mut resident, mut recv)) = slab.try_entry(key) else {
                break;
            };
            if resident.get().0.fields().can_replay()
                && let Some(front) = recv.storage.prepare_pop()
            {
                if !first && turn.app().permit().is_none() {
                    ready.wake();
                    break;
                }
                let item = front.pop();
                first = false;
                let next = match item {
                    event::Completion::Data(data) => {
                        let arm = match reserve::replay(&resident.get().0) {
                            Ok(arm) => arm,
                            Err(cause) => {
                                drop(data);
                                let done = Err(cause);
                                let _ =
                                    finish(state, wake, (resident, recv), done, io, turn, driver);
                                continue;
                            }
                        };
                        let (bytes, receipt) = data.into_parts();
                        let mut backing = MaybeUninit::uninit();
                        let bytes = slot::Vacant::new(&mut backing).insert(bytes);
                        receiver::read::<false, ID, N, S, E, X, F>(
                            state,
                            wake,
                            (resident, recv),
                            (bytes, receipt, arm),
                            io,
                            turn,
                            driver,
                        );
                        continue;
                    }
                    event::Completion::Control(value) => controls::replay::<ID, E::Wire, Input, _>(
                        &mut resident.get_mut().0,
                        &mut recv,
                        io.pending,
                        value,
                        driver,
                    ),
                };
                if let Some(next) = next {
                    let _ = finish(state, wake, (resident, recv), Err(next), io, turn, driver);
                }
                continue;
            }
            if resident.get().0.fields().terminal.is_pending() {
                let done = Err(event::Disposition::Control(event::ControlRecv::NoChunk));
                if let ControlFlow::Continue(()) =
                    finish(state, wake, (resident, recv), done, io, turn, driver)
                {
                    first = false;
                    continue;
                }
            }
            break;
        }
        self.flush_recv(turn, driver);
    }

    pub(super) fn activate(
        &mut self,
        target: route::Target<'d, ID>,
        wake: ready::Target<'d>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        self.resume(wake, target, turn.reborrow(), driver);
        let (slab, io) = self.links.pool.parts();
        let state = &mut self.state;
        let Ok((mut resident, recv)) = slab.try_entry(pool::Parsed::from_target(target)) else {
            return;
        };
        let key = recv.rearm.key();
        let slot = resident.get_mut();
        let (local, phase) = &mut slot.1;
        if let Some(active) = phase
            && <N::Continuation as Mode<'w, 'd, E::Wire, N, ID>>::wake(&mut active.conn).is_ready()
            && !local.closing.is_closing()
        {
            local.work.request_next();
        }
        let pending = io.pending.bound(key);
        pending.wake();
        let queued = recv.storage.has_queued();
        let (lane, queue) = io.egress.lanes.bind_mut(key);
        state.drain(
            slot,
            pending,
            queue,
            wake,
            turn.reborrow(),
            driver.context(),
        );
        send::submit(
            state,
            slot,
            (pending, lane, queue, &io.egress.flights, io.flights),
            wake,
            queued,
            turn.reborrow(),
            driver.context(),
        );
        if let Some(reason) = gate::ready(&state.app, slot, driver.context()) {
            drop(close_entry::<true, _, _, _, _, _, _>(
                state,
                wake,
                (resident, recv),
                reason,
                io,
                turn,
                driver,
            ));
        }
    }
}
