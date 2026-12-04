use crate::client::session::Observation as _;
use crate::client::conn::engine::ops::close::gate;
use crate::client::conn::engine::{
    RecvStore, State,
    drive::policy::finish,
    liveness::{self, Links},
    ops::{close, fail},
    transfer::{receiver, send},
};
use crate::{
    app::{env, receive::Owned},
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
                    storage::queue::Ops as _,
                },
            },
        },
        wire::{
            self,
            receive::{Policy, publish::Policy as _},
        },
    },
    service::bindings::failures::{self, end},
};
use dope_core::{
    dope_sys::io::reactor::event::{Entry, Item, Report, kind},
    driver::{
        life,
        retained::flight,
        route::{self, Identity},
        schedule::{self, ready},
    },
    io::event::Member,
};
use o3::mem::slot;
use std::{mem::MaybeUninit, ops::ControlFlow};

pub(crate) struct Peers<'w, 'd: 'w, ID: Identity + 'd, N, S, E, X, F>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    X: mode::Mode<'d, ID>,
{
    pub(crate) links: Links<'w, 'd, ID, N, E>,
    pub(crate) state: State<'w, 'd, ID, N, S, E, X, F>,
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, S, E, X, F> Peers<'w, 'd, ID, N, S, E, X, F>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: mode::Mode<'d, ID>,
{
    pub(in crate::client) fn flush_recv(
        &mut self,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let pool = &mut *self.links.pool;
        if let Err((mut resident, recv, cause)) =
            pool.slab
                .flush_recv(*pool.keys, &pool.flights, &mut pool.runtime, turn, driver)
        {
            let state = &mut resident.get_mut().state;
            let error = self.state.controller.rejected(state.owner.attempt(), cause);
            conn::Closing::apply(
                state.closing.state.get_mut(),
                Directive::from_receive(event::ParkError::Submit(error)),
            );
            pool.pending.bound(recv.rearm.key()).wake();
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, S, E, X, F> Peers<'w, 'd, ID, N, S, E, X, F>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: mode::Mode<'d, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    F: failures::Source<N>,
    F::Sink: end::Sink<'w, 'd, E::Wire, ID>,
    <<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Credit:
        delivery::Ownership<E::Wire, RecvStore<E::Wire>>,
{
    pub(super) fn control<'event, const EOF: bool, T, K: route::Selection>(
        &mut self,
        target: ready::Target<'d>,
        member: Member<'event, 'd, Entry<flight::Complete<'d>, kind::Recv, Item<T>>, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        T: Control<'d, EOF>,
        N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
        N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    {
        let token = member.get().token();
        let flow = member.get().flow();
        let pool = &mut *self.links.pool;
        let entry = pool
            .keys
            .parse(token)
            .ok()
            .and_then(|parsed| pool.slab.try_entry(parsed.connection()).ok());
        let Some((mut resident, mut recv)) = entry else {
            driver.received(token, flow, T::result(member.get().data()));
            drop(member.into_slot());
            return;
        };
        if let Some(next) = controls::control::<true, EOF, ID, E::Wire, Owned, _, T>(
            &mut resident.get_mut().control,
            &mut recv,
            &pool.pending,
            member.into_slot(),
            driver,
        ) {
            let _ = finish(
                &mut self.state,
                target,
                resident,
                recv,
                Err(next),
                &pool.flights,
                &mut pool.egress,
                &mut pool.runtime,
                &pool.pending,
                turn,
                driver,
            );
        }
    }

    pub(super) fn data<'event, K: route::Selection>(
        &mut self,
        target: ready::Target<'d>,
        member: Member<
            'event,
            'd,
            Entry<flight::Complete<'d>, kind::Recv, Item<crate::Received<'d>>>,
            K,
        >,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
        N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    {
        let (token, flow, bytes) = member.consume();
        let pool = &mut *self.links.pool;
        let state = &mut self.state;
        let Ok(key) = pool.keys.parse(token) else {
            drop(bytes);
            return;
        };
        let Ok((mut resident, recv)) = pool.slab.try_entry(key.connection()) else {
            drop(bytes);
            return;
        };
        let arm = match reserve::observe(&mut resident.get_mut().control, token.erase_route(), flow)
        {
            Ok(arm) => arm,
            Err(cause) => {
                drop(bytes);
                let done = Err(cause);
                let _ = finish(
                    state,
                    target,
                    resident,
                    recv,
                    done,
                    &pool.flights,
                    &mut pool.egress,
                    &mut pool.runtime,
                    &pool.pending,
                    turn,
                    driver,
                );
                return;
            }
        };
        let receipt = match (
            <<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Publication::OBSERVE,
            &resident.get().state.phase,
        ) {
            (Some(observe), Some(active)) => observe.observe(<N::Continuation as Mode<
                'w, 'd, E::Wire, N, ID,
            >>::Observation::receipt(
                &state.app,
                conn::Id::from_key(recv.rearm.key()),
                &active.conn.conn_state,
                driver.context().region_token(),
            )),
            _ => Default::default(),
        };
        receiver::read::<true, ID, N, S, E, X, F>(
            state,
            target,
            resident,
            recv,
            bytes,
            receipt,
            arm,
            &pool.flights,
            &mut pool.egress,
            &mut pool.runtime,
            &pool.pending,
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
    ) where
        N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
        N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    {
        let Ok(ready) = self.links.pool.resume_recv(target) else {
            return;
        };
        let key = pool::Key::from_target(target);
        let mut first = true;
        loop {
            let pool = &mut *self.links.pool;
            let state = &mut self.state;
            let Ok((mut resident, mut recv)) = pool.slab.try_entry(key) else {
                break;
            };
            let control = &resident.get().control;
            if !control.terminal.has_eof()
                && !(control.engine.recv.is_paused() && !control.terminal.is_read_done())
                && let Some(front) = recv.storage.prepare_pop()
            {
                if !first && turn.app().permit().is_none() {
                    driver.driver_ref().ready().activate(ready);
                    break;
                }
                let item = front.pop();
                first = false;
                let next = match item {
                    event::Completion::Data(data) => {
                        let arm = match reserve::replay(&resident.get().control) {
                            Ok(arm) => arm,
                            Err(cause) => {
                                drop(data);
                                let done = Err(cause);
                                let _ = finish(
                                    state,
                                    wake,
                                    resident,
                                    recv,
                                    done,
                                    &pool.flights,
                                    &mut pool.egress,
                                    &mut pool.runtime,
                                    &pool.pending,
                                    turn,
                                    driver,
                                );
                                continue;
                            }
                        };
                        let (bytes, receipt) = data.into_parts();
                        let mut backing = MaybeUninit::uninit();
                        let bytes = slot::raw::Vacant::new(&mut backing).insert(bytes);
                        receiver::read::<false, ID, N, S, E, X, F>(
                            state,
                            wake,
                            resident,
                            recv,
                            bytes,
                            receipt,
                            arm,
                            &pool.flights,
                            &mut pool.egress,
                            &mut pool.runtime,
                            &pool.pending,
                            turn,
                            driver,
                        );
                        continue;
                    }
                    event::Completion::Eof(value) => {
                        controls::replay::<true, ID, E::Wire, Owned, _, _>(
                            &mut resident.get_mut().control,
                            &mut recv,
                            &pool.pending,
                            value,
                            driver,
                        )
                    }
                    event::Completion::Cancelled(value) => {
                        controls::replay::<false, ID, E::Wire, Owned, _, _>(
                            &mut resident.get_mut().control,
                            &mut recv,
                            &pool.pending,
                            value,
                            driver,
                        )
                    }
                    event::Completion::Failed(value) => {
                        controls::replay::<false, ID, E::Wire, Owned, _, _>(
                            &mut resident.get_mut().control,
                            &mut recv,
                            &pool.pending,
                            value,
                            driver,
                        )
                    }
                    event::Completion::Starved(value) => {
                        controls::replay::<false, ID, E::Wire, Owned, _, _>(
                            &mut resident.get_mut().control,
                            &mut recv,
                            &pool.pending,
                            value,
                            driver,
                        )
                    }
                    event::Completion::Exhausted(value) => {
                        controls::replay::<false, ID, E::Wire, Owned, _, _>(
                            &mut resident.get_mut().control,
                            &mut recv,
                            &pool.pending,
                            value,
                            driver,
                        )
                    }
                };
                if let Some(next) = next {
                    let _ = finish(
                        state,
                        wake,
                        resident,
                        recv,
                        Err(next),
                        &pool.flights,
                        &mut pool.egress,
                        &mut pool.runtime,
                        &pool.pending,
                        turn,
                        driver,
                    );
                }
                continue;
            }
            if resident.get().control.terminal.is_pending() {
                let done = Err(event::Disposition::Control(event::ControlRecv::NoChunk));
                if let ControlFlow::Continue(()) = finish(
                    state,
                    wake,
                    resident,
                    recv,
                    done,
                    &pool.flights,
                    &mut pool.egress,
                    &mut pool.runtime,
                    &pool.pending,
                    turn,
                    driver,
                ) {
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
    ) where
        N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
        N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    {
        self.resume(wake, target, turn.reborrow(), driver);
        let pool = &mut *self.links.pool;
        let state = &mut self.state;
        let key = pool::Key::from_target(target);
        let Ok((mut resident, recv)) = pool.slab.try_entry(key) else {
            return;
        };
        let slot = &mut **resident.get_mut();
        if let Some(active) = &mut slot.state.phase
            && <N::Continuation as Mode<'w, 'd, E::Wire, N, ID>>::wake(&mut active.conn)
                .is_ready()
            && !slot.state.closing.is_closing()
        {
            slot.state.work.request_next();
        }
        let pending = pool.pending.bound(key);
        pending.wake();
        let queued = recv.storage.has_queued();
        let (lane, queue) = pool.egress.lanes.bind_mut(key);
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
            pending,
            lane,
            queue,
            &pool.egress.flights,
            &pool.flights,
            wake,
            queued,
            turn.reborrow(),
            driver.context(),
        );
        if let Some(reason) = gate::ready(&state.app, slot, driver.context()) {
            drop(close::close_entry::<true, _, _, _, _, _, _>(
                state,
                wake,
                resident,
                recv,
                reason,
                &pool.flights,
                &mut pool.egress,
                &mut pool.runtime,
                &pool.pending,
                turn,
                driver,
            ));
        }
    }
}
