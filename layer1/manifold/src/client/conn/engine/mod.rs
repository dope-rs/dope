use std::{mem::ManuallyDrop, pin};

use crate::network::{
    connection::{
        pool::recv::{self, input, storage::tail},
        slot::types,
    },
    wire,
};
use dope_core::driver::{
    route::Identity,
    schedule::{self, ready},
};
use o3::base::time::Positive;

use self::{drive::cycle, shutdown::state};
use crate::{
    app::env,
    client::{
        app, attempt,
        conn::{self, Id},
        session,
        side::{self, mode::Mode},
    },
    service::{self, discover, sync},
};

mod drive;
pub(in crate::client) use drive::cycle::Attempts;
pub(crate) mod liveness;
pub(crate) mod ops;
pub(crate) mod shutdown;
mod startup;
pub(in crate::client) mod transfer;

pub type Service<
    'w,
    'd,
    ID,
    N,
    R,
    I,
    E,
    const ENDPOINTS: usize,
    F,
    X,
    H = crate::service::bindings::failures::Root,
> = Machine<
    'w,
    'd,
    ID,
    N,
    service::Pool<'d, ID, <E as env::Spec>::Transport, R, I, ENDPOINTS, F>,
    E,
    X,
    H,
>;

pub(crate) type Conn<'w, 'd, ID, N, W> = crate::client::session::Connection<'w, 'd, ID, N, W>;

pub(crate) type Storage<'w, 'd, ID, N, W> =
    <<N as app::Application<'w, 'd, W, ID>>::Continuation as app::resume::Mode<
        'w, 'd, W, N, ID,
    >>::Storage;

type Record<'w, 'd, ID, N, W> = conn::State<'d, Conn<'w, 'd, ID, N, W>, side::Primary<'d, ID>>;

pub(crate) type Slot<'w, 'd, ID, N, W> = types::Connection<'w, 'd, ID, W, Record<'w, 'd, ID, N, W>>;

pub(crate) type Resident<'a, 'w, 'd, ID, N, W> = tail::Slot<
    'a,
    ManuallyDrop<Slot<'w, 'd, ID, N, W>>,
    ID,
    input::Tail<'w, 'd, W, crate::app::receive::Owned>,
>;

pub(crate) type Receive<'a, 'w, 'd, ID, N, W> = recv::Borrow<
    'a,
    'd,
    ID,
    input::Ingress<W, crate::app::receive::Owned>,
    wire::receive::publication::Receipt<W, <N as app::Application<'w, 'd, W, ID>>::Receipt>,
>;

pub(crate) struct State<'w, 'd: 'w, ID: Identity + 'd, N, S, E, X, F>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    X: Mode<'d, ID>,
{
    pub(crate) liveness:
        liveness::State<'d, ID, <E::Transport as dope_net::Transport>::Prepared, X>,
    pub(crate) app: N,
    pub(crate) failure: F,
    pub(crate) ingress: Storage<'w, 'd, ID, N, E::Wire>,
    pub(crate) controller: S,
    pub(in crate::client) side: X,
    pub(in crate::client) shutdown: state::State,
    connection_lifetime: Option<Positive>,
}

#[pin_project::pin_project(!Unpin)]
pub struct Machine<
    'w,
    'd: 'w,
    ID: Identity + 'd,
    N,
    S,
    E,
    X = side::Disabled,
    F = crate::service::bindings::failures::Root,
> where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
    pub(crate) links: liveness::Links<'w, 'd, ID, N, E>,
    pub(crate) state: State<'w, 'd, ID, N, S, E, X, F>,
    #[pin]
    pub(crate) drive: cycle::Cycle<'d, ID>,
    pub(crate) discovery: S::Discovery,
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, S, E, X, F> Machine<'w, 'd, ID, N, S, E, X, F>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
    pub fn session(&self) -> &N {
        &self.state.app
    }

    pub fn session_mut(self: pin::Pin<&mut Self>) -> &mut N {
        &mut self.project().state.app
    }

    pub fn conn_mut(self: pin::Pin<&mut Self>, conn: Id<'d, ID>) -> Option<&mut N::ConnState> {
        let this = self.project();
        let slot = this.links.pool.slab.access().get(conn.key().parts())?;
        Some(&mut slot.state.phase.as_mut()?.conn.conn_state)
    }

    pub fn wake(self: pin::Pin<&mut Self>, conn: Id<'d, ID>) -> bool {
        let this = self.project();
        let Some(slot) = this.links.pool.slab.get(conn.key().parts()) else {
            return false;
        };
        slot.io().wake_target().wake();
        true
    }

    pub(crate) fn is_open(self: pin::Pin<&Self>) -> bool {
        self.project_ref().state.shutdown.is_open()
    }

    pub(crate) fn wake_control(self: pin::Pin<&Self>) {
        self.project_ref().drive.activate();
    }

    pub(in crate::client) fn backoff(self: pin::Pin<&Self>) -> ready::Target<'d> {
        self.get_ref().drive.target()
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, R, I, E, const ENDPOINTS: usize, H>
    Service<'w, 'd, ID, N, R, I, E, ENDPOINTS, (), side::Disabled, H>
where
    N: session::Parser<'w, 'd, E::Wire, ID>,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    I: Eq,
    R: sync::Policy,
{
    pub fn discover<D: discover::Output + discover::RefreshAt<'d>, O>(
        self,
        lookup: D,
        watch: O,
        at: schedule::clock::Moment<'d>,
    ) -> Service<'w, 'd, ID, N, R, I, E, ENDPOINTS, discover::Refreshing<'d, D, O>, side::Disabled, H>
    {
        let Self {
            links,
            state,
            drive,
            discovery: (),
        } = self;
        let State {
            liveness,
            app,
            failure,
            ingress,
            controller,
            side,
            shutdown,
            connection_lifetime,
        } = state;
        Machine {
            links,
            state: State {
                liveness,
                app,
                failure,
                ingress,
                controller: controller.bind(),
                side,
                shutdown,
                connection_lifetime,
            },
            drive,
            discovery: discover::Refreshing::new(lookup, watch, at),
        }
    }
}

mod raw;

mod incoming {
    use crate::{
        app::{
            env,
            receive::ingress::Ingress,
        },
        client::{
            app, attempt,
            conn::{
                self,
                engine::{
                    self,
                    drive::policy::finish,
                    liveness,
                    ops::{close, fail},
                    transfer::{receiver, send},
                },
            },
            side::mode::Mode,
        },
        network::{
            connection::{
                event,
                pool::{
                    self,
                    recv::{delivery, input, reserve, storage::queue::Ops as _},
                },
            },
            wire::{self, receive::publication::Policy as _},
        },
        service::bindings::failures,
    };
    use dope_core::{
        driver::{
            self,
            route::{self, Identity},
            schedule,
        },
        io::{
            self,
            event::{Member, net::recv},
        },
    };
    use o3::mem::slot;
    use std::{mem::MaybeUninit, ops::ControlFlow, pin};

    impl<'w, 'd: 'w, ID, N, S, E, X, F>
        Ingress<
            'd,
            ID,
            (
                input::Retained,
                wire::receive::publication::Receipt<E::Wire, N::Receipt>,
            ),
        > for engine::Machine<'w, 'd, ID, N, S, E, X, F>
    where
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
        X: Mode<'d, ID>
            + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
        F: failures::Source<N>,
        F::Sink: failures::end::Sink<'w, 'd, E::Wire, ID>,
        <<E::Wire as wire::Spec>::Receive as wire::receive::Policy<E::Wire>>::Credit:
            delivery::Ownership<E::Wire, input::Ingress<E::Wire, crate::app::receive::Owned>>,
    {
        fn data<'event, K: route::Selection>(
            self: pin::Pin<&mut Self>,
            member: Member<'event, 'd, recv::Data<'d>, K>,
            turn: schedule::Turn<'_, 'd>,
            driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
        ) -> ControlFlow<io::event::Dispatch<'event, 'd, K>> {
            let (token, flow, bytes) = member.consume();
            let this = self.project();
            let pool = &mut *this.links.pool;
            let state = this.state;
            let target = this.drive.target();
            let Ok(key) = pool.keys.parse(token) else {
                drop(bytes);
                return ControlFlow::Continue(());
            };
            let Ok((mut resident, recv)) = pool.slab.try_entry(key.connection()) else {
                drop(bytes);
                return ControlFlow::Continue(());
            };
            let arm = match reserve::observe(
                &mut resident.get_mut().control,
                token.erase_route(),
                flow,
            ) {
                Ok(arm) => arm,
                Err(cause) => {
                    drop(bytes);
                    let done = Err(cause);
                    finish(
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
                    return ControlFlow::Continue(());
                }
            };
            let receipt = match &resident.get().state.phase {
                Some(active) => <<E::Wire as wire::Spec>::Receive as wire::receive::Policy<
                    E::Wire,
                >>::Publication::observe::<E::Wire, ID, N>(
                    &state.app,
                    conn::Id::from_key(recv.rearm.key()),
                    &active.conn.conn_state,
                    driver.context().region_token(),
                ),
                None => Default::default(),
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
            ControlFlow::Continue(())
        }

        fn resume(
            mut self: pin::Pin<&mut Self>,
            target: route::Target<'d, ID>,
            turn: schedule::Turn<'_, 'd>,
            driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
        ) {
            let Ok(ready) = self.as_mut().project().links.pool.resume_recv(target) else {
                return;
            };
            let key = pool::Key::from_target(target);
            let mut first = true;
            loop {
                let this = self.as_mut().project();
                let pool = &mut *this.links.pool;
                let state = this.state;
                let target = this.drive.target();
                let Ok((resident, mut recv)) = pool.slab.try_entry(key) else {
                    break;
                };
                let control = &resident.get().control;
                if !control.terminal.has_eof()
                    && !(control.engine.operations.recv.is_paused()
                        && !control.terminal.is_read_done())
                    && let Some(front) = recv.storage.prepare_pop()
                {
                    if !first && turn.app().permit().is_none() {
                        driver.driver_ref().ready().activate(ready);
                        break;
                    }
                    let item = front.pop();
                    first = false;
                    match item {
                        event::Completion::Data(data) => {
                            let arm = match reserve::replay(&resident.get().control) {
                                Ok(arm) => arm,
                                Err(cause) => {
                                    drop(data);
                                    let done = Err(cause);
                                    finish(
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
                                    continue;
                                }
                            };
                            let (bytes, receipt) = data.into_parts();
                            let mut backing = MaybeUninit::uninit();
                            let bytes = slot::raw::Vacant::new(&mut backing).insert(bytes);
                            receiver::read::<false, ID, N, S, E, X, F>(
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
                        event::Completion::Eof(value) => {
                            let mut backing = MaybeUninit::uninit();
                            let value = slot::raw::Vacant::new(&mut backing).insert(value);
                            receiver::control::<false, true, ID, N, S, E, X, F, _>(
                                state,
                                target,
                                resident,
                                recv,
                                value,
                                &pool.flights,
                                &mut pool.egress,
                                &mut pool.runtime,
                                &pool.pending,
                                turn,
                                driver,
                            );
                        }
                        event::Completion::Cancelled(value) => {
                            let mut backing = MaybeUninit::uninit();
                            let value = slot::raw::Vacant::new(&mut backing).insert(value);
                            receiver::control::<false, false, ID, N, S, E, X, F, _>(
                                state,
                                target,
                                resident,
                                recv,
                                value,
                                &pool.flights,
                                &mut pool.egress,
                                &mut pool.runtime,
                                &pool.pending,
                                turn,
                                driver,
                            );
                        }
                        event::Completion::Failed(value) => {
                            let mut backing = MaybeUninit::uninit();
                            let value = slot::raw::Vacant::new(&mut backing).insert(value);
                            receiver::control::<false, false, ID, N, S, E, X, F, _>(
                                state,
                                target,
                                resident,
                                recv,
                                value,
                                &pool.flights,
                                &mut pool.egress,
                                &mut pool.runtime,
                                &pool.pending,
                                turn,
                                driver,
                            );
                        }
                        event::Completion::Starved(value) => {
                            let mut backing = MaybeUninit::uninit();
                            let value = slot::raw::Vacant::new(&mut backing).insert(value);
                            receiver::control::<false, false, ID, N, S, E, X, F, _>(
                                state,
                                target,
                                resident,
                                recv,
                                value,
                                &pool.flights,
                                &mut pool.egress,
                                &mut pool.runtime,
                                &pool.pending,
                                turn,
                                driver,
                            );
                        }
                        event::Completion::Exhausted(value) => {
                            let mut backing = MaybeUninit::uninit();
                            let value = slot::raw::Vacant::new(&mut backing).insert(value);
                            receiver::control::<false, false, ID, N, S, E, X, F, _>(
                                state,
                                target,
                                resident,
                                recv,
                                value,
                                &pool.flights,
                                &mut pool.egress,
                                &mut pool.runtime,
                                &pool.pending,
                                turn,
                                driver,
                            );
                        }
                    }
                    continue;
                }
                if resident.get().control.terminal.is_pending() {
                    let done = Err(event::Disposition::Control(event::ControlRecv::NoChunk));
                    if finish(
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
                    ) {
                        first = false;
                        continue;
                    }
                }
                break;
            }
            self.flush_receive(turn, driver);
        }
    }

    impl<'w, 'd: 'w, ID, N, S, E, X, F> engine::Machine<'w, 'd, ID, N, S, E, X, F>
    where
        ID: Identity + 'd,
        E: env::Spec,
        E::Wire: wire::Spec + 'd,
        N: app::Application<'w, 'd, E::Wire, ID>,
        N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
        S: attempt::Control<'d, E::Transport, ID>,
        X: Mode<'d, ID>,
        F: failures::Source<N>,
        F::Sink: failures::end::Sink<'w, 'd, E::Wire, ID>,
    {
        pub(super) fn receive_control<'event, const EOF: bool, T, K: route::Selection>(
            self: pin::Pin<&mut Self>,
            member: Member<'event, 'd, recv::Completion<'d, route::Route, T>, K>,
            turn: schedule::Turn<'_, 'd>,
            driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
        ) where
            N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
            N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
            S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
            S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
            X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
            <<E::Wire as wire::Spec>::Receive as wire::receive::Policy<E::Wire>>::Credit:
                delivery::Ownership<E::Wire, input::Ingress<E::Wire, crate::app::receive::Owned>>,
            T: crate::network::connection::pool::recv::receiver::observed::Control<'d, EOF>,
        {
            let token = member.get().token();
            let flow = member.get().flow();
            let this = self.project();
            let pool = &mut *this.links.pool;
            let state = this.state;
            let target = this.drive.target();
            let Ok(key) = pool.keys.parse(token) else {
                driver.receive_result(token, flow, T::result(member.get().value()));
                drop(member.into_occupied());
                return;
            };
            let Ok((resident, recv)) = pool.slab.try_entry(key.connection()) else {
                driver.receive_result(token, flow, T::result(member.get().value()));
                drop(member.into_occupied());
                return;
            };
            receiver::control::<true, EOF, ID, N, S, E, X, F, T>(
                state,
                target,
                resident,
                recv,
                member.into_occupied(),
                &pool.flights,
                &mut pool.egress,
                &mut pool.runtime,
                &pool.pending,
                turn,
                driver,
            );
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, S, E, X, F> Machine<'w, 'd, ID, N, S, E, X, F>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
    pub(in crate::client) fn flush_receive(
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut dope_core::driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) {
        let this = self.project();
        let pool = &mut *this.links.pool;
        if let Err((mut resident, recv, cause)) = recv::receiver::raw::flush::<
            ID,
            E::Wire,
            Record<'w, 'd, ID, N, E::Wire>,
            crate::app::receive::Owned,
            wire::receive::publication::Receipt<E::Wire, N::Receipt>,
        >(
            &mut pool.slab,
            *pool.keys,
            &pool.flights,
            &mut pool.runtime,
            turn,
            driver,
        ) {
            let state = &mut resident.get_mut().state;
            let error = this.state.controller.rejected(state.owner.attempt(), cause);
            conn::closing::Closing::apply(
                state.closing.state.get_mut(),
                crate::client::close::Directive::from_receive(
                    crate::network::connection::event::ParkError::Submit(error),
                ),
            );
            pool.pending.bound(recv.rearm.key()).wake();
        }
    }
}
