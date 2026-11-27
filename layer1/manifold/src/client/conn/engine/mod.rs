use std::{mem::ManuallyDrop, pin};

use crate::network::connection::pool::recv::{self, input, storage::tail};
use crate::network::connection::slot::types;
use dope_core::driver::{
    route::{Identity, table},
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
pub mod retain;
pub(crate) mod shutdown;
mod startup;
pub(in crate::client) mod transfer;

pub type Service<'w, 'd, ID, N, R, I, E, const ENDPOINTS: usize, F, X> = Machine<
    'w,
    'd,
    ID,
    session::app::State<'w, 'd, ID, N, <E as env::Spec>::Wire>,
    service::Pool<'d, ID, <E as env::Spec>::Transport, R, I, ENDPOINTS, F>,
    E,
    X,
>;

/// Primary connector state retains the exact application and attempt identity.
type Record<'d, ID, A> =
    conn::State<'d, <A as app::Application<'d, ID>>::Conn, side::Primary<'d, ID>>;
pub(crate) type Slot<'w, 'd, ID, A> =
    types::Connection<'w, 'd, ID, <A as app::Application<'d, ID>>::Wire, Record<'d, ID, A>>;
pub(crate) type Resident<'a, 'w, 'd, ID, A> = tail::Slot<
    'a,
    ManuallyDrop<Slot<'w, 'd, ID, A>>,
    ID,
    input::Tail<
        'w,
        'd,
        <A as app::Application<'d, ID>>::Wire,
        <A as app::Application<'d, ID>>::Input,
    >,
>;
pub(crate) type Receive<'a, 'd, ID, A> = recv::Borrow<
    'a,
    'd,
    ID,
    <<A as app::Application<'d, ID>>::Input as input::Mode<
        <A as app::Application<'d, ID>>::Wire,
    >>::Ingress,
    input::Receipt<<A as app::Application<'d, ID>>::Wire, <A as app::Application<'d, ID>>::Input>,
>;

pub(crate) struct Context<'a, 'd, ID: Identity, A, S, E, X>
where
    A: app::Application<'d, ID>,
    E: env::Spec<Wire = A::Wire>,
    X: Mode<'d, ID>,
{
    app: &'a mut A,
    controller: &'a mut S,
    liveness: &'a mut liveness::State<'d, ID, <E::Transport as dope_net::Transport>::Prepared, X>,
    shutdown: &'a state::State,
    target: ready::Target<'d>,
}

#[pin_project::pin_project(!Unpin)]
/// A connector retains its route identity for the complete driver domain.
pub struct Machine<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X = side::Disabled>
where
    A: app::Application<'d, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    X: Mode<'d, ID>,
{
    pub(crate) links: liveness::Links<'w, 'd, ID, A, E, X>,
    pub(crate) app: A,
    pub(crate) controller: S,
    pub(in crate::client) side: X,
    pub(in crate::client) shutdown: state::State,
    connection_lifetime: Option<Positive>,
    #[pin]
    pub(crate) drive: cycle::Cycle<'d, ID>,
}

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X> Machine<'w, 'd, ID, A, S, E, X>
where
    A: app::Application<'d, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    X: Mode<'d, ID>,
{
    /// Borrows the protocol application from this address-stable engine.
    pub fn application(self: pin::Pin<&Self>) -> &A {
        self.project_ref().app
    }

    pub(crate) fn control(self: pin::Pin<&Self>) -> &S {
        self.project_ref().controller
    }

    pub(crate) fn control_mut(self: pin::Pin<&mut Self>) -> &mut S {
        self.project().controller
    }

    pub(crate) fn is_open(self: pin::Pin<&Self>) -> bool {
        self.project_ref().shutdown.is_open()
    }

    pub(crate) fn capacity(self: pin::Pin<&Self>) -> table::Capacity {
        self.project_ref().links.pool.slab.capacity()
    }

    pub(crate) fn wake_control(self: pin::Pin<&Self>) {
        self.project_ref().drive.activate();
    }
}

impl<'w, 'd: 'w, ID: Identity, N, R, I, E, const ENDPOINTS: usize, F, X>
    Service<'w, 'd, ID, N, R, I, E, ENDPOINTS, F, X>
where
    N: session::Parser<'d, ID>,
    E: env::Spec,
    I: Eq,
    R: sync::Policy,
    F: discover::Access,
    X: Mode<'d, ID>,
{
    pub fn session(&self) -> &N {
        self.app.session()
    }

    pub fn session_mut(self: pin::Pin<&mut Self>) -> &mut N {
        self.project().app.session_mut()
    }

    pub fn conn_mut(self: pin::Pin<&mut Self>, conn: Id<'d, ID>) -> Option<&mut N::ConnState> {
        let this = self.project();
        let slot = this.links.pool.slab.access().get(conn.key().parts())?;
        Some(&mut slot.state.conn_mut()?.conn_state)
    }

    pub fn wake(self: pin::Pin<&mut Self>, conn: Id<'d, ID>) -> app::Wake {
        let this = self.project();
        let Some(slot) = this.links.pool.slab.get(conn.key().parts()) else {
            return app::Wake::Idle;
        };
        slot.io().wake_target().wake();
        app::Wake::Ready
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X> Machine<'w, 'd, ID, A, S, E, X>
where
    A: app::Application<'d, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    X: Mode<'d, ID>,
{
    pub(in crate::client) fn backoff(self: pin::Pin<&Self>) -> ready::Target<'d> {
        self.get_ref().drive.target()
    }
}

mod raw;

mod incoming {
    use crate::{
        app::{
            env,
            receive::ingress::{self, Admission as _, Ingress},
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
                    recv::{reserve, storage::queue::Ops as _},
                },
            },
            wire::{self, receive::publication::Policy as _},
        },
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

    impl<'w, 'd: 'w, ID, A, S, E, X, M> Ingress<'d, ID, M> for engine::Machine<'w, 'd, ID, A, S, E, X>
    where
        A: app::Receive<'d, ID> + app::Lifecycle<'w, 'd, ID>,
        M: receiver::Read<'w, 'd, ID, A, S, E, X>,
        ID: Identity + 'd,
        A::Continuation: liveness::Inspection<'d, ID, A>,
        A::Requests: send::Policy<'w, 'd, ID, A>,
        A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
        S: attempt::Control<'d, E::Transport, ID>,
        S::Error: attempt::Report<'d, ID, A>,
        S::Mode: close::Finalize<'d, ID, A, S, E::Transport>,
        E: env::Spec<Wire = A::Wire>,
        E::Transport: dope_net::Transport,
        X: Mode<'d, ID>
            + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    {
        fn data<'event, K: route::Selection>(
            self: pin::Pin<&mut Self>,
            member: Member<'event, 'd, recv::Data<'d>, K>,
            turn: schedule::Turn<'_, 'd>,
            driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
        ) -> ControlFlow<io::event::Dispatch<'event, 'd, K>> {
            let work = match <M::Work<'_> as ingress::Admission<'_, 'd>>::reserve(turn.app(), false)
            {
                schedule::Capacity::Available(work) => work,
                schedule::Capacity::Exhausted => return ControlFlow::Break(member.into_dispatch()),
            };
            let (token, flow, bytes) = member.consume();
            let this = self.project();
            let liveness::Links { pool, liveness, .. } = this.links;
            let pool = &mut **pool;
            let mut context = engine::Context {
                app: this.app,
                controller: this.controller,
                liveness,
                shutdown: this.shutdown,
                target: this.drive.target(),
            };
            let Ok(key) = pool.keys.parse(token) else {
                drop(work.empty());
                drop(bytes);
                return ControlFlow::Continue(());
            };
            let Ok((mut resident, recv)) = pool.slab.try_entry(key.connection()) else {
                drop(work.empty());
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
                    let quota = work.empty();
                    drop(bytes);
                    let done = Err(cause);
                    finish(
                        &mut context,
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
                    drop(quota);
                    return ControlFlow::Continue(());
                }
            };
            let receipt = match resident.get().state.conn() {
                Some(conn) => <<A::Wire as wire::Spec>::Receive as wire::receive::Policy<
                    A::Wire,
                >>::Publication::observe(
                    context.app,
                    conn::Id::from_key(recv.rearm.key()),
                    conn,
                    driver.context().region_token(),
                ),
                None => Default::default(),
            };
            M::read::<true>(
                &mut context,
                resident,
                recv,
                bytes,
                receipt,
                arm,
                work,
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
                let liveness::Links { pool, liveness, .. } = this.links;
                let pool = &mut **pool;
                let mut context = engine::Context {
                    app: this.app,
                    controller: this.controller,
                    liveness,
                    shutdown: this.shutdown,
                    target: this.drive.target(),
                };
                let Ok((resident, mut recv)) = pool.slab.try_entry(key) else {
                    break;
                };
                let control = &resident.get().control;
                if !control.terminal.has_eof()
                    && !(control.engine.operations.recv.is_paused()
                        && !control.terminal.is_read_done())
                    && let Some(front) = recv.storage.prepare_pop()
                {
                    let Some(work) = <M::Work<'_> as ingress::Admission<'_, 'd>>::replay(
                        first, ready, turn, driver.context(),
                    ) else {
                        break;
                    };
                    let item = front.pop();
                    first = false;
                    match item {
                        event::Completion::Data(data) => {
                            let arm = match reserve::replay(&resident.get().control) {
                                Ok(arm) => arm,
                                Err(cause) => {
                                    let quota = work.empty();
                                    drop(data);
                                    let done = Err(cause);
                                    finish(
                                        &mut context,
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
                                    drop(quota);
                                    continue;
                                }
                            };
                            let (bytes, receipt) = data.into_parts();
                            let mut backing = MaybeUninit::uninit();
                            let bytes = slot::Vacant::new(&mut backing).insert(bytes);
                            M::read::<false>(
                                &mut context,
                                resident,
                                recv,
                                bytes,
                                receipt,
                                arm,
                                work,
                                &pool.flights,
                                &mut pool.egress,
                                &mut pool.runtime,
                                &pool.pending,
                                turn,
                                driver,
                            );
                        }
                        event::Completion::Eof(value) => {
                            let quota = work.empty();
                            let mut backing = MaybeUninit::uninit();
                            let value = slot::Vacant::new(&mut backing).insert(value);
                            receiver::control::<false, true, ID, A, S, E, X, _>(
                                &mut context,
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
                            drop(quota);
                        }
                        event::Completion::Cancelled(value) => {
                            let quota = work.empty();
                            let mut backing = MaybeUninit::uninit();
                            let value = slot::Vacant::new(&mut backing).insert(value);
                            receiver::control::<false, false, ID, A, S, E, X, _>(
                                &mut context,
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
                            drop(quota);
                        }
                        event::Completion::Failed(value) => {
                            let quota = work.empty();
                            let mut backing = MaybeUninit::uninit();
                            let value = slot::Vacant::new(&mut backing).insert(value);
                            receiver::control::<false, false, ID, A, S, E, X, _>(
                                &mut context,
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
                            drop(quota);
                        }
                        event::Completion::Starved(value) => {
                            let quota = work.empty();
                            let mut backing = MaybeUninit::uninit();
                            let value = slot::Vacant::new(&mut backing).insert(value);
                            receiver::control::<false, false, ID, A, S, E, X, _>(
                                &mut context,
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
                            drop(quota);
                        }
                        event::Completion::Exhausted(value) => {
                            let quota = work.empty();
                            let mut backing = MaybeUninit::uninit();
                            let value = slot::Vacant::new(&mut backing).insert(value);
                            receiver::control::<false, false, ID, A, S, E, X, _>(
                                &mut context,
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
                            drop(quota);
                        }
                    }
                    continue;
                }
                if resident.get().control.terminal.is_pending() {
                    let done = Err(event::Disposition::Control(event::ControlRecv::NoChunk));
                    if finish(
                        &mut context,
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

    impl<'w, 'd: 'w, ID, A, S, E, X> engine::Machine<'w, 'd, ID, A, S, E, X>
    where
        A: app::Receive<'d, ID> + app::Lifecycle<'w, 'd, ID>,
        ID: Identity + 'd,
        S: attempt::Control<'d, E::Transport, ID>,
        E: env::Spec<Wire = A::Wire>,
        E::Transport: dope_net::Transport,
        X: Mode<'d, ID>,
    {
        pub(super) fn receive_control<'event, const EOF: bool, T, K: route::Selection>(
            self: pin::Pin<&mut Self>,
            member: Member<'event, 'd, recv::Completion<'d, route::Route, T>, K>,
            turn: schedule::Turn<'_, 'd>,
            driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
        ) where
            T: crate::network::connection::pool::recv::receiver::observed::Control<'d, EOF>,
            A::Continuation: liveness::Inspection<'d, ID, A>,
            A::Requests: send::Policy<'w, 'd, ID, A>,
            A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
            S::Error: attempt::Report<'d, ID, A>,
            S::Mode: close::Finalize<'d, ID, A, S, E::Transport>,
            X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
        {
            let token = member.get().token();
            let flow = member.get().flow();
            let this = self.project();
            let liveness::Links { pool, liveness, .. } = this.links;
            let pool = &mut **pool;
            let mut context = engine::Context {
                app: this.app,
                controller: this.controller,
                liveness,
                shutdown: this.shutdown,
                target: this.drive.target(),
            };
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
            receiver::control::<true, EOF, ID, A, S, E, X, T>(
                &mut context,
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

impl<'w, 'd: 'w, ID, A, S, E, X> Machine<'w, 'd, ID, A, S, E, X>
where
    ID: Identity + 'd,
    A: app::Application<'d, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    X: Mode<'d, ID>,
{
    pub(in crate::client) fn flush_receive(
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut dope_core::driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) {
        let this = self.project();
        let pool = &mut *this.links.pool;
        if let Err((mut resident, recv, cause)) =
            recv::receiver::raw::flush::<ID, A::Wire, Record<'d, ID, A>, A::Input>(
                &mut pool.slab,
                *pool.keys,
                &pool.flights,
                &mut pool.runtime,
                turn,
                driver,
            )
        {
            let state = &mut resident.get_mut().state;
            let error = this.controller.rejected(state.owner.attempt(), cause);
            conn::closing::Closing::apply(
                &mut state.closing.state,
                crate::client::close::Directive::from_receive(
                    crate::network::connection::event::ParkError::Submit(error),
                ),
            );
            pool.pending.bound(recv.rearm.key()).wake();
        }
    }
}
