use std::{mem::ManuallyDrop, ops::ControlFlow, pin};

use dope_core::{
    driver::{
        route::{self, Identity, table},
        schedule::{self, ready},
    },
    io,
};
use crate::network::connection::pool::recv::{self, input, storage::tail};
use crate::network::connection::slot::types;
use dope_runtime::executor;
use o3::base::time::Positive;

use self::{
    drive::cycle,
    ops::{close::Finalize, connect::Connect, fail},
    shutdown::state,
    transfer::{flush::Flush, send, wakes},
};
use crate::{
    app::{
        dispatch::{self, event},
        env,
        receive::ingress::{self, Dispatch},
    },
    client::{
        app, attempt,
        conn::{self, Id},
        session,
        side::{self, complete::Complete, mode::Mode, registry},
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

pub type Service<'w, 'd, ID, N, R, I, E, const ENDPOINTS: usize, F, X> =
    Machine<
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
pub(crate) type Slot<'w, 'd, ID, A> = types::Connection<
    'w, 'd, ID, <A as app::Application<'d, ID>>::Wire, Record<'d, ID, A>,
>;
pub(crate) type Resident<'a, 'w, 'd, ID, A> = tail::Slot<
    'a, ManuallyDrop<Slot<'w, 'd, ID, A>>, ID,
    input::Tail<
        'w, 'd, <A as app::Application<'d, ID>>::Wire,
        <A as app::Application<'d, ID>>::Input,
    >,
>;
pub(crate) type Receive<'a, 'd, ID, A> = recv::Borrow<
    'a, 'd, ID,
    <<A as app::Application<'d, ID>>::Input as input::Mode<
        <A as app::Application<'d, ID>>::Wire,
    >>::Ingress,
    input::Receipt<
        <A as app::Application<'d, ID>>::Wire,
        <A as app::Application<'d, ID>>::Input,
    >,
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

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E> executor::raw::Finishes<'d, Self>
    for Machine<'w, 'd, ID, A, S, E, side::Disabled>
where
    A: app::Lifecycle<'w, 'd, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    fn call<'app, 'finish, 'owner, 'epoch>(
        finish: executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self>,
    ) -> executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self> {
        let (mut owner, install, proof) = finish.into_parts();
        let this = owner.as_mut().project();
        this.links.finish(this.app, proof);
        executor::raw::Finish::new(owner, install, proof)
    }
}

impl<'r, 'w, 'd: 'w, ID: Identity + 'd, A, S, E, I> executor::raw::Finishes<'d, Self>
    for Machine<'w, 'd, ID, A, S, E, side::Enabled<&'r registry::Registry<'d, I, ID>>>
where
    A: app::Lifecycle<'w, 'd, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    I: registry::Intent<'d, ID>,
{
    fn call<'app, 'finish, 'owner, 'epoch>(
        finish: executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self>,
    ) -> executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self> {
        let (mut owner, install, proof) = finish.into_parts();
        let this = owner.as_mut().project();
        if proof.is_forced() {
            this.side.registry.close_intake();
            while let registry::Rejection::Settled = this.side.registry.reject() {}
            this.links
                .liveness
                .finish(proof, this.side.registry);
        }
        this.links.finish(this.app, proof);
        executor::raw::Finish::new(owner, install, proof)
    }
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

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X> event::Turn<'d>
    for Machine<'w, 'd, ID, A, S, E, X>
where
    A: app::Receive<'d, ID> + app::Lifecycle<'w, 'd, ID> + app::Scheduling<'d, ID>,
    A::Input: app::Policy<'w, 'd, ID, A> + Dispatch<A::Wire>,
    A::Requests: send::Policy<'w, 'd, ID, A>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    X: Mode<'d, ID>
        + Complete<'w, 'd, ID, A, S, E>
        + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    A::Continuation: Flush<'w, 'd, ID, A, S, E, X>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: Finalize<'d, ID, A, S, E::Transport>,
    Self: ingress::Policy<'w, 'd, ID, Input = A::Input, Wire = A::Wire>
        + wakes::Completion<'d>
        + Connect<'d, ID, A, S, E>,
{
    type Access = dispatch::raw::Retained;

    fn dispatch<'event>(
        mut this: pin::Pin<&mut Self>,
        event: executor::raw::Dispatch<'event, 'd, impl route::Selection>,
        turn: schedule::Turn<'_, 'd>,
        mut driver: dispatch::raw::Context<'_, 'd, Self::Access>,
    ) -> ControlFlow<executor::raw::Occupied<'event, 'd>> {
        use io::event::{Kind, Selected};

        let (event, vacant) = 'rejected: {
            match event.select() {
                Selected::Recv(member) => {
                    let (done, vacant) = member.take_routed();
                    if let ControlFlow::Break(done) =
                        ingress::Policy::dispatch(this.as_mut(), done, turn.reborrow(), &mut driver)
                    {
                        break 'rejected (io::Event::from(done), vacant);
                    }
                    Complete::flush(this, turn, &mut driver);
                    return ControlFlow::Continue(());
                }
                Selected::Send(member) => {
                    let (done, vacant) = member.take_routed();
                    if let Err(done) =
                        Complete::send(this.as_mut(), done, turn.reborrow(), &mut driver)
                    {
                        break 'rejected (io::Event::from(done), vacant);
                    }
                }
                Selected::Socket(member) => {
                    let (done, _) = member.take();
                    Complete::socket(this.as_mut(), done, turn.reborrow(), &mut driver);
                }
                Selected::Connect(member) => {
                    let (done, vacant) = member.take();
                    if let Err(done) =
                        Complete::connect(this.as_mut(), done, turn.reborrow(), &mut driver)
                    {
                        break 'rejected (Kind::Connect(done).into(), vacant);
                    }
                }
                other => return ControlFlow::Break(other.into_event()),
            }
            ingress::Policy::flush(this.as_mut(), turn.reborrow(), &mut driver);
            Complete::flush(this, turn, &mut driver);
            return ControlFlow::Continue(());
        };
        ControlFlow::Break(vacant.insert(event))
    }
}

mod raw;
