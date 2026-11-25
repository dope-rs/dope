use std::{
    cell::Cell,
    marker::PhantomData,
    net::{SocketAddr, TcpListener},
    ops::ControlFlow,
    pin::Pin,
    task::Poll,
};

use dope::core::{driver, io};
use dope::core::driver::schedule;
use dope::core::io::event::Kind;
use dope::core::io::fd::handles;
use dope::core::io::socket;
use dope::core::io::socket::install::Install;
use dope::core::io::socket::option::Set;
use dope::manifold::app::dispatch;
use dope::manifold::app::dispatch::event;
use dope::net;
use dope::net::tcp::Tcp;
use dope::manifold::network::wire::Identity;
use dope::runtime::executor;
use dope::runtime::executor::root;
use dope_fiber::{
    abi,
    context::wake::RootWaker,
    net::server::{self, accept::Accept},
    task::storage::{
        fixed::{
            local::Removal,
            schedule::{
                self as storage,
                result::{Outcome, Selection},
            },
        },
        scope::Scope,
    },
};
use dope_test::harness::{peer, scenario};

pub struct Native;

impl net::Transport for Native {
    type Addr = SocketAddr;
    type Prepared = socket::Inet;
    type StreamConfig = <Tcp as net::Transport>::StreamConfig;

    fn options(config: Self::StreamConfig) -> Set {
        <Tcp as net::Transport>::options(config)
    }
}

impl net::Listen for Native {
    type ListenerConfig = <Tcp as net::Listen>::ListenerConfig;
    type BoundListener = TcpListener;

    fn bind<'d>(
        driver: &mut driver::Context<'_, 'd>,
        addr: &SocketAddr,
        cap: socket::Backlog,
        config: &Self::ListenerConfig,
    ) -> Result<(handles::Descriptor<'d>, SocketAddr), net::BindingError> {
        <Tcp as net::Listen>::bind(driver, addr, cap, config)
    }

    fn adopt<'d>(
        driver: &mut driver::Context<'_, 'd>,
        bound: TcpListener,
    ) -> Result<(handles::Descriptor<'d>, SocketAddr), net::BindingError> {
        Install::adopt_stream(driver.reborrow(), bound.into()).map_err(net::BindingError::Bootstrap)
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct App<'a, 'd, L>
where
    L: dispatch::raw::Manifold<'d> + event::Turn<'d, Access = dispatch::raw::Retained>,
{
    #[pin]
    #[manifold]
    listener: Exhaust<'a, L>,
    #[dispatcher(state)]
    domain: PhantomData<&'d ()>,
}

impl<'a, 'd, L> App<'a, 'd, L>
where
    L: dispatch::raw::Manifold<'d> + event::Turn<'d, Access = dispatch::raw::Retained>,
{
    pub fn new(
        inner: L,
        seen: &'a Cell<u8>,
        failure: &'a Cell<Option<Error>>,
        accepted: Option<&'a Cell<bool>>,
    ) -> Self {
        Self {
            listener: Exhaust {
                inner,
                seen,
                failure,
                accepted,
            },
            domain: PhantomData,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Accept,
    Tuning,
}

#[pin_project::pin_project]
pub struct Exhaust<'a, L> {
    #[pin]
    inner: L,
    seen: &'a Cell<u8>,
    failure: &'a Cell<Option<Error>>,
    accepted: Option<&'a Cell<bool>>,
}

impl<'d, L: dispatch::raw::Manifold<'d>> dispatch::raw::Projection<'d> for Exhaust<'_, L> {
    type Inner = L;

    fn inner(self: Pin<&Self>) -> Pin<&L> {
        self.project_ref().inner
    }
    fn inner_mut(self: Pin<&mut Self>) -> Pin<&mut L> {
        self.project().inner
    }
}

// SAFETY: the fixture retains and forwards the same pinned installed listener.
// Dispatch consumes scheduler credits once before forwarding each completion kind.
unsafe impl<'d, L> dispatch::raw::Manifold<'d> for Exhaust<'_, L>
where
    L: dispatch::raw::Manifold<'d> + event::Turn<'d, Access = dispatch::raw::Retained>,
{
    type Route = L::Route;
    type Dispatch = event::Timed<dispatch::raw::Retained>;
    type Install = dispatch::raw::Projected<Self>;
    type Finish = dispatch::raw::Projected<Self>;
    type Activate = dispatch::raw::Projected<Self>;
    type PrePark = L::PrePark;
    type Shutdown = L::Shutdown;

    const COORDS: usize = L::COORDS;

    unsafe fn pre_park<'a, 'turn>(
        mut self: Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut dispatch::raw::Context<'_, 'd, Self::PrePark>,
    ) -> Pin<&'a mut Self> {
        unsafe { L::pre_park(self.as_mut().project().inner, turn, driver) };
        self
    }

    fn shutdown<'a, 'turn>(
        mut self: Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut dispatch::raw::Context<'_, 'd, Self::Shutdown>,
    ) -> Pin<&'a mut Self> {
        L::shutdown(self.as_mut().project().inner, turn, driver);
        self
    }

    fn progress<const STOP: bool>(
        self: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        dispatch::raw::Manifold::progress::<STOP>(
            dispatch::raw::Projection::inner(self),
            view,
            state,
        )
    }
}

impl<'d, L> event::Turn<'d> for Exhaust<'_, L>
where
    L: dispatch::raw::Manifold<'d> + event::Turn<'d, Access = dispatch::raw::Retained>,
{
    type Access = dispatch::raw::Retained;

    fn dispatch<'event>(
        owner: Pin<&mut Self>,
        done: executor::raw::Dispatch<'event, 'd, impl driver::route::Selection>,
        turn: schedule::Turn<'_, 'd>,
        driver: dispatch::raw::Context<'_, 'd, Self::Access>,
    ) -> ControlFlow<executor::raw::Occupied<'event, 'd>> {
        let (bit, deferred) = match done.as_ref() {
            Kind::Accept(done) => (
                1,
                matches!(done.outcome(), io::event::net::accept::Outcome::Accepted(_)),
            ),
            Kind::Tuning(done) => (2, done.outcome().is_ok()),
            _ => (0, false),
        };
        let this = owner.project();
        let blocked = this.seen.get() & bit == 0 && bit != 0;
        if blocked {
            this.seen.set(this.seen.get() | bit);
            while turn.app().permit().is_some() {}
        }
        let result = L::dispatch(this.inner, done, turn, driver);
        if blocked
            && matches!(&result, ControlFlow::Break(_)) != deferred
            && this.failure.get().is_none()
        {
            this.failure.set(Some(if bit == 1 {
                Error::Accept
            } else {
                Error::Tuning
            }));
        }
        if bit == 1
            && !blocked
            && matches!(&result, ControlFlow::Continue(()))
            && let Some(accepted) = this.accepted
        {
            accepted.set(true);
        }
        result
    }
}

pub struct CancelFirst<'s, 'a, 'w, 'd: 'w> {
    pub tasks: Scope<'s, Pin<&'s mut storage::Pool<'d, Accept<'a, 'w, 'd, Identity>, (), bool>>>,
    pub handle: server::Handle<'a, 'w, 'd, Identity>,
    pub accepted: &'a Cell<bool>,
    pub addr: SocketAddr,
    pub peer: Option<peer::Stream<'static>>,
    pub first: Option<storage::Id<'s, 'd, ()>>,
}

impl<'a, 'w, 'd: 'w> root::Root<'d> for CancelFirst<'_, 'a, 'w, 'd> {
    type Output = (
        <Accept<'a, 'w, 'd, Identity> as abi::Fiber<'d>>::Output,
        peer::Stream<'static>,
    );

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (this, target, work, mut driver) = context.into_parts();
        let this = this.get_mut();
        if this.accepted.get()
            && let Some(first) = this.first.take()
        {
            assert!(
                matches!(this.tasks.remove(first), Removal::Removed),
                "cancel woken accept"
            );
        }
        let registering = this.peer.is_none();
        if registering {
            let parent = RootWaker::from(target);
            let first = this
                .tasks
                .try_admit((), parent)
                .expect("first accept task")
                .insert((this.handle.accept(), false));
            let _second = this
                .tasks
                .try_admit((), parent)
                .expect("second accept task")
                .insert((this.handle.accept(), true));
            this.first = Some(first);
        }
        let mut pending = 0;
        loop {
            let (outcome, receipt) = match this.tasks.as_mut().select(work) {
                Selection::Ready(item) => item.step(&mut driver),
                Selection::Idle | Selection::Yielded => break,
            };
            this.tasks.as_mut().wake();
            receipt.settle(schedule::app::step::Flow::Yield);
            match outcome {
                Outcome::Pending { target } | Outcome::PendingReady { target } => {
                    pending |= 1 << u8::from(target);
                }
                Outcome::Complete { target, output } => {
                    assert!(target, "only the surviving accept may complete");
                    return Poll::Ready((output, this.peer.take().expect("connected peer")));
                }
                Outcome::Yielded { output, .. } => match output {},
            }
        }
        if registering {
            assert_eq!(pending, 3, "both accepts must be pending before connecting");
            this.peer = Some(
                peer::Peer::at(this.addr)
                    .try_read(scenario::TIMEOUT)
                    .expect("connect after waiter registration"),
            );
        }
        Poll::Pending
    }
}
