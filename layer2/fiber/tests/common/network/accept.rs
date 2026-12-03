use dope::core::io::event::Dispatch;
use std::{
    cell::Cell,
    net::{SocketAddr, TcpListener},
    ops::ControlFlow,
    pin::Pin,
    task::Poll,
};

use dope::core::driver::schedule::{self, ready::task::owner as task_owner};
use dope::core::executor;
use dope::core::executor::root;
use dope::core::executor::task::{
    Fiber,
    context::wake::RootWaker,
    storage::{
        fixed::{
            local::Removal,
            schedule::{self as storage, result::Selection},
        },
        scope::Scope,
    },
};
use dope::core::io::event::Kind;
use dope::core::io::fd::handles;
use dope::core::io::socket;
use dope::core::io::socket::install::Install;
use dope::core::io::socket::option::Set;
use dope::core::{
    driver::{self, life, settings},
    io,
};
use dope::manifold::network::wire::Identity;
use dope::net;
use dope::net::tcp::Tcp;
use dope_fiber::net::server::{self, accept::Accept};
use dope_test::harness::{peer, scenario};

use crate::common::storage::policies::owner;

pub struct Native;

#[derive(Default)]
pub struct NativeReport {
    pub cause: Cell<Option<io::event::net::accept::Failure>>,
    pub count: Cell<usize>,
}

impl io::Report for &NativeReport {
    fn report(&mut self, event: io::Reclaimed) {
        self.count.set(self.count.get() + 1);
        if let io::Reclaimed::AcceptRoute {
            cause,
            flow: io::event::batch::Flow::Last,
            ..
        } = event
        {
            self.cause.set(Some(cause));
        }
    }
}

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
        driver: &mut driver::Local<'d>,
        addr: &SocketAddr,
        cap: socket::Backlog,
        config: &Self::ListenerConfig,
    ) -> Result<(handles::Descriptor<'d>, SocketAddr), net::BindingError> {
        <Tcp as net::Listen>::bind(driver, addr, cap, config)
    }

    fn adopt<'d>(
        driver: &mut driver::Local<'d>,
        bound: TcpListener,
    ) -> Result<(handles::Descriptor<'d>, SocketAddr), net::BindingError> {
        Install::adopt_stream(&mut *driver, bound.into()).map_err(net::BindingError::Bootstrap)
    }
}

#[pin_project::pin_project]
pub struct App<'a, L> {
    #[pin]
    inner: L,
    seen: &'a Cell<u8>,
    failure: &'a Cell<Option<Error>>,
    accepted: Option<&'a Cell<bool>>,
}

impl<'a, L> App<'a, L> {
    pub fn new(
        inner: L,
        seen: &'a Cell<u8>,
        failure: &'a Cell<Option<Error>>,
        accepted: Option<&'a Cell<bool>>,
    ) -> Self {
        Self {
            inner,
            seen,
            failure,
            accepted,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Accept,
    Tuning,
}

impl<'d, L: executor::raw::Layout<'d>> executor::raw::Layout<'d> for App<'_, L> {
    type Scope = L::Scope;
    type ParkPlan = L::ParkPlan;
}

// SAFETY: the fixture retains and forwards the same pinned installed listener.
// Dispatch consumes scheduler credits once before forwarding each completion kind.
unsafe impl<'d, L: executor::raw::App<'d>> executor::raw::App<'d> for App<'_, L> {
    const ROUTES: settings::Routes = L::ROUTES;
    const DISPATCH_ROUTES: settings::Routes = L::DISPATCH_ROUTES;
    const WAKE_ROUTES: settings::Routes = L::WAKE_ROUTES;
    const COORDS: usize = L::COORDS;
    const PARK: bool = L::PARK;

    fn census(app: Pin<&Self>, counts: &mut executor::raw::Census) -> Option<()> {
        L::census(app.project_ref().inner, counts)
    }

    unsafe fn sweep<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        sweep: &mut schedule::raw::Sweep<'driver, 'turn, 'd, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        // SAFETY: this is the same pinned owner visited by census.
        unsafe { L::sweep(app.project().inner, sweep) };
    }

    unsafe fn park<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        // SAFETY: the projection retains the installed root, driver, and turn.
        unsafe { L::park(app.project().inner, turn, driver) };
    }

    fn admit(
        app: Pin<&Self>,
        needs: &mut settings::claim::Needs,
    ) -> Result<(), settings::errors::Claim> {
        L::admit(app.project_ref().inner, needs)
    }

    unsafe fn released(app: Pin<&mut Self>) {
        // SAFETY: the enclosing fixture has no remaining external clients.
        unsafe { L::released(app.project().inner) };
    }

    fn install(app: Pin<&mut Self>, install: life::Install<'_, 'd>) {
        L::install(app.project().inner, install);
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        target: driver::route::Erased<'d, driver::route::kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        // SAFETY: the declared routes and original installed owner are unchanged.
        unsafe { L::activate(app.project().inner, target, turn, driver) }
    }

    fn has_dispatch_owner(app: Pin<&Self>, route: driver::route::Route) -> bool {
        L::has_dispatch_owner(app.project_ref().inner, route)
    }

    fn progress<const STOP: bool>(
        app: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        L::progress::<STOP>(app.project_ref().inner, view, state)
    }

    fn shutdown(
        app: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        L::shutdown(app.project().inner, turn, driver);
    }

    fn finish(
        app: Pin<&mut Self>,
        install: life::Install<'_, 'd>,
        finish: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        L::finish(app.project().inner, install, finish);
    }

    fn dispatch<'event>(
        owner: Pin<&mut Self>,
        done: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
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
    pub tasks: Scope<
        's,
        Pin<&'s mut storage::Storage<'d, Accept<'a, 'w, 'd, Identity>, (), bool, owner::Tasks>>,
    >,
    pub owner: task_owner::Owner<owner::Tasks>,
    pub handle: server::Handle<'a, 'w, 'd, Identity>,
    pub accepted: &'a Cell<bool>,
    pub addr: SocketAddr,
    pub peer: Option<peer::Stream<'static>>,
    pub first: Option<storage::Id<'s, 'd, ()>>,
}

impl<'a, 'w, 'd: 'w> root::Root<'d> for CancelFirst<'_, 'a, 'w, 'd> {
    type Output = (
        <Accept<'a, 'w, 'd, Identity> as Fiber<'d>>::Output,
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
                .try_admit(this.owner, parent)
                .ok()
                .expect("first accept task")
                .insert((this.handle.accept(), false));
            let _second = this
                .tasks
                .try_admit(this.owner, parent)
                .ok()
                .expect("second accept task")
                .insert((this.handle.accept(), true));
            this.first = Some(first);
        }
        let mut pending = 0;
        loop {
            let outcome = match this
                .tasks
                .as_mut()
                .select(task_owner::Scope::Exact(this.owner), work)
            {
                Selection::Ready(item) => crate::common::storage::policies::poll(item, &mut driver),
                Selection::Idle | Selection::Yielded => break,
            };
            this.tasks
                .as_mut()
                .wake(task_owner::Scope::Exact(this.owner));
            match outcome {
                (target, Poll::Pending) => {
                    pending |= 1 << u8::from(target);
                }
                (target, Poll::Ready(output)) => {
                    assert!(target, "only the surviving accept may complete");
                    return Poll::Ready((output, this.peer.take().expect("connected peer")));
                }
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
