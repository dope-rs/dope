use dope::core::dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{Kind, Reclaimed, Report},
};
use o3::{base::num::Epoch, depot::arena::slab::external};
use std::{
    cell::Cell,
    net::{SocketAddr, TcpListener},
    ops::ControlFlow,
    pin::Pin,
    task::Poll,
};

use dope::core::driver::{
    self,
    life::{self, finish},
    route::{self, kind},
    schedule::{self, ready::task::owner},
    settings::{self, claim, errors},
};
use dope::core::executor::task::{
    Fiber,
    context::wake::RootWaker,
    storage::{
        Scope,
        fixed::{
            Id,
            local::Removal,
            schedule::{Pool, queue, result::Selection},
        },
    },
};
use dope::core::executor::{self, root};
use dope::core::io::{
    event::{Dispatch, net::accept::Failure},
    fd::handles,
    socket::{self, install::Install, option::Set},
};
use dope::manifold::network::wire::Identity;
use dope::net;
use dope::net::tcp::Tcp;
use dope_fiber::net::server::{self, accept::Accept};
use dope_test::harness::{peer, scenario};
use o3::{alloc, base::Either};

use crate::common::storage::policies::{self, owner::Tasks};

pub struct Native;

#[derive(Default)]
pub struct NativeReport {
    pub cause: Cell<Option<Failure>>,
    pub count: Cell<usize>,
}

impl Report for &NativeReport {
    type Event = crate::common::Reported;

    fn report(&mut self, event: crate::common::Reported) {
        self.count.set(self.count.get() + 1);
        if let Reclaimed::AcceptRoute {
            cause,
            flow: Flow::Last,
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

    fn census(app: Pin<&Self>, counts: &mut executor::raw::Census) -> Result<(), alloc::Overflow> {
        L::census(app.project_ref().inner, counts)
    }

    unsafe fn sweep<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        sweep: &mut schedule::raw::Sweep<
            'driver,
            'turn,
            'd,
            impl Report<Event = crate::common::Reported>,
        >,
    ) where
        'd: 'driver + 'turn,
    {
        // SAFETY: this is the same pinned owner visited by census.
        unsafe { L::sweep(app.project().inner, sweep) };
    }

    unsafe fn park<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        // SAFETY: the projection retains the installed root, driver, and turn.
        unsafe { L::park(app.project().inner, turn, driver) };
    }

    fn admit(app: Pin<&Self>, needs: &mut claim::Needs) -> Result<(), errors::Claim> {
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
        target: route::Erased<'d, kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        // SAFETY: the declared routes and original installed owner are unchanged.
        unsafe { L::activate(app.project().inner, target, turn, driver) }
    }

    fn has_receiver(app: Pin<&Self>, route: route::Route) -> bool {
        L::has_receiver(app.project_ref().inner, route)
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
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        L::shutdown(app.project().inner, turn, driver);
    }

    fn finish(
        app: Pin<&mut Self>,
        install: life::Install<'_, 'd>,
        finish: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        L::finish(app.project().inner, install, finish);
    }

    fn dispatch<'event>(
        owner: Pin<&mut Self>,
        done: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let (bit, deferred) = match done.as_ref() {
            Kind::Accept(done) => (1, done.data().is_ok()),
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
    pub tasks: Scope<'s, Pin<&'s mut Pool<'d, Accept<'a, 'w, 'd, Identity>, (), bool, Tasks>>>,
    pub owner: owner::Owner<Tasks>,
    pub handle: server::Handle<'a, 'w, 'd, Identity>,
    pub accepted: &'a Cell<bool>,
    pub addr: SocketAddr,
    pub peer: Option<peer::Stream<'a>>,
    pub first: Option<Id<'s, 'd, (), external::Key<Epoch>>>,
}

impl<'a, 'w, 'd: 'w> root::Root<'d> for CancelFirst<'_, 'a, 'w, 'd> {
    type Output = Result<
        (
            <Accept<'a, 'w, 'd, Identity> as Fiber<'d>>::Output,
            Option<peer::Stream<'a>>,
        ),
        Either<queue::Error<Tasks>, peer::Error>,
    >;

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
        let fresh = this.peer.is_none();
        if fresh {
            let parent = RootWaker::from(target);
            for target in [false, true] {
                let id = this
                    .tasks
                    .try_admit(this.owner, parent)
                    .map_err(Either::Left)?
                    .insert((this.handle.accept(), target));
                if !target {
                    this.first = Some(id);
                }
            }
        }
        let mut pending = 0;
        loop {
            let outcome = match this
                .tasks
                .as_mut()
                .select(owner::Scope::Exact(this.owner), work)
            {
                Selection::Ready(item) => policies::poll(item, &mut driver),
                Selection::Idle | Selection::Yielded => break,
            };
            this.tasks.as_mut().wake(owner::Scope::Exact(this.owner));
            match outcome {
                (target, Poll::Pending) => {
                    pending |= 1 << u8::from(target);
                }
                (target, Poll::Ready(output)) => {
                    assert!(target, "only the surviving accept may complete");
                    return Poll::Ready(Ok((output, this.peer.take())));
                }
            }
        }
        if fresh {
            assert_eq!(pending, 3, "both accepts must be pending before connecting");
            this.peer = Some(
                peer::Peer::at(this.addr)
                    .try_read(scenario::TIMEOUT)
                    .map_err(Either::Right)?,
            );
        }
        Poll::Pending
    }
}
