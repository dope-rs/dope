use dope_core::dope_sys::io::reactor::event::{Entry, Item, Kind, Report, kind};
use dope_core::{dope_sys::io::reactor::event, io::event::Selected};
use std::{
    cell::Cell,
    io,
    marker::PhantomData,
    net::{SocketAddr, TcpStream},
    ops::ControlFlow,
    pin::Pin,
    task::Poll,
    time::Duration,
};

use dope_core::{
    driver::{
        life::{self, finish},
        retained::{
            accept::{Readiness, Slots},
            arm, flight,
        },
        route, schedule, settings,
    },
    executor::{self, drive, root, session},
    io::{
        event::{Dispatch, net::accept},
        fd::handles,
    },
};

pub struct Capture<'a, 'd, ID: route::App> {
    pub flights: &'a flight::raw::Slots<'d, ID>,
    pub done: &'a Cell<Option<event::raw::Completion<'d, flight::Complete<'d>>>>,
}

impl<'d, ID: route::App> executor::raw::Layout<'d> for Capture<'_, 'd, ID> {
    type Scope = PhantomData<ID>;
    type ParkPlan = ();
}

// SAFETY: the caller keeps the original listener, requests and flight storage
// through this installed observer's quiescence. Each native output is retained once.
unsafe impl<'d, ID: route::App> executor::raw::App<'d> for Capture<'_, 'd, ID> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        assert!(
            this.done
                .replace(Some(event.into_event().into_inner()))
                .is_none()
        );
        ControlFlow::Continue(())
    }
}

pub struct Next<'a, 'd>(pub &'a Cell<Option<event::raw::Completion<'d, flight::Complete<'d>>>>);

impl<'d> root::Root<'d> for Next<'_, 'd> {
    type Output = Kind<'d, flight::Complete<'d>>;
    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (this, wake, _, _) = context.into_parts();
        if let Some(event) = this.0.take() {
            Poll::Ready(event.into_kind())
        } else {
            wake.wake();
            Poll::Pending
        }
    }
}

pub struct Ready;

impl<'d> root::Root<'d> for Ready {
    type Output = ();
    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<()> {
        let (_, wake, _, driver) = context.into_parts();
        if matches!(Readiness::from(driver.driver_ref()), Readiness::Ready) {
            Poll::Ready(())
        } else {
            wake.wake();
            Poll::Pending
        }
    }
}

pub struct Eof<'a, P: io::Read>(pub &'a mut P);

impl<'d, P: io::Read> root::Root<'d> for Eof<'_, P> {
    type Output = io::Result<usize>;
    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (this, wake, _, _) = context.into_parts();
        match this.get_mut().0.read(&mut [0]) {
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) =>
            {
                wake.wake();
                Poll::Pending
            }
            result => Poll::Ready(result),
        }
    }
}

#[derive(Debug)]
pub enum Failure {
    Drive(drive::Error),
    Peer(io::Error),
    Kind,
}

impl<'a, 'd> Next<'a, 'd> {
    pub fn connect<'life, D, Q, R: Report<Event = crate::common::Reported>>(
        self,
        app: &mut session::App<'_, 'life, 'd, D, R, Q>,
        address: SocketAddr,
    ) -> Result<
        (
            TcpStream,
            Entry<
                flight::Complete<'d>,
                kind::Accept,
                Item<Result<handles::Descriptor<'d>, accept::Failure>>,
            >,
        ),
        Failure,
    >
    where
        D: executor::raw::App<'d>,
        Q: executor::Startup,
    {
        let timeout = Duration::from_secs(1);
        app.drive_on(timeout, Ready).map_err(Failure::Drive)?;
        let peer = TcpStream::connect(address).map_err(Failure::Peer)?;
        peer.set_nonblocking(true).map_err(Failure::Peer)?;
        match app.drive_on(timeout, self).map_err(Failure::Drive)? {
            Kind::Accept(done) => Ok((peer, done)),
            _ => Err(Failure::Kind),
        }
    }
}

pub struct Owner<'a, 'd> {
    pub lanes: &'a mut Slots<'d, route::KeyTag<0, kind::Accept>>,
    pub state: &'a mut arm::State<'d, route::KeyTag<0, kind::Accept>>,
}

impl<'d> executor::raw::Layout<'d> for Owner<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<0, kind::Accept>>;
    type ParkPlan = ();
}

// SAFETY: both retained accept owners remain exclusively borrowed and their
// listener and flight storage stay alive until this session completes quiescence.
unsafe impl<'d> executor::raw::App<'d> for Owner<'_, 'd> {
    const ROUTES: settings::Routes =
        settings::Routes::singleton::<route::KeyTag<0, kind::Accept>>();

    fn finish(
        this: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        finish: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        let this = this.get_mut();
        this.lanes.finish(finish);
        this.state.finish(finish);
    }
}

pub struct Accepted<'a, 'd> {
    pub listener: handles::Descriptor<'d>,
    pub flight: flight::Flight<'d, kind::Accept>,
    pub result: &'a Cell<Option<handles::Descriptor<'d>>>,
    pub count: &'a Cell<usize>,
}

impl<'d> executor::raw::Layout<'d> for Accepted<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<2, kind::Accept>>;
    type ParkPlan = ();
}

// SAFETY: the listener and exact accept flight remain owned through native
// quiescence; only their admitted completion can publish the accepted descriptor.
unsafe impl<'d> executor::raw::App<'d> for Accepted<'_, 'd> {
    const ROUTES: settings::Routes =
        settings::Routes::singleton::<route::KeyTag<2, kind::Accept>>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            Selected::Accept(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        assert!(this.flight.matches(member.get().token()));
        let (done, _) = member.take();
        let result = done.into_batch().2;
        assert!(result.is_ok(), "accept with held receive buffers");
        if let Ok(fd) = result {
            assert!(this.result.replace(Some(fd)).is_none());
            this.count.set(this.count.get() + 1);
        }
        ControlFlow::Continue(())
    }
}

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core, driver = 'd)]
pub struct Receiving<'a, 'd> {
    #[pin]
    #[app]
    pub receive: super::Received<'a, 'd, 1>,
    #[pin]
    #[app]
    pub accept: Accepted<'a, 'd>,
}
