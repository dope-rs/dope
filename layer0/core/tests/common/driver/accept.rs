use dope_core::dope_sys::io::{
    reactor::{
        complete::flags::Flow,
        event::{Report, kind},
    },
    socket::addr,
};
use dope_core::executor::root::Runner as _;
use dope_core::{
    io::event::Selected,
    io::event::{Entry, Item, Kind},
};
use o3::alloc;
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
    dope_sys::engine::admit,
    driver::{
        self,
        life::finish,
        retained::{
            accept::{Readiness, Slots},
            arm, flight,
        },
        route,
    },
    executor::{self, drive, root, session},
    io::{
        event::{Dispatch, net::accept},
        fd::handles::Descriptor,
        socket::{
            BindError, Listener,
            install::{self, Install},
            peer::Query,
            pending,
        },
    },
    ring::{Engine, Spec},
};

type Route = route::KeyTag<0, kind::Accept>;
type Peers<'d> = flight::raw::Slots<'d, Route, addr::Storage>;

#[derive(Debug)]
pub enum Listen {
    Bind(BindError),
    Install(install::Error),
}

pub struct Capture<'a, 'd, ID: route::App, B: Copy + 'd> {
    pub flights: &'a flight::raw::Slots<'d, ID, B>,
    pub done: &'a Cell<Option<Kind<'d>>>,
}

impl<'d, ID: route::App, B: Copy + 'd> executor::Observer<'d> for Capture<'_, 'd, ID, B> {
    type Scope = PhantomData<ID>;

    fn receive<'event>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        assert!(
            this.done
                .replace(Some(event.into_event().into_inner()))
                .is_none()
        );
        ControlFlow::Continue(())
    }
}

type Answer<'d> = Result<Query<'d>, pending::Rejection<'d>>;

pub struct Ask<'a, 'd> {
    pub flights: &'a flight::raw::Slots<'d, route::KeyTag<0>>,
    pub target: route::Target<'d, route::KeyTag<0>>,
    pub fd: Option<Descriptor<'d>>,
    pub probe: Option<&'a mut Option<Descriptor<'d>>>,
    pub abandon: bool,
}

impl<'d> root::Root<'d> for Ask<'_, 'd> {
    type Output = (Option<Answer<'d>>, Option<Answer<'d>>);

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (this, _, _, driver) = context.into_parts();
        let this = this.get_mut();
        let Some(fd) = this.fd.take() else {
            return Poll::Ready((None, None));
        };
        let query = this.flights.peer(driver, this.target, fd);
        if !matches!(query, Ok(Query::Pending(_))) {
            return Poll::Ready((Some(query), None));
        }
        let probe = match this.probe.take().and_then(Option::take) {
            Some(listener) => Some(this.flights.peer(driver, this.target, listener)),
            None => None,
        };
        Poll::Ready(((!this.abandon).then_some(query), probe))
    }
}

pub struct Next<'a, 'd>(pub &'a Cell<Option<Kind<'d>>>);

impl<'d> root::Root<'d> for Next<'_, 'd> {
    type Output = Kind<'d>;
    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (this, wake, _, _) = context.into_parts();
        if let Some(event) = this.0.take() {
            Poll::Ready(event)
        } else {
            wake.wake();
            Poll::Pending
        }
    }
}

pub struct Cancel<'a, 'd>(pub &'a flight::Flight<'d, kind::AcceptFd>);

impl<'d> Cancel<'_, 'd> {
    pub fn check(self, event: Kind<'d>) {
        let Kind::AcceptFd(done) = event else {
            unreachable!("cancel");
        };
        let (token, flow, result) = done.into_batch();
        assert!(self.0.matches(token));
        assert_eq!(flow, Flow::Last);
        assert!(matches!(result, Err(dope_core::Errno::CANCELED)));
    }
}

impl<'d> root::Root<'d> for Cancel<'_, 'd> {
    type Output = Result<admit::Cancelled, admit::Error<<Engine as Spec>::Reject>>;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (this, _, _, driver) = context.into_parts();
        Poll::Ready(this.0.try_cancel(driver))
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

type Completion<'d> = Entry<'d, kind::Accept, Item<Result<Descriptor<'d>, accept::Failure>>>;

impl<'d> Next<'_, 'd> {
    pub fn connect<'life, D, Q, R: Report<Event = crate::common::Reported>>(
        self,
        app: &mut session::App<'_, 'life, 'd, D, R, Q>,
        address: SocketAddr,
    ) -> Result<(TcpStream, Completion<'d>), Failure>
    where
        D: executor::raw::App<'d>,
        Q: executor::Startup,
    {
        let timeout = Duration::from_secs(1);
        app.run_turns(timeout, Ready).map_err(Failure::Drive)?;
        let peer = TcpStream::connect(address).map_err(Failure::Peer)?;
        peer.set_nonblocking(true).map_err(Failure::Peer)?;
        match app.run_turns(timeout, self).map_err(Failure::Drive)? {
            Kind::Accept(done) => Ok((peer, done)),
            _ => Err(Failure::Kind),
        }
    }
}

pub struct Owner<'a, 'd> {
    pub lanes: &'a mut Slots<'d, Route>,
    pub state: &'a mut arm::State<'d, Route>,
}

impl<'d> Owner<'_, 'd> {
    pub fn listen(driver: &mut driver::Local<'d>) -> Result<(Descriptor<'d>, SocketAddr), Listen> {
        let listener = Listener::bind(crate::common::LOCALHOST).map_err(Listen::Bind)?;
        Install::adopt_bound(driver, listener).map_err(Listen::Install)
    }

    pub fn arm(
        driver: &mut driver::Local<'d>,
        lanes: &mut Slots<'d, Route>,
        flights: &Peers<'d>,
        listener: &Descriptor<'d>,
    ) {
        let lane = lanes.get_mut(0).and_then(|lane| lane.begin());
        assert!(lane.is_some_and(|arming| matches!(
            arming.submit(driver, flights, listener),
            arm::Submission::Armed
        )));
    }

    pub fn try_peers<const N: usize>(
        driver: &mut driver::Local<'d>,
    ) -> Result<Peers<'d>, alloc::Error> {
        let need =
            flight::Need::<Route>::new(flight::Capacity::fixed::<N>()).with_tail::<addr::Storage>();
        Ok(driver.storage().try_flights(need)?.slots())
    }
}

impl<'d> executor::Observer<'d> for Owner<'_, 'd> {
    type Scope = PhantomData<Route>;

    fn finished(
        this: Pin<&mut Self>,
        finish: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        let this = this.get_mut();
        this.lanes.finish(finish);
        this.state.finish(finish);
    }
}

pub struct Accepted<'a, 'd> {
    pub listener: Descriptor<'d>,
    pub flight: flight::Flight<'d, kind::Accept>,
    pub result: &'a Cell<Option<Descriptor<'d>>>,
    pub count: &'a Cell<usize>,
}

impl<'d> executor::Observer<'d> for Accepted<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<2, kind::Accept>>;

    fn receive<'event>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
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
