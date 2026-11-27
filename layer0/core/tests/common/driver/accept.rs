use dope_core::{
    driver::{
        self, life,
        retained::{accept::Readiness, flight},
        route, settings,
    },
    executor::{raw, root},
    io,
};
use std::{cell::Cell, marker::PhantomData, ops::ControlFlow, pin::Pin, task::Poll};

pub struct Capture<'a, 'd, ID: route::App> {
    pub flights: &'a flight::Slots<'d, ID>,
    pub done: &'a Cell<Option<io::Event<'d>>>,
}

impl<'d, ID: route::App> raw::Layout<'d> for Capture<'_, 'd, ID> {
    type Scope = PhantomData<ID>;
    type ParkPlan = ();
}

// SAFETY: the caller keeps the original listener, requests and flight storage
// through this installed observer's quiescence. Each native output is retained once.
unsafe impl<'d, ID: route::App> raw::App<'d> for Capture<'_, 'd, ID> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: raw::Dispatch<'event, 'd, Self::Scope>,
        _: driver::schedule::Turn<'_, 'd>,
        _: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> ControlFlow<raw::Dispatch<'event, 'd, Self::Scope>> {
        assert!(
            this.done
                .replace(Some(event.into_event().into_inner()))
                .is_none()
        );
        ControlFlow::Continue(())
    }
}

pub struct Next<'a, 'd>(pub &'a Cell<Option<io::Event<'d>>>);

impl<'d> root::Root<'d> for Next<'_, 'd> {
    type Output = io::event::Kind<'d>;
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

pub struct Eof<'a, P: std::io::Read>(pub &'a mut P);

impl<'d, P: std::io::Read> root::Root<'d> for Eof<'_, P> {
    type Output = std::io::Result<usize>;
    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (this, wake, _, _) = context.into_parts();
        match this.get_mut().0.read(&mut [0]) {
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                ) =>
            {
                wake.wake();
                Poll::Pending
            }
            result => Poll::Ready(result),
        }
    }
}

pub fn connect<'life, 'd, D, Q, Report: io::Report>(
    app: &mut dope_core::executor::session::App<'_, 'life, 'd, D, Report, Q>,
    done: &Cell<Option<io::Event<'d>>>,
    address: std::net::SocketAddr,
) -> (std::net::TcpStream, io::event::net::accept::Completion<'d>)
where
    D: raw::App<'d>,
    Q: dope_core::executor::Startup,
{
    let timeout = std::time::Duration::from_secs(1);
    app.drive_for(timeout, Ready)
        .expect("descriptor retirement");
    let peer = std::net::TcpStream::connect(address).expect("peer");
    peer.set_nonblocking(true).expect("nonblocking peer");
    let done = match app.drive_for(timeout, Next(done)).expect("native accept") {
        io::event::Kind::Accept(done) => Some(done),
        _ => None,
    }
    .expect("accept completion");
    (peer, done)
}

pub struct Owner<'a, 'd> {
    pub lanes: &'a mut dope_core::driver::retained::accept::Slots<
        'd,
        dope_core::driver::route::KeyTag<0, dope_core::driver::route::kind::Accept>,
    >,
    pub state: &'a mut dope_core::driver::retained::arm::raw::State<
        'd,
        dope_core::driver::route::KeyTag<0, dope_core::driver::route::kind::Accept>,
    >,
}

impl<'d> dope_core::executor::raw::Layout<'d> for Owner<'_, 'd> {
    type Scope = std::marker::PhantomData<
        dope_core::driver::route::KeyTag<0, dope_core::driver::route::kind::Accept>,
    >;
    type ParkPlan = ();
}

// SAFETY: both retained accept owners remain exclusively borrowed and their
// listener and flight storage stay alive until this session completes quiescence.
unsafe impl<'d> dope_core::executor::raw::App<'d> for Owner<'_, 'd> {
    const ROUTES: dope_core::driver::settings::Routes =
        dope_core::driver::settings::Routes::singleton::<
            dope_core::driver::route::KeyTag<0, dope_core::driver::route::kind::Accept>,
        >();

    fn finish(
        this: std::pin::Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        finish: &mut life::finish::Finish<'_, 'd, impl dope_core::io::Report>,
    ) {
        let this = this.get_mut();
        this.lanes.finish(finish);
        this.state.finish(finish);
    }
}

pub struct Accepted<'a, 'd> {
    pub listener: dope_core::io::fd::handles::Descriptor<'d>,
    pub flight:
        dope_core::driver::retained::flight::Flight<'d, dope_core::driver::route::kind::Accept>,
    pub result: &'a std::cell::Cell<Option<dope_core::io::fd::handles::Descriptor<'d>>>,
    pub count: &'a std::cell::Cell<usize>,
}

impl<'d> dope_core::executor::raw::Layout<'d> for Accepted<'_, 'd> {
    type Scope = std::marker::PhantomData<
        dope_core::driver::route::KeyTag<2, dope_core::driver::route::kind::Accept>,
    >;
    type ParkPlan = ();
}

// SAFETY: the listener and exact accept flight remain owned through native
// quiescence; only their admitted completion can publish the accepted descriptor.
unsafe impl<'d> dope_core::executor::raw::App<'d> for Accepted<'_, 'd> {
    const ROUTES: dope_core::driver::settings::Routes =
        dope_core::driver::settings::Routes::singleton::<
            dope_core::driver::route::KeyTag<2, dope_core::driver::route::kind::Accept>,
        >();

    fn dispatch<'event>(
        this: std::pin::Pin<&mut Self>,
        event: dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>,
        _: dope_core::driver::schedule::Turn<'_, 'd>,
        _: &mut dope_core::driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> ControlFlow<dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            dope_core::io::event::Selected::Accept(member) => member,
            other => return ControlFlow::Break(other.into_dispatch()),
        };
        assert!(this.flight.matches(member.get().token()));
        let (done, _) = member.take();
        let result = match done.into_parts().2 {
            dope_core::io::event::net::accept::Outcome::Accepted(fd) => Ok(fd),
            dope_core::io::event::net::accept::Outcome::Failed(error) => Err(error),
        };
        assert!(
            this.result
                .replace(Some(result.expect("accept with held receive buffers")))
                .is_none()
        );
        this.count.set(this.count.get() + 1);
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
