use std::{cell::Cell, marker::PhantomData, ops::ControlFlow, pin::Pin};

use dope_core::{
    driver::{self, route, settings},
    executor::raw,
    io::{
        event::{
            self,
            net::{connect, tuning},
        },
        socket::pending,
    },
};

pub struct Tuned<'a, 'place, 'd, ID: route::Identity, V, const N: usize> {
    pub pending: &'a mut [Option<o3::mem::slot::Occupied<'place, pending::Tuning<'d, V>>>; N],
    pub targets: [route::Operation<'d, ID, route::kind::Tuning>; N],
    pub done: &'a mut [Option<tuning::Completion<'d>>; N],
    pub count: &'a Cell<usize>,
}

impl<'d, ID: route::Identity, V, const N: usize> raw::Layout<'d> for Tuned<'_, '_, 'd, ID, V, N> {
    type Scope = PhantomData<ID>;
    type ParkPlan = ();
}

// SAFETY: each original pending descriptor remains exclusively borrowed by
// this installed owner, with its exact route retained until native completion.
unsafe impl<'d, ID: route::Identity, V, const N: usize> raw::App<'d>
    for Tuned<'_, '_, 'd, ID, V, N>
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: raw::Dispatch<'event, 'd, Self::Scope>,
        _: driver::schedule::Turn<'_, 'd>,
        _: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> ControlFlow<raw::Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            event::Selected::Tuning(member) => member,
            other => return ControlFlow::Break(other.into_dispatch()),
        };
        let this = this.get_mut();
        let index = this
            .targets
            .iter()
            .position(|target| target.matches(member.get().token()))
            .expect("completion addresses its live tuning target");
        assert!(this.pending[index].is_some());
        let (done, _) = member.take();
        assert!(this.done[index].replace(done).is_none());
        this.count.set(this.count.get() + 1);
        ControlFlow::Continue(())
    }
}

pub struct Connected<'a, 'place, 'd, const N: usize> {
    pub pending: &'a mut [Option<o3::mem::slot::Occupied<'place, pending::Connection<'d>>>; N],
    pub done: &'a mut [Option<connect::Completion<'d>>; N],
    pub count: &'a Cell<usize>,
}

impl<'d, const N: usize> raw::Layout<'d> for Connected<'_, '_, 'd, N> {
    type Scope = PhantomData<route::KeyTag<1>>;
    type ParkPlan = ();
}

// SAFETY: the original connection authorities remain exclusively borrowed by
// this installed owner through every completion and native quiescence.
unsafe impl<'d, const N: usize> raw::App<'d> for Connected<'_, '_, 'd, N> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<1>>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: raw::Dispatch<'event, 'd, Self::Scope>,
        _: driver::schedule::Turn<'_, 'd>,
        _: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> ControlFlow<raw::Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            event::Selected::Connect(member) => member,
            other => return ControlFlow::Break(other.into_dispatch()),
        };
        let this = this.get_mut();
        let index = this.count.get();
        let (done, _) = member.take();
        assert!(this.done[index].replace(done).is_none());
        this.count.set(index + 1);
        ControlFlow::Continue(())
    }
}

pub struct Notified<'a> {
    pub source: std::os::unix::net::UnixStream,
    pub observed: &'a Cell<usize>,
}

pub struct Dropped<'a, 'd> {
    pub target: route::Operation<'d, route::KeyTag<1>, route::kind::Tuning>,
    pub count: &'a Cell<usize>,
}

impl<'d> raw::Layout<'d> for Dropped<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<1>>;
    type ParkPlan = ();
}

// SAFETY: the native driver retains the abandoned tuning until its exact
// completion; this observer consumes that admitted terminal route once.
unsafe impl<'d> raw::App<'d> for Dropped<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<1>>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: raw::Dispatch<'event, 'd, Self::Scope>,
        _: driver::schedule::Turn<'_, 'd>,
        _: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> ControlFlow<raw::Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            event::Selected::Tuning(member) => member,
            other => return ControlFlow::Break(other.into_dispatch()),
        };
        assert!(this.target.matches(member.get().token()));
        this.count.set(this.count.get() + 1);
        ControlFlow::Continue(())
    }
}

impl std::os::fd::AsFd for Notified<'_> {
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        self.source.as_fd()
    }
}

impl dope_core::executor::Startup for Notified<'_> {
    type Error = std::convert::Infallible;

    fn observed(&self, _: dope_core::executor::Requested<Self>) -> ControlFlow<()> {
        self.observed.set(self.observed.get() + 1);
        ControlFlow::Continue(())
    }
}

pub struct BindAfterShutdown<'a>(pub &'a Cell<usize>);

impl<'d> dope_core::executor::root::Root<'d> for BindAfterShutdown<'_> {
    type Output = Result<
        (
            dope_core::io::fd::handles::Datagram<'d>,
            std::net::SocketAddr,
        ),
        dope_core::io::socket::install::Error,
    >;

    fn poll(
        context: dope_core::executor::root::Context<'_, 'd, Self>,
    ) -> std::task::Poll<Self::Output> {
        let (this, wake, _, driver) = context.into_parts();
        if this.0.get() == 0 {
            wake.wake();
            std::task::Poll::Pending
        } else {
            std::task::Poll::Ready(dope_core::io::socket::install::Install::bind_udp(
                driver,
                crate::common::LOCALHOST,
                crate::common::DATAGRAM,
            ))
        }
    }
}

pub struct Query<'a, 'd> {
    pub flights: &'a dope_core::driver::retained::flight::Slots<'d, route::KeyTag<0>>,
    pub target: route::Target<'d, route::KeyTag<0>>,
    pub fd: Option<dope_core::io::fd::handles::Descriptor<'d>>,
    pub probe: Option<&'a mut Option<dope_core::io::fd::handles::Descriptor<'d>>>,
    pub abandon: bool,
}

impl<'d> dope_core::executor::root::Root<'d> for Query<'_, 'd> {
    type Output = Option<Result<dope_core::io::socket::peer::Query<'d>, pending::Rejection<'d>>>;
    fn poll(
        context: dope_core::executor::root::Context<'_, 'd, Self>,
    ) -> std::task::Poll<Self::Output> {
        let (this, _, _, mut driver) = context.into_parts();
        let this = this.get_mut();
        let result = match this.fd.take() {
            Some(fd) => Some(dope_core::io::socket::peer::Query::try_new(
                &mut driver,
                this.flights,
                this.target,
                fd,
            )),
            None => None,
        };
        if matches!(
            &result,
            Some(Ok(dope_core::io::socket::peer::Query::Pending(_)))
        ) {
            if let Some(probe) = this.probe.as_deref_mut() {
                let listener = probe.take().expect("original listener");
                let index = listener.index();
                let error = dope_core::io::socket::peer::Query::try_new(
                    &mut driver,
                    this.flights,
                    this.target,
                    listener,
                )
                .map(|_| ())
                .expect_err("both native flights are occupied");
                let (listener, cause) = error.into_parts();
                assert!(matches!(cause, pending::Cause::Submit(_)));
                assert_eq!(listener.index(), index);
                *probe = Some(listener);
            }
        }
        std::task::Poll::Ready(match result {
            Some(Ok(dope_core::io::socket::peer::Query::Pending(pending))) if this.abandon => {
                drop(pending);
                None
            }
            result => result,
        })
    }
}

pub struct Shutdown(pub Cell<usize>);

impl dope_core::io::Report for &Shutdown {
    fn report(&mut self, event: dope_core::io::Reclaimed) {
        assert!(matches!(event, dope_core::io::Reclaimed::Shutdown));
        self.0.set(self.0.get() + 1);
    }
}
