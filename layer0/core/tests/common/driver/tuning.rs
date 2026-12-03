use dope_core::dope_sys::io::reactor::event::{Connect, Entry, Reclaimed, Report, kind};
use dope_core::io::event::Dispatch;
use std::{
    cell::Cell,
    convert,
    marker::PhantomData,
    net::SocketAddr,
    ops::ControlFlow,
    os::{
        fd::{AsFd, BorrowedFd},
        unix::net::UnixStream,
    },
    pin::Pin,
    task::Poll,
};

use crate::common;
use dope_core::{
    driver::{
        life::{Lifecycle, domain},
        retained::flight,
        route::{self, KeyTag},
        schedule::Turn,
        settings,
    },
    executor::{self, Build, root},
    io::{
        event,
        fd::handles::{Datagram, Descriptor},
        socket::{
            install::{self, Install},
            peer, pending,
        },
    },
};
use o3::mem::slot;

pub struct Tuned<'a, 'place, 'd, ID: route::Identity, const N: usize> {
    pub pending: &'a mut [Option<slot::Occupied<'place, pending::raw::Owner<'d, kind::Tuning>>>; N],
    pub targets: [route::Operation<'d, ID, kind::Tuning>; N],
    pub done: &'a mut Result<
        [Option<Entry<flight::Complete<'d>, kind::Tuning, Result<u32, dope_core::Errno>>>; N],
        Entry<flight::Complete<'d>, kind::Tuning, Result<u32, dope_core::Errno>>,
    >,
    pub count: &'a Cell<usize>,
}

impl<'d, ID: route::Identity, const N: usize> executor::raw::Layout<'d>
    for Tuned<'_, '_, 'd, ID, N>
{
    type Scope = PhantomData<ID>;
    type ParkPlan = ();
}

// SAFETY: each original pending descriptor remains exclusively borrowed by
// this installed owner, with its exact route retained until native completion.
unsafe impl<'d, ID: route::Identity, const N: usize> executor::raw::App<'d>
    for Tuned<'_, '_, 'd, ID, N>
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: Turn<'_, 'd>,
        _: &mut Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            event::Selected::Tuning(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        let this = this.get_mut();
        let (done, _) = member.take();
        if let Ok(slots) = this.done.as_mut() {
            let index = this
                .targets
                .iter()
                .position(|target| target.matches(done.token()));
            if let Some(index) = index
                && this.pending[index].is_some()
                && slots[index].is_none()
            {
                slots[index] = Some(done);
            } else {
                *this.done = Err(done);
            }
        }
        this.count.set(this.count.get() + 1);
        ControlFlow::Continue(())
    }
}

pub struct Connected<'a, 'place, 'd, const N: usize> {
    pub pending:
        &'a mut [Option<slot::Occupied<'place, pending::raw::Owner<'d, kind::Connect, ()>>>; N],
    pub done: &'a mut Result<
        [Option<Entry<flight::Complete<'d>, kind::Connect, Result<(), Connect>>>; N],
        Entry<flight::Complete<'d>, kind::Connect, Result<(), Connect>>,
    >,
    pub count: &'a Cell<usize>,
}

impl<'d, const N: usize> executor::raw::Layout<'d> for Connected<'_, '_, 'd, N> {
    type Scope = PhantomData<KeyTag<1>>;
    type ParkPlan = ();
}

// SAFETY: the original connection authorities remain exclusively borrowed by
// this installed owner through every completion and native quiescence.
unsafe impl<'d, const N: usize> executor::raw::App<'d> for Connected<'_, '_, 'd, N> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<1>>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: Turn<'_, 'd>,
        _: &mut Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            event::Selected::Connect(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        let this = this.get_mut();
        let index = this.count.get();
        let (done, _) = member.take();
        if let Ok(slots) = this.done.as_mut() {
            match slots.get_mut(index) {
                Some(slot) if slot.is_none() => *slot = Some(done),
                _ => *this.done = Err(done),
            }
        }
        this.count.set(index + 1);
        ControlFlow::Continue(())
    }
}

pub struct Notified<'a> {
    pub source: UnixStream,
    pub observed: &'a Cell<usize>,
}

pub struct Dropped<'a, 'd> {
    pub done:
        &'a Cell<Option<Entry<flight::Complete<'d>, kind::Tuning, Result<u32, dope_core::Errno>>>>,
    pub count: &'a Cell<usize>,
}

impl<'d> executor::raw::Layout<'d> for Dropped<'_, 'd> {
    type Scope = PhantomData<KeyTag<1>>;
    type ParkPlan = ();
}

// SAFETY: the native driver retains the abandoned tuning until its exact
// completion; this observer consumes that admitted terminal route once.
unsafe impl<'d> executor::raw::App<'d> for Dropped<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<1>>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: Turn<'_, 'd>,
        _: &mut Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            event::Selected::Tuning(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        this.done.set(Some(member.take().0));
        this.count.set(this.count.get() + 1);
        ControlFlow::Continue(())
    }
}

impl AsFd for Notified<'_> {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.source.as_fd()
    }
}

impl executor::Startup for Notified<'_> {
    type Error = convert::Infallible;
    type Target = convert::Infallible;

    fn failed(target: &Self::Target) {
        match *target {}
    }

    fn observed(&self, _: executor::Requested<Self>) -> ControlFlow<()> {
        self.observed.set(self.observed.get() + 1);
        ControlFlow::Continue(())
    }
}

impl Build for Notified<'_> {
    type Shutdown = Self;
    fn try_build(
        self,
        config: settings::Config,
    ) -> Result<domain::Generation<Self>, executor::Error> {
        Ok(().try_build(config)?.fd(self)?)
    }
}

pub struct Bind<'a>(pub &'a Cell<usize>);

impl<'d> root::Root<'d> for Bind<'_> {
    type Output = Result<(Datagram<'d>, SocketAddr), install::Error>;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (this, wake, _, driver) = context.into_parts();
        if this.0.get() == 0 {
            wake.wake();
            Poll::Pending
        } else {
            Poll::Ready(Install::bind_udp(
                driver,
                common::LOCALHOST,
                common::DATAGRAM,
            ))
        }
    }
}

pub struct Query<'a, 'd> {
    pub flights: &'a flight::raw::Slots<'d, KeyTag<0>>,
    pub target: route::Target<'d, KeyTag<0>>,
    pub fd: Option<Descriptor<'d>>,
    pub probe: Option<&'a mut Option<Descriptor<'d>>>,
    pub abandon: bool,
}

impl<'d> root::Root<'d> for Query<'_, 'd> {
    type Output = (
        Option<Result<peer::Query<'d>, pending::Rejection<'d>>>,
        Option<Result<peer::Query<'d>, pending::Rejection<'d>>>,
    );
    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (this, _, _, mut driver) = context.into_parts();
        let this = this.get_mut();
        let result = match this.fd.take() {
            Some(fd) => Some(peer::Query::try_new(
                &mut driver,
                this.flights,
                this.target,
                fd,
            )),
            None => None,
        };
        let probe = if matches!(&result, Some(Ok(peer::Query::Pending(_)))) {
            match this.probe.as_deref_mut().and_then(Option::take) {
                Some(listener) => Some(peer::Query::try_new(
                    &mut driver,
                    this.flights,
                    this.target,
                    listener,
                )),
                None => None,
            }
        } else {
            None
        };
        let result = match result {
            Some(Ok(peer::Query::Pending(pending))) if this.abandon => {
                drop(pending);
                None
            }
            result => result,
        };
        Poll::Ready((result, probe))
    }
}

pub struct Shutdown(pub Cell<usize>, pub Cell<Option<crate::common::Reported>>);

impl Report for &Shutdown {
    type Event = crate::common::Reported;

    fn report(&mut self, event: crate::common::Reported) {
        if matches!(event, Reclaimed::Shutdown) {
            self.0.set(self.0.get() + 1);
        } else {
            self.1.set(self.1.take().or(Some(event)));
        }
    }
}
