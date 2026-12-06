use dope_core::dope_sys::io::reactor::event::{Connect, Entry, Reclaimed, Report, kind};
use dope_core::io::event::Dispatch;
use std::{
    cell::Cell,
    convert,
    marker::PhantomData,
    mem::MaybeUninit,
    net::SocketAddr,
    ops::ControlFlow,
    os::{
        fd::{AsFd, BorrowedFd},
        unix::net::UnixStream,
    },
    pin::Pin,
    task::Poll,
    time::Duration,
};

use crate::common::{self, wake::Seen};
use dope_core::{
    Errno,
    driver::{
        life::{Core, Lifecycle},
        retained::flight,
        route::{self, KeyTag},
        schedule::Turn,
        settings,
    },
    executor::{
        self, drive, root,
        session::{self, PROPAGATE},
    },
    io::{
        event,
        fd::handles::{Datagram, Descriptor},
        socket::{
            install::{self, Install},
            option::Tuning,
            peer, pending,
        },
    },
};
use o3::mem::slot;

type Completion<'d> = Entry<flight::Complete<'d>, kind::Tuning, Result<u32, Errno>>;
type SessionError = session::Error<Result<usize, drive::Error>>;
type Unexpected = (route::Token, Result<u32, Errno>);

#[derive(Debug)]
pub enum Mismatch {
    Missing,
    Authority,
}

#[derive(Debug)]
pub enum Failure<'e> {
    Drive(drive::Error),
    Session(slot::Occupied<'e, SessionError>),
    Unexpected(Unexpected),
    Complete(Mismatch),
}

pub struct Tuned<'a, 'd, ID: route::Identity, const N: usize> {
    pub targets: [Option<route::Operation<'d, ID, kind::Tuning>>; N],
    pub done: &'a mut Result<[Option<Completion<'d>>; N], Unexpected>,
    pub count: &'a Cell<usize>,
}

impl<'d, ID: route::Identity, const N: usize> executor::raw::Layout<'d> for Tuned<'_, 'd, ID, N> {
    type Scope = PhantomData<ID>;
    type ParkPlan = ();
}

// SAFETY: this observer only consumes terminal tuning entries on its admitted
// route. Descriptor and native flight ownership stay with the submitter or driver.
unsafe impl<'d, ID: route::Identity, const N: usize> executor::raw::App<'d>
    for Tuned<'_, 'd, ID, N>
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
                .position(|target| target.is_some_and(|target| target.matches(done.token())));
            if let Some(index) = index
                && slots[index].is_none()
            {
                slots[index] = Some(done);
            } else {
                *this.done = Err((done.token().into(), done.outcome()));
            }
        }
        this.count.set(this.count.get() + 1);
        ControlFlow::Continue(())
    }
}

pub(crate) fn try_wait<'e, 'd, ID: route::Identity, const N: usize, P>(
    core: &mut Core<'_, 'd, (), impl Report<Event = common::Reported>>,
    targets: [Option<route::Operation<'d, ID, kind::Tuning>>; N],
    pending: P,
    error: &'e mut MaybeUninit<SessionError>,
) -> Result<(P, [Option<Completion<'d>>; N]), Failure<'e>> {
    let count = Cell::new(0);
    let mut done = Ok([const { None }; N]);
    let seen = Seen {
        count: &count,
        expected: targets.iter().flatten().count(),
        first: None,
    };
    PROPAGATE
        .run(
            core,
            Tuned {
                targets,
                done: &mut done,
                count: &count,
            },
            |app| app.drive_on(Duration::from_secs(1), seen),
        )
        .map_err(|cause| Failure::Session(slot::raw::Vacant::new(error).insert(cause)))?
        .map_err(Failure::Drive)?;
    Ok((pending, done.map_err(Failure::Unexpected)?))
}

pub(crate) fn try_complete<'place, 'd>(
    owner: slot::Occupied<'place, pending::raw::Owner<'d, kind::Tuning>>,
    done: Option<Completion<'d>>,
) -> Result<(slot::Occupied<'place, Descriptor<'d>>, Result<(), Errno>), Mismatch> {
    Tuning::complete(owner, &done.ok_or(Mismatch::Missing)?).map_err(|_| Mismatch::Authority)
}

impl<'d, ID: route::Identity> Tuned<'_, 'd, ID, 1> {
    pub fn try_settle<'e>(
        core: &mut Core<'_, 'd, (), impl Report<Event = common::Reported>>,
        target: route::Operation<'d, ID, kind::Tuning>,
        tuning: Tuning<'d>,
        error: &'e mut MaybeUninit<SessionError>,
    ) -> Result<(Descriptor<'d>, Result<(), Errno>), Failure<'e>> {
        match tuning {
            Tuning::Applied(fd) => Ok((fd, Ok(()))),
            Tuning::Pending(pending) => {
                let mut place = MaybeUninit::uninit();
                let owner = slot::raw::Vacant::new(&mut place).insert(pending);
                let (owner, [done]) = try_wait(core, [Some(target)], owner, error)?;
                let (fd, outcome) = try_complete(owner, done).map_err(Failure::Complete)?;
                Ok((fd.into_inner(), outcome))
            }
        }
    }
}

type ConnectCompletion<'d> = Entry<flight::Complete<'d>, kind::Connect, Result<(), Connect>>;

pub struct Connected<'a, 'place, 'd, const N: usize> {
    pub pending:
        &'a mut [Option<slot::Occupied<'place, pending::raw::Owner<'d, kind::Connect, ()>>>; N],
    pub done: &'a mut Result<[Option<ConnectCompletion<'d>>; N], ConnectCompletion<'d>>,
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

impl executor::Source for Notified<'_> {}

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
        let (this, _, _, driver) = context.into_parts();
        let this = this.get_mut();
        let result = match this.fd.take() {
            Some(fd) => Some(this.flights.peer(driver, this.target, fd)),
            None => None,
        };
        let probe = if matches!(&result, Some(Ok(peer::Query::Pending(_)))) {
            match this.probe.as_deref_mut().and_then(Option::take) {
                Some(listener) => Some(this.flights.peer(driver, this.target, listener)),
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
