use dope_core::dope_sys::io::reactor::event::{Connect, Reclaimed, Report, kind};
use dope_core::executor::root::Runner as _;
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

use crate::common::{self, driver::Quiesce as _, wake::Seen};
use dope_core::{
    Errno,
    driver::{
        life::{Core, Lifecycle},
        retained::flight,
        route::{self, KeyTag, indices::SlotIndex},
        schedule,
    },
    executor::{
        self, drive, root,
        session::{self, PROPAGATE, Permit},
    },
    io::event::Entry,
    io::{
        event,
        fd::handles::{Datagram, Descriptor},
        socket::{
            Inet,
            install::{self, Install},
            option::{self, Tuning},
            pending,
        },
    },
};
use o3::{
    base::{cell::region, num::Epoch},
    mem::slot,
};

type Results<'d, T, E, const N: usize> =
    region::Value<region::Identity<'d, 1>, Result<[Option<T>; N], E>>;
type Completion<'d> = Entry<'d, kind::Tuning, Result<(), Errno>>;
type SessionError = session::Error<Result<usize, drive::Error>>;
type Unexpected = (route::Token, Result<(), Errno>);

#[derive(Debug)]
pub enum Mismatch {
    Missing,
    Authority,
}

#[derive(Debug)]
pub enum Failure<'e> {
    Submit(pending::Cause),
    Drive(drive::Error),
    Session(slot::Occupied<'e, SessionError>),
    Unexpected(Unexpected),
    Duplicate(route::Route, SlotIndex, Epoch, Result<(), Connect>),
    Complete(Mismatch),
}

pub struct Tuned<'a, 'd, ID: route::Identity, const N: usize> {
    pub targets: [Option<route::Operation<'d, ID, kind::Tuning>>; N],
    pub done: &'a Results<'d, Completion<'d>, Unexpected, N>,
    pub count: &'a Cell<usize>,
}

impl<'d, ID: route::Identity, const N: usize> executor::Observer<'d> for Tuned<'_, 'd, ID, N> {
    type Scope = PhantomData<ID>;

    fn delivered<'event, 'i>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = common::Reported>>,
        _: Permit<'i, 'd>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        let member = match event.select() {
            event::Selected::Tuning(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        let result = driver.context().state_token().borrow_mut(this.done);
        let (done, _) = member.take();
        if let Ok(slots) = result.as_mut() {
            let index = this
                .targets
                .iter()
                .position(|target| target.is_some_and(|target| target.matches(done.token())));
            if let Some(index) = index
                && slots[index].is_none()
            {
                slots[index] = Some(done);
            } else {
                *result = Err((done.token().into(), *done.outcome()));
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
    let done = core.driver().state_token().bind(Ok([const { None }; N]));
    let seen = Seen::new(&count, targets.iter().flatten().count());
    PROPAGATE
        .run(
            core,
            Tuned {
                targets,
                done: &done,
                count: &count,
            },
            (),
            |app| app.run_turns(Duration::from_secs(1), seen),
        )
        .map_err(|cause| Failure::Session(slot::Vacant::new(error).insert(cause)))?
        .map_err(Failure::Drive)?;
    Ok((pending, done.into_inner().map_err(Failure::Unexpected)?))
}

pub(crate) fn try_complete<'d>(
    owner: pending::Owner<'d, kind::Tuning>,
    done: Option<Completion<'d>>,
) -> Result<(Descriptor<'d>, Result<(), Errno>), Mismatch> {
    owner
        .complete(&done.ok_or(Mismatch::Missing)?)
        .map_err(|_| Mismatch::Authority)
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
                let (owner, [done]) = try_wait(core, [Some(target)], pending, error)?;
                try_complete(owner, done).map_err(Failure::Complete)
            }
        }
    }
}

type ConnectCompletion<'d> = Entry<'d, kind::Connect, Result<(), Connect>>;

pub struct Connected<'a, 'd> {
    done: &'a Results<'d, ConnectCompletion<'d>, ConnectCompletion<'d>, 1>,
    count: &'a Cell<usize>,
}

impl<'d> executor::Observer<'d> for Connected<'_, 'd> {
    type Scope = PhantomData<KeyTag<1>>;

    fn delivered<'event, 'i>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = common::Reported>>,
        _: Permit<'i, 'd>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        let member = match event.select() {
            event::Selected::Connect(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        let result = driver.context().state_token().borrow_mut(this.done);
        let (done, _) = member.take();
        if let Ok([slot]) = result.as_mut() {
            if slot.is_none() {
                *slot = Some(done);
            } else {
                *result = Err(done);
            }
        }
        this.count.set(1);
        ControlFlow::Continue(())
    }
}

impl<'d> Connected<'_, 'd> {
    pub fn try_connect<'e>(
        core: &mut Core<'_, 'd, (), impl Report<Event = common::Reported>>,
        flights: &flight::raw::Slots<'d, KeyTag<1>>,
        target: route::Target<'d, KeyTag<1>>,
        socket: Descriptor<'d>,
        options: &option::Set,
        address: &'d Inet,
        error: &'e mut MaybeUninit<SessionError>,
    ) -> Result<(pending::Owner<'d, kind::Connect>, ConnectCompletion<'d>), Failure<'e>> {
        let owner = unsafe { flights.try_connect(core.driver(), target, socket, options, address) }
            .map_err(|cause| Failure::Submit(cause.into_parts().1))?;
        let done = core.driver().state_token().bind(Ok([None]));
        let count = Cell::new(0);
        let result = PROPAGATE.run(
            core,
            Connected {
                done: &done,
                count: &count,
            },
            (),
            |app| app.run_turns(Duration::from_secs(1), Seen::new(&count, 1)),
        );
        if let Err(session::Error::Drive(_)) = result {
            core.quiesce();
        }
        result
            .map_err(|cause| Failure::Session(slot::Vacant::new(error).insert(cause)))?
            .map_err(Failure::Drive)?;
        let [done] = done.into_inner().map_err(|event| {
            let token = event.token();
            Failure::Duplicate(token.route(), token.slot(), token.epoch(), *event.outcome())
        })?;
        Ok((owner, done.ok_or(Failure::Complete(Mismatch::Missing))?))
    }
}

pub struct Notified<'a> {
    pub source: &'a UnixStream,
    pub selected: Cell<bool>,
    pub observed: &'a Cell<usize>,
}

impl AsFd for Notified<'_> {
    fn as_fd(&self) -> BorrowedFd<'_> {
        assert!(!self.selected.replace(true));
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
