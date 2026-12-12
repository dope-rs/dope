use crate::network::listener::runtime::accept::{
    self,
    mode::{self, Lanes, Mode, Multi},
};
use dope_core::{
    dope_sys::io::{
        reactor::{
            complete::flags::Flow,
            event::{Report, kind},
        },
        socket::addr,
    },
    driver::{
        life,
        result::SubmitError,
        retained::{
            accept::{Retire, Retired},
            arm, flight,
        },
        route::{self, Identity, indices, table},
        schedule::maint,
    },
    io::{event::net::accept::Failure, fd::handles::Descriptor},
};
use o3::{depot::capacity::Count, mem::slot};
use std::{net::IpAddr, ops::ControlFlow};

type Route<ID> = <ID as route::Materialize<kind::Accept>>::With;
type Outcome<'e, 'd> = Result<slot::Occupied<'e, Descriptor<'d>>, Failure>;

pub enum Completed<'e, 'd, P, X> {
    Discard(Outcome<'e, 'd>),
    Retiring(Outcome<'e, 'd>),
    Failed(Failure, bool),
    Invalid(slot::Occupied<'e, Descriptor<'d>>, X),
    Offer(slot::Occupied<'e, Descriptor<'d>>, P),
}

pub trait Arm<'d, ID: Identity>: accept::raw::Control<'d, Route<ID>> + Sized {
    type Select: Copy;

    fn prepare(
        routes: route::Space<'d, Route<ID>>,
        edge: indices::Edge,
        total: table::Capacity,
        select: Self::Select,
    ) -> accept::raw::Prepared<Self, Route<ID>>;

    fn retiring(&self) -> ControlFlow<(), bool>;

    /// # Safety
    /// The installed listener and its lanes remain pinned through native retirement.
    unsafe fn submit(
        &mut self,
        ready: bool,
        room: Count,
        fd: &Descriptor<'d>,
        flights: &flight::raw::Slots<'d, Route<ID>>,
        work: maint::Work<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), SubmitError>;
}

pub trait Complete<'d, ID: Identity, P, X>: Arm<'d, ID> {
    fn complete<'e>(
        &mut self,
        token: route::Erased<'d, kind::Accept>,
        flow: Flow,
        outcome: Outcome<'e, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Completed<'e, 'd, P, X>;
}

impl<'d, ID: Identity> Arm<'d, ID> for Multi<'d, ID> {
    type Select = ();

    fn prepare(
        routes: route::Space<'d, Route<ID>>,
        edge: indices::Edge,
        _: table::Capacity,
        (): (),
    ) -> accept::raw::Prepared<Self, Route<ID>> {
        Ok((
            Self::new(routes, edge),
            flight::Need::new(flight::Capacity::fixed::<1>()),
        ))
    }

    fn retiring(&self) -> ControlFlow<(), bool> {
        self.arm.progress()
    }

    unsafe fn submit(
        &mut self,
        ready: bool,
        room: Count,
        fd: &Descriptor<'d>,
        flights: &flight::raw::Slots<'d, Route<ID>>,
        work: maint::Work<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), SubmitError> {
        if self.arm.is_live() {
            if self.arm.progress().is_break()
                && let Some(_permit) = work.permit()
            {
                self.arm.stop(driver);
            }
            return Ok(());
        }
        if !ready || room == Count::EMPTY {
            return Ok(());
        }
        let Some(work) = work.lease() else {
            return Ok(());
        };
        self.arm.restart();
        let Some(arming) = self.arm.begin() else {
            return Ok(());
        };
        let sent = arming.accept(driver.context(), flights, fd);
        let _ = work.into_parts();
        match sent {
            arm::Submission::Failed(error) => Err(error),
            arm::Submission::Armed | arm::Submission::Deferred => Ok(()),
        }
    }
}

impl<'d, ID: Identity, P: Default, X> Complete<'d, ID, P, X> for Multi<'d, ID> {
    fn complete<'e>(
        &mut self,
        token: route::Erased<'d, kind::Accept>,
        flow: Flow,
        outcome: Outcome<'e, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Completed<'e, 'd, P, X> {
        match self.arm.complete(token, flow) {
            arm::Disposition::Discard => return Completed::Discard(outcome),
            arm::Disposition::Retiring => return Completed::Retiring(outcome),
            arm::Disposition::Deliver | arm::Disposition::Probe => {}
        }
        match outcome {
            Ok(fd) => Completed::Offer(fd, P::default()),
            Err(cause) => {
                let defer = cause.can_defer(driver);
                Completed::Failed(cause, defer)
            }
        }
    }
}

impl<'d, ID: Identity> Arm<'d, ID> for Lanes<'d, ID> {
    type Select = ();

    fn prepare(
        routes: route::Space<'d, Route<ID>>,
        edge: indices::Edge,
        total: table::Capacity,
        (): (),
    ) -> accept::raw::Prepared<Self, Route<ID>> {
        let cap = total.count().get().min(accept::raw::MAX_ONESHOT_LANES) as u16;
        Ok((
            Self::try_new(routes, edge, cap)?,
            flight::Need::new(flight::Capacity::capped::<
                { accept::raw::MAX_ONESHOT_LANES },
            >(total)),
        ))
    }

    fn retiring(&self) -> ControlFlow<(), bool> {
        self.entries.progress()
    }

    unsafe fn submit(
        &mut self,
        ready: bool,
        room: Count,
        fd: &Descriptor<'d>,
        flights: &flight::raw::Slots<'d, Route<ID>>,
        work: maint::Work<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), SubmitError> {
        if !ready {
            return Ok(());
        }
        let mut left = self.demand(room);
        for _ in 0..self.entries.capacity() {
            if left == 0 || work.remaining() == 0 {
                break;
            }
            let Some(mode::Turn {
                ordinal,
                lane,
                cursor,
            }) = self.next()
            else {
                break;
            };
            let Some(work) = work.lease() else {
                break;
            };
            let Some(arming) = lane.begin() else {
                continue;
            };
            // SAFETY: the installed listener owner retains this exact
            // pinned lane through terminal completion or quiescence.
            let admitted = unsafe { arming.submit(driver.context(), flights, fd) };
            let _ = work.into_parts();
            match admitted {
                arm::Submission::Armed => left -= 1,
                arm::Submission::Deferred => {
                    *cursor = ordinal;
                    break;
                }
                arm::Submission::Failed(error) => return Err(error),
            };
        }
        Ok(())
    }
}

impl<'d, ID: Identity, P: From<IpAddr>, X: From<addr::Error>> Complete<'d, ID, P, X>
    for Lanes<'d, ID>
{
    fn complete<'e>(
        &mut self,
        token: route::Erased<'d, kind::Accept>,
        flow: Flow,
        outcome: Outcome<'e, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Completed<'e, 'd, P, X> {
        if matches!(flow, Flow::More) {
            return Completed::Discard(outcome);
        }
        let Some(mode::Turn {
            ordinal,
            lane,
            cursor,
        }) = self.resolve(token.epoch())
        else {
            return Completed::Discard(outcome);
        };
        let retired = match lane.retire(token) {
            Retire::Stale => return Completed::Discard(outcome),
            Retire::Done(retired) => retired,
        };
        *cursor = ordinal;
        match (retired, outcome) {
            (Retired::Terminal(terminal), Ok(fd)) => match terminal.into_addr() {
                Ok(address) => Completed::Offer(fd, P::from(address.ip())),
                Err(cause) => Completed::Invalid(fd, X::from(cause)),
            },
            (Retired::Terminal(terminal), Err(cause)) => {
                let defer = terminal.can_defer(&cause, driver);
                Completed::Failed(cause, defer)
            }
            (Retired::Cancelled, outcome) => Completed::Retiring(outcome),
        }
    }
}

impl<'d, ID: Identity> Arm<'d, ID> for Mode<'d, ID> {
    type Select = bool;

    fn prepare(
        routes: route::Space<'d, Route<ID>>,
        edge: indices::Edge,
        total: table::Capacity,
        capture: bool,
    ) -> accept::raw::Prepared<Self, Route<ID>> {
        if capture {
            let (lanes, need) = Lanes::prepare(routes, edge, total, ())?;
            Ok((Self::Oneshot(lanes), need))
        } else {
            let (multi, need) = Multi::prepare(routes, edge, total, ())?;
            Ok((Self::Multishot(multi), need))
        }
    }

    fn retiring(&self) -> ControlFlow<(), bool> {
        match self {
            Self::Multishot(multi) => multi.retiring(),
            Self::Oneshot(lanes) => lanes.retiring(),
        }
    }

    unsafe fn submit(
        &mut self,
        ready: bool,
        room: Count,
        fd: &Descriptor<'d>,
        flights: &flight::raw::Slots<'d, Route<ID>>,
        work: maint::Work<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), SubmitError> {
        // SAFETY: the caller's pinned listener owns whichever arm is selected.
        unsafe {
            match self {
                Self::Multishot(multi) => multi.submit(ready, room, fd, flights, work, driver),
                Self::Oneshot(lanes) => lanes.submit(ready, room, fd, flights, work, driver),
            }
        }
    }
}

impl<'d, ID: Identity, P: Default + From<IpAddr>, X: From<addr::Error>> Complete<'d, ID, P, X>
    for Mode<'d, ID>
{
    fn complete<'e>(
        &mut self,
        token: route::Erased<'d, kind::Accept>,
        flow: Flow,
        outcome: Outcome<'e, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Completed<'e, 'd, P, X> {
        match self {
            Self::Multishot(multi) => multi.complete(token, flow, outcome, driver),
            Self::Oneshot(lanes) => lanes.complete(token, flow, outcome, driver),
        }
    }
}
