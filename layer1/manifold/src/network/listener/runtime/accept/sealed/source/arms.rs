use crate::network::listener::runtime::accept::{
    capture::Capture,
    mode::{self, Lanes, Mode, Multi},
    sealed::Rejected,
};
use dope_core::dope_sys::io::socket::addr;
use dope_core::{
    dope_sys::io::reactor::{
        complete::flags::Flow,
        event::{Report, kind},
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
use std::ops::ControlFlow;

type Route<ID> = <ID as route::Materialize<kind::Accept>>::With;
type Outcome<'e, 'd> = Result<slot::Occupied<'e, Descriptor<'d>>, Failure>;

type Completed<'e, 'd, 'p, C> = Result<
    (slot::Occupied<'e, Descriptor<'d>>, <C as Capture>::Peer<'p>),
    Rejected<'e, 'd, <C as Capture>::Invalid>,
>;

pub struct Installed<'a, 'd, M>(pub(super) &'a mut M, pub(super) &'a Descriptor<'d>);

pub trait Arm<'d, ID: Identity, B: Copy + 'd>: super::Control<'d, Route<ID>> + Sized {
    type Select: Copy;

    fn prepare(
        routes: route::Space<'d, Route<ID>>,
        edge: indices::Edge,
        total: table::Capacity,
        select: Self::Select,
    ) -> super::Prepared<Self, Route<ID>, B>;

    fn retiring(&self) -> ControlFlow<(), bool>;

    fn submit(
        loan: Installed<'_, 'd, Self>,
        ready: bool,
        room: Count,
        flights: &flight::raw::Slots<'d, Route<ID>, B>,
        work: maint::Work<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), SubmitError>;
}

pub trait Complete<'d, ID: Identity, C: Capture>: Arm<'d, ID, C::Output<'d>> {
    fn complete<'e, 'p>(
        &'p mut self,
        flights: &'p mut flight::raw::Slots<'d, Route<ID>, C::Output<'d>>,
        token: route::Erased<'d, kind::Accept>,
        flow: Flow,
        outcome: Outcome<'e, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Completed<'e, 'd, 'p, C>;
}

impl<'d, ID: Identity, B: Copy + 'd> Arm<'d, ID, B> for Multi<'d, ID> {
    type Select = ();

    fn prepare(
        routes: route::Space<'d, Route<ID>>,
        edge: indices::Edge,
        _: table::Capacity,
        (): (),
    ) -> super::Prepared<Self, Route<ID>, B> {
        Ok((
            Self::new(routes, edge),
            flight::Need::new(flight::Capacity::fixed::<1>()).with_tail(),
        ))
    }

    fn retiring(&self) -> ControlFlow<(), bool> {
        self.arm.progress()
    }

    fn submit(
        Installed(multi, fd): Installed<'_, 'd, Self>,
        ready: bool,
        room: Count,
        flights: &flight::raw::Slots<'d, Route<ID>, B>,
        work: maint::Work<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), SubmitError> {
        if multi.arm.is_live() {
            if multi.arm.progress().is_break()
                && let Some(_permit) = work.permit()
            {
                multi.arm.stop(driver);
            }
            return Ok(());
        }
        if !ready || room == Count::EMPTY {
            return Ok(());
        }
        let Some(work) = work.lease() else {
            return Ok(());
        };
        multi.arm.restart();
        let Some(arming) = multi.arm.begin() else {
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

impl<'d, ID: Identity, C: Capture> Complete<'d, ID, C> for Multi<'d, ID>
where
    for<'p> C::Peer<'p>: Default,
{
    fn complete<'e, 'p>(
        &'p mut self,
        _: &'p mut flight::raw::Slots<'d, Route<ID>, C::Output<'d>>,
        token: route::Erased<'d, kind::Accept>,
        flow: Flow,
        outcome: Outcome<'e, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Completed<'e, 'd, 'p, C> {
        match self.arm.complete(token, flow) {
            arm::Disposition::Discard => return Err(Rejected::Discard(outcome)),
            arm::Disposition::Retiring => return Err(Rejected::Retiring(token, flow, outcome)),
            arm::Disposition::Deliver | arm::Disposition::Probe => {}
        }
        match outcome {
            Ok(fd) => Ok((fd, C::Peer::default())),
            Err(cause) => {
                let defer = cause.can_defer(driver);
                Err(Rejected::Failed(token, flow, cause, defer))
            }
        }
    }
}

impl<'d, ID: Identity> Arm<'d, ID, addr::Storage> for Lanes<'d, ID> {
    type Select = ();

    fn prepare(
        routes: route::Space<'d, Route<ID>>,
        edge: indices::Edge,
        total: table::Capacity,
        (): (),
    ) -> super::Prepared<Self, Route<ID>, addr::Storage> {
        let cap = total.count().get().min(super::MAX_ONESHOT_LANES) as u16;
        Ok((
            Self::try_new(routes, edge, cap)?,
            flight::Need::new(flight::Capacity::capped::<{ super::MAX_ONESHOT_LANES }>(
                total,
            ))
            .with_tail(),
        ))
    }

    fn retiring(&self) -> ControlFlow<(), bool> {
        self.entries.progress()
    }

    fn submit(
        Installed(lanes, fd): Installed<'_, 'd, Self>,
        ready: bool,
        room: Count,
        flights: &flight::raw::Slots<'d, Route<ID>, addr::Storage>,
        work: maint::Work<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), SubmitError> {
        if !ready {
            return Ok(());
        }
        let mut left = lanes.demand(room);
        for _ in 0..lanes.entries.capacity() {
            if left == 0 || work.remaining() == 0 {
                break;
            }
            let Some(mode::Turn {
                ordinal,
                lane,
                cursor,
            }) = lanes.next()
            else {
                break;
            };
            let Some(work) = work.lease() else {
                break;
            };
            let Some(arming) = lane.begin() else {
                continue;
            };
            let admitted = arming.submit(driver.context(), flights, fd);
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

impl<'d, ID: Identity, C: Capture<Output<'d> = addr::Storage>> Complete<'d, ID, C> for Lanes<'d, ID>
where
    for<'p> <C::Scratch as super::Scratch<'p>>::View: From<&'p addr::Storage>,
{
    fn complete<'e, 'p>(
        &'p mut self,
        flights: &'p mut flight::raw::Slots<'d, Route<ID>, C::Output<'d>>,
        token: route::Erased<'d, kind::Accept>,
        flow: Flow,
        outcome: Outcome<'e, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Completed<'e, 'd, 'p, C> {
        if matches!(flow, Flow::More) {
            return Err(Rejected::Discard(outcome));
        }
        let Some(mode::Turn {
            ordinal,
            lane,
            cursor,
        }) = self.resolve(token.epoch())
        else {
            return Err(Rejected::Discard(outcome));
        };
        let retired = match lane.retire(token, flights) {
            Retire::Stale => return Err(Rejected::Discard(outcome)),
            Retire::Done(retired) => retired,
        };
        *cursor = ordinal;
        match (retired, outcome) {
            (Retired::Terminal(terminal), Ok(fd)) => {
                match C::decode(fd, terminal.into_addr().into()) {
                    (fd, Ok(address)) => Ok((fd, address)),
                    (fd, Err(cause)) => Err(Rejected::Invalid(fd, cause)),
                }
            }
            (Retired::Terminal(terminal), Err(cause)) => {
                let defer = terminal.can_defer(&cause, driver);
                Err(Rejected::Failed(token, flow, cause, defer))
            }
            (Retired::Cancelled, outcome) => Err(Rejected::Retiring(token, flow, outcome)),
        }
    }
}

impl<'d, ID: Identity> Arm<'d, ID, addr::Storage> for Mode<'d, ID> {
    type Select = bool;

    fn prepare(
        routes: route::Space<'d, Route<ID>>,
        edge: indices::Edge,
        total: table::Capacity,
        capture: bool,
    ) -> super::Prepared<Self, Route<ID>, addr::Storage> {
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
            Self::Multishot(multi) => multi.arm.progress(),
            Self::Oneshot(lanes) => lanes.retiring(),
        }
    }

    fn submit(
        Installed(mode, fd): Installed<'_, 'd, Self>,
        ready: bool,
        room: Count,
        flights: &flight::raw::Slots<'d, Route<ID>, addr::Storage>,
        work: maint::Work<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), SubmitError> {
        match mode {
            Self::Multishot(multi) => {
                Multi::submit(Installed(multi, fd), ready, room, flights, work, driver)
            }
            Self::Oneshot(lanes) => {
                Lanes::submit(Installed(lanes, fd), ready, room, flights, work, driver)
            }
        }
    }
}

impl<'d, ID: Identity, C: Capture<Output<'d> = addr::Storage>> Complete<'d, ID, C> for Mode<'d, ID>
where
    for<'p> C::Peer<'p>: Default,
    for<'p> <C::Scratch as super::Scratch<'p>>::View: From<&'p addr::Storage>,
{
    fn complete<'e, 'p>(
        &'p mut self,
        flights: &'p mut flight::raw::Slots<'d, Route<ID>, C::Output<'d>>,
        token: route::Erased<'d, kind::Accept>,
        flow: Flow,
        outcome: Outcome<'e, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Completed<'e, 'd, 'p, C> {
        match self {
            Self::Multishot(multi) => {
                Complete::<ID, C>::complete(multi, flights, token, flow, outcome, driver)
            }
            Self::Oneshot(lanes) => {
                Complete::<ID, C>::complete(lanes, flights, token, flow, outcome, driver)
            }
        }
    }
}
