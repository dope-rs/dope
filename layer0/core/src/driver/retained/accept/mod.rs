use std::{cell, mem, net, ops::ControlFlow};

use dope_sys::{
    io::reactor::{
        complete::flags::Flow,
        event::{self, kind},
    },
    io::socket::addr::{self, Length, Storage},
    table::{Slots as _, reclaim::Queue as _},
};

use crate::{
    driver,
    driver::{
        life::{self, finish},
        result,
        retained::{accept, arm, flight},
        route,
    },
    io::{event::net::accept::Failure, fd::domain::retire},
};

pub mod raw;

/// Current descriptor-retirement barrier for admitting a new accept.
#[derive(Debug)]
pub enum Readiness {
    Ready,
    Pending,
    Inflight,
}

impl From<driver::Reference<'_>> for Readiness {
    /// Query again after driver mutations; this snapshot is not an admission permit.
    fn from(driver: driver::Reference<'_>) -> Self {
        let retired = driver.descriptors().retirement();
        if retired.has_pending() {
            Self::Pending
        } else if retired.has_inflight() {
            Self::Inflight
        } else {
            Self::Ready
        }
    }
}

impl Readiness {
    pub fn progress(self) -> ControlFlow<(), bool> {
        match self {
            Self::Ready | Self::Pending => ControlFlow::Break(()),
            Self::Inflight => ControlFlow::Continue(true),
        }
    }
}

pub struct Lane<'d, Tag>
where
    Tag: route::Tag<Class = kind::Accept>,
{
    state: arm::State<'d, Tag>,
    addr: cell::UnsafeCell<Storage<Length>>,
    closed: retire::Completed,
}

impl<'d, Tag> Lane<'d, Tag>
where
    Tag: route::Tag<Class = kind::Accept>,
{
    pub fn new(target: route::Target<'d, Tag>) -> Self {
        Self {
            state: arm::State::new(target),
            addr: cell::UnsafeCell::new(Storage::<Length>::empty()),
            closed: retire::Completed::EMPTY,
        }
    }
}

/// Pinned accept lanes and their exact in-flight count share one owner.
///
pub struct Slots<'d, Tag>
where
    Tag: route::Tag<Class = kind::Accept>,
{
    lanes: Box<[Lane<'d, Tag>]>,
    active: usize,
}

impl<'d, Tag> Slots<'d, Tag>
where
    Tag: route::Tag<Class = kind::Accept>,
{
    pub fn new(lanes: Box<[Lane<'d, Tag>]>) -> Self {
        Self { lanes, active: 0 }
    }

    pub fn get_mut(&mut self, index: usize) -> Option<Entry<'_, 'd, Tag>> {
        Some(Entry {
            lane: self.lanes.get_mut(index)?,
            active: &mut self.active,
        })
    }

    pub fn capacity(&self) -> usize {
        self.lanes.len()
    }

    /// Returns the number of submitted accepts awaiting terminal retirement.
    pub const fn active(&self) -> usize {
        self.active
    }

    pub fn stop(
        &mut self,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = crate::Reported>>,
    ) {
        for lane in &mut self.lanes {
            lane.state.stop(driver);
        }
    }

    pub fn progress(&self) -> ControlFlow<(), bool> {
        let mut waiting = false;
        for lane in self.lanes.iter() {
            waiting |= lane.state.progress()?;
        }
        ControlFlow::Continue(waiting)
    }

    pub fn finish(
        &mut self,
        proof: &mut finish::Finish<'_, 'd, impl event::Report<Event = crate::Reported>>,
    ) {
        for lane in &mut self.lanes {
            lane.state.finish(proof);
        }
        self.active = 0;
    }
}

/// An exclusive lane selection retains its owning count through the transition.
///
///
pub struct Entry<'a, 'd, Tag>
where
    Tag: route::Tag<Class = kind::Accept>,
{
    lane: &'a mut Lane<'d, Tag>,
    active: &'a mut usize,
}

impl<'a, 'd, Tag> Entry<'a, 'd, Tag>
where
    Tag: route::Tag<Class = kind::Accept>,
{
    pub fn begin(self) -> Option<accept::raw::Arming<'a, 'd, Tag>> {
        if self.lane.state.prepare().is_break() {
            return None;
        }
        Some(accept::raw::Arming::new(self))
    }

    /// Retires an operation while borrowing its owner's active count.
    /// The matching lane must have reached native terminal completion.
    /// Empty owners and pending flights cannot grant terminal access.
    pub fn retire(self, token: route::Erased<'d, kind::Accept>) -> Retire<'a, 'd, Tag> {
        let retired = match self.lane.state.complete(token, Flow::Last) {
            arm::Disposition::Discard => return Retire::Stale,
            arm::Disposition::Deliver | arm::Disposition::Probe => {
                Retired::Terminal(Terminal { lane: self.lane })
            }
            arm::Disposition::Retiring => Retired::Cancelled,
        };
        *self.active -= 1;
        Retire::Done(retired)
    }

    /// Commits a previously idle lane and its owning count together.
    /// The count cannot exceed the allocated lane slice's length.
    fn apply(
        &mut self,
        result: Result<flight::Flight<'d, kind::Accept>, result::SubmitError>,
        closed: retire::Completed,
    ) -> arm::Submission {
        let result = self.lane.state.apply(result);
        if let arm::Submission::Armed = result {
            self.lane.closed = closed;
            *self.active += 1;
        }
        result
    }
}

#[must_use]
pub enum Retire<'a, 'd, Tag>
where
    Tag: route::Tag<Class = kind::Accept>,
{
    Stale,
    Done(Retired<'a, 'd, Tag>),
}

#[must_use]
pub enum Retired<'a, 'd, Tag>
where
    Tag: route::Tag<Class = kind::Accept>,
{
    Terminal(Terminal<'a, 'd, Tag>),
    Cancelled,
}

#[must_use]
pub struct Terminal<'a, 'd, Tag>
where
    Tag: route::Tag<Class = kind::Accept>,
{
    lane: &'a mut Lane<'d, Tag>,
}

impl<'d, Tag> Terminal<'_, 'd, Tag>
where
    Tag: route::Tag<Class = kind::Accept>,
{
    /// Preserves completed native capacity returns even when their CQE precedes this error.
    pub fn can_defer(
        &self,
        failure: &Failure,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = crate::Reported>>,
    ) -> bool {
        failure.can_defer(driver)
            || (matches!(failure, Failure::Syscall(_))
                && failure.is_resource()
                && self.lane.closed != driver.driver_ref().descriptors().retirement().completed())
    }

    pub fn into_addr(self) -> Result<net::SocketAddr, addr::Error> {
        self.lane.addr.get_mut().to_std()
    }
}

const _: () = {
    type Tag = route::KeyTag<1, kind::Accept>;
    const fn layout<'a, 'd: 'a>() {
        assert!(
            mem::size_of::<Lane<'d, Tag>>()
                == mem::size_of::<(arm::State<'d, Tag>, Storage<Length>, retire::Completed)>()
        );
        assert!(
            mem::align_of::<Lane<'d, Tag>>()
                == mem::align_of::<(arm::State<'d, Tag>, Storage<Length>, retire::Completed)>()
        );
        assert!(
            mem::size_of::<Slots<'d, Tag>>() == mem::size_of::<(Box<[Lane<'d, Tag>]>, usize)>()
        );
        assert!(mem::align_of::<Slots<'d, Tag>>() == mem::align_of::<Box<[Lane<'d, Tag>]>>());
        assert!(mem::size_of::<Terminal<'a, 'd, Tag>>() == mem::size_of::<usize>());
        assert!(mem::size_of::<Entry<'a, 'd, Tag>>() == 2 * mem::size_of::<usize>());
        assert!(mem::size_of::<Option<Entry<'a, 'd, Tag>>>() == 2 * mem::size_of::<usize>());
        assert!(mem::size_of::<accept::raw::Arming<'a, 'd, Tag>>() == 2 * mem::size_of::<usize>());
    }
    layout();
};
