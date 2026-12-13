use std::{mem, ops::ControlFlow};

use dope_sys::{
    io::reactor::event::{self, kind},
    io::socket::addr::{Length, Storage},
};

use crate::{
    driver,
    driver::{
        life::{self, finish},
        retained::{arm, flight},
        route,
    },
    io::{
        event::net::accept::Failure,
        fd::{domain::retire, handles},
    },
};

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
    state: arm::State<'d, Tag, Storage>,
    closed: retire::Completed,
}

impl<'d, Tag> Lane<'d, Tag>
where
    Tag: route::Tag<Class = kind::Accept>,
{
    pub fn new(target: route::Target<'d, Tag>) -> Self {
        Self {
            state: arm::State::new(target),
            closed: retire::Completed::EMPTY,
        }
    }
}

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
    pub fn begin(self) -> Option<Arming<'a, 'd, Tag>> {
        if self.lane.state.prepare().is_break() {
            return None;
        }
        Some(Arming(self))
    }

    /// Retires an operation while borrowing its owner's active count.
    /// The matching lane must have reached native terminal completion.
    /// Empty owners and pending flights cannot grant terminal access.
    pub fn retire(
        self,
        token: route::Erased<'d, kind::Accept>,
        slots: &'a mut flight::raw::Slots<'d, Tag, Storage>,
    ) -> Retire<'a, 'd, Tag> {
        let Some((outcome, peer)) = self.lane.state.take(token, slots) else {
            return Retire::Stale;
        };
        let retired = match outcome {
            arm::Disposition::Discard => unreachable!("retired"),
            arm::Disposition::Deliver | arm::Disposition::Probe => Retired::Terminal(Terminal {
                lane: self.lane,
                peer,
            }),
            arm::Disposition::Retiring => Retired::Cancelled,
        };
        *self.active -= 1;
        Retire::Done(retired)
    }
}

#[must_use]
pub struct Arming<'a, 'd, Tag: route::Tag<Class = kind::Accept>>(Entry<'a, 'd, Tag>);

impl<'d, Tag: route::Tag<Class = kind::Accept>> Arming<'_, 'd, Tag> {
    pub fn submit(
        self,
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, Tag, Storage>,
        fd: &handles::Descriptor<'d>,
    ) -> arm::Submission {
        if !matches!(Readiness::from(driver.driver_ref()), Readiness::Ready) {
            return arm::Submission::Deferred;
        }
        let Entry { lane, active } = self.0;
        let closed = driver.driver_ref().descriptors().retirement().completed();
        let flight = slots.try_accept(driver, fd, lane.state.operation());
        let result = lane.state.apply(flight);
        if let arm::Submission::Armed = result {
            lane.closed = closed;
            *active += 1;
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
    lane: &'a Lane<'d, Tag>,
    peer: &'a Storage<Length>,
}

impl<'a, 'd, Tag> Terminal<'a, 'd, Tag>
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

    pub fn into_addr(self) -> &'a Storage<Length> {
        self.peer
    }
}

const _: () = {
    type Tag = route::KeyTag<1, kind::Accept>;
    const fn layout<'a, 'd: 'a>() {
        assert!(
            mem::size_of::<Lane<'d, Tag>>()
                == mem::size_of::<(arm::State<'d, Tag, Storage>, retire::Completed)>()
        );
        assert!(
            mem::align_of::<Lane<'d, Tag>>()
                == mem::align_of::<(arm::State<'d, Tag, Storage>, retire::Completed)>()
        );
        assert!(
            mem::size_of::<Slots<'d, Tag>>() == mem::size_of::<(Box<[Lane<'d, Tag>]>, usize)>()
        );
        assert!(mem::align_of::<Slots<'d, Tag>>() == mem::align_of::<Box<[Lane<'d, Tag>]>>());
        assert!(mem::size_of::<Terminal<'a, 'd, Tag>>() == 2 * mem::size_of::<usize>());
        assert!(mem::size_of::<Entry<'a, 'd, Tag>>() == 2 * mem::size_of::<usize>());
        assert!(mem::size_of::<Option<Entry<'a, 'd, Tag>>>() == 2 * mem::size_of::<usize>());
        assert!(mem::size_of::<Arming<'a, 'd, Tag>>() == 2 * mem::size_of::<usize>());
    }
    layout();
};
