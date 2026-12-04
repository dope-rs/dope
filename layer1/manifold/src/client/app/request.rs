//! Generation-bound request admission and final-link publication.

use credit::Access as _;
use o3::base::Either;
use std::{
    mem::{self, ManuallyDrop, MaybeUninit},
    task,
};

use crate::network::conn::egress::{
    self, credit,
    metadata::{self, pool::store::index::Index},
    reserve::exact,
};
use dope_core::driver::{
    route::{Identity, KeyTag},
    schedule::{app, clock, ready},
};
use dope_net::link::egress::{Entries, Geometry, data};
use o3::{base::cell::region, depot::queue::pool::fair, mem::Rejected};

use crate::client::{close, conn};

/// Static request-admission capability selected by an application.
pub trait Mode: Sized {
    const ENABLED: Option<Self>;
}

/// Request admission is present without runtime state.
pub struct Enabled;

/// Request admission is absent. This type has no values or runtime state.
pub enum Disabled {}

impl Mode for Enabled {
    const ENABLED: Option<Self> = Some(Self);
}
impl Mode for Disabled {
    const ENABLED: Option<Self> = None;
}

const _: () = {
    assert!(mem::size_of::<Enabled>() == 0);
    assert!(mem::size_of::<Disabled>() == 0);
};

pub struct Requests<'view, 'turn, 'd, B: data::raw::Payload<'d>, ID: Identity = KeyTag<0>> {
    pub(in crate::client) connection: conn::Id<'d, ID>,
    pub(in crate::client) queue: metadata::Queue<'turn, 'd, B>,
    pub(in crate::client) work: app::Work<'turn, 'd>,
    pub(in crate::client) wake: ready::Target<'d>,
    pub(in crate::client) region: &'view mut region::Token<region::Identity<'d>>,
    pub(in crate::client) state: State,
    pub(in crate::client) close: Option<close::Directive>,
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub(in crate::client) enum Flag {
    Exhausted = 1 << 1,
    Waiting = 1 << 2,
    WriteShutdown = 1 << 4,
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::client) struct State(u8);

impl State {
    pub(in crate::client) const EMPTY: Self = Self(0);

    pub(in crate::client) const fn contains(self, flag: Flag) -> bool {
        self.0 & flag as u8 != 0
    }

    pub(in crate::client) fn insert(&mut self, flag: Flag) {
        self.0 |= flag as u8;
    }

    pub(in crate::client) fn remove(&mut self, flag: Flag) {
        self.0 &= !(flag as u8);
    }
}

#[must_use = "dropping a ready request releases its native reservation"]
pub struct Ready<'permit, 'turn, 'd, B: data::raw::Payload<'d>> {
    queue: metadata::Queue<'turn, 'd, B>,
    token: &'permit mut region::Token<region::Identity<'d>>,
    index: Index<'d>,
}

#[must_use]
pub enum Admission<'permit, 'turn, 'd, B: data::raw::Payload<'d>, S = B> {
    Ready(Ready<'permit, 'turn, 'd, B>),
    Saturated(egress::NonEmpty<S>),
    Rejected(Rejected<egress::NonEmpty<S>, exact::Failure>),
}

pub(in crate::client) enum Capacity {
    Waiting,
    Rejected(exact::Failure),
}

impl<'permit, 'turn, 'd, B: data::raw::Payload<'d>, S> Admission<'permit, 'turn, 'd, B, S> {
    fn rejected(value: egress::NonEmpty<S>, cause: Capacity) -> Self {
        match cause {
            Capacity::Waiting => Self::Saturated(value),
            Capacity::Rejected(cause) => Self::Rejected(Rejected::new(value, cause)),
        }
    }
}

impl<'turn, 'd, B: data::raw::Payload<'d>, ID: Identity> Requests<'_, 'turn, 'd, B, ID> {
    pub const fn connection(&self) -> conn::Id<'d, ID> {
        self.connection
    }

    pub fn now(&self) -> clock::Moment<'d> {
        self.work.clock().now()
    }

    pub fn region(&mut self) -> &mut region::Token<region::Identity<'d>> {
        self.region
    }

    pub fn drain_from<W: egress::Weight>(
        &mut self,
        source: fair::raw::Binding<'_, 'd, egress::NonEmpty<B>, W>,
    ) -> (bool, Result<(), exact::Failure>)
    where
        B: Unpin,
    {
        let drain = &mut *self;
        let mut released = false;
        loop {
            // SAFETY: admission touches only the independent native queue and cannot
            // reenter this source. The original binding retains the source allocation.
            let Some(head) = (unsafe { source.front_mut(drain.region) }) else {
                return (released, Ok(()));
            };
            let Some(permit) = drain.work.permit() else {
                drain.state.insert(Flag::Exhausted);
                return (released, Ok(()));
            };
            let geometry = head.get().geometry();
            let index = match drain.reserve(permit, geometry) {
                Ok(index) => index,
                Err(Capacity::Waiting) => return (released, Ok(())),
                Err(Capacity::Rejected(cause)) => return (released, Err(cause)),
            };
            let queue = drain.queue;
            let cell = drain.region.borrow_mut(&queue.pool.store.node(index).cell);
            let permit = head.take_into::<_, 0>(&mut cell.value);
            permit.state_mut(drain.region).refund(geometry.wire());
            drop(permit);
            let cell = drain.region.borrow_mut(&queue.pool.store.node(index).cell);
            unsafe { cell.initialize(geometry, queue.lane) };
            queue.append(drain.region, index);
            released = true;
        }
    }
}

impl<'turn, 'd, L, R, ID> Requests<'_, 'turn, 'd, Either<L, R>, ID>
where
    L: data::raw::Payload<'d>,
    R: data::raw::Payload<'d>,
    ID: Identity,
{
    pub fn admit_left(
        &mut self,
        value: egress::NonEmpty<L>,
    ) -> Result<Admission<'_, 'turn, 'd, Either<L, R>, L>, egress::NonEmpty<L>> {
        let Some(permit) = self.permit() else {
            return Err(value);
        };
        let geometry = value.geometry();
        let index = match self.reserve(permit, geometry) {
            Ok(index) => index,
            Err(cause) => return Ok(Admission::rejected(value, cause)),
        };
        let queue = self.queue;
        let cell = self.region.borrow_mut(&queue.pool.store.node(index).cell);
        cell.value
            .write((Either::Left(value.into_inner()), MaybeUninit::new(())));
        unsafe { cell.initialize(geometry, queue.lane) };
        Ok(Admission::Ready(Ready {
            queue,
            token: self.region,
            index,
        }))
    }

    pub fn admit_right(
        &mut self,
        value: egress::NonEmpty<R>,
    ) -> Result<Admission<'_, 'turn, 'd, Either<L, R>, R>, egress::NonEmpty<R>> {
        let Some(permit) = self.permit() else {
            return Err(value);
        };
        let geometry = value.geometry();
        let index = match self.reserve(permit, geometry) {
            Ok(index) => index,
            Err(cause) => return Ok(Admission::rejected(value, cause)),
        };
        let queue = self.queue;
        let cell = self.region.borrow_mut(&queue.pool.store.node(index).cell);
        cell.value
            .write((Either::Right(value.into_inner()), MaybeUninit::new(())));
        unsafe { cell.initialize(geometry, queue.lane) };
        Ok(Admission::Ready(Ready {
            queue,
            token: self.region,
            index,
        }))
    }
}

impl<'turn, 'd, B: data::raw::Payload<'d>, ID: Identity> Requests<'_, 'turn, 'd, B, ID> {
    pub fn admit(
        &mut self,
        value: egress::NonEmpty<B>,
    ) -> Result<Admission<'_, 'turn, 'd, B>, egress::NonEmpty<B>> {
        let Some(permit) = self.permit() else {
            return Err(value);
        };
        let geometry = value.geometry();
        let index = match self.reserve(permit, geometry) {
            Ok(index) => index,
            Err(cause) => return Ok(Admission::rejected(value, cause)),
        };
        let queue = self.queue;
        let cell = self.region.borrow_mut(&queue.pool.store.node(index).cell);
        cell.value.write((value.into_inner(), MaybeUninit::new(())));
        unsafe { cell.initialize(geometry, queue.lane) };
        Ok(Admission::Ready(Ready {
            queue,
            token: self.region,
            index,
        }))
    }

    pub(in crate::client) fn permit(&mut self) -> Option<app::Permit<'turn, 'd>> {
        match self.work.permit() {
            Some(permit) => Some(permit),
            None => {
                self.state.insert(Flag::Exhausted);
                None
            }
        }
    }

    pub(in crate::client) fn reserve(
        &mut self,
        _permit: app::Permit<'turn, 'd>,
        geometry: Geometry,
    ) -> Result<Index<'d>, Capacity> {
        let queue = self.queue;
        let amount = credit::Amount::new(Entries::new(1), geometry.resident());
        let failure = 'admit: {
            if !credit::Lane::new(queue).account().fits(amount) {
                break 'admit exact::Failure::Lane {
                    lane: queue.lane,
                    geometry,
                };
            }
            match queue.pool.credit.mode.poll(
                self.region,
                queue,
                credit::Queued::one(geometry.resident()),
                self.wake,
            ) {
                task::Poll::Pending => {
                    self.state.insert(Flag::Waiting);
                    return Err(Capacity::Waiting);
                }
                task::Poll::Ready(Err(cause)) => {
                    break 'admit exact::Failure::Tickets {
                        lane: queue.lane,
                        cause,
                    };
                }
                task::Poll::Ready(Ok(())) => {}
            }
            let Some(index) = queue.pool.store.take_one(self.region) else {
                let lane = credit::Lane::new(queue);
                credit::Ready::refund(self.region, lane, lane.account(), amount);
                break 'admit exact::Failure::Storage {
                    lane: queue.lane,
                    geometry,
                };
            };
            self.state.remove(Flag::Waiting);
            return Ok(index);
        };
        self.state.remove(Flag::Waiting);
        Err(Capacity::Rejected(failure))
    }

    pub fn close(&mut self, close: close::Directive) {
        self.close = Some(match self.close {
            Some(current) => current.merge(close),
            None => close,
        });
    }

    pub fn finish_write(&mut self) {
        self.state.insert(Flag::WriteShutdown);
    }
}

impl<'d, B: data::raw::Payload<'d>> Ready<'_, '_, 'd, B> {
    pub fn push(self) {
        let mut ready = ManuallyDrop::new(self);
        let (queue, index) = (ready.queue, ready.index);
        queue.append(ready.token, index);
    }
}

impl<'d, B: data::raw::Payload<'d>> Drop for Ready<'_, '_, 'd, B> {
    fn drop(&mut self) {
        let node = self.queue.pool.store.node(self.index);
        node.release(
            self.queue,
            self.index,
            credit::Lane::new(self.queue).account(),
            self.token,
        );
        unsafe { self.token.borrow_mut(&node.cell).value.assume_init_drop() };
    }
}

const _: () = {
    assert!(mem::size_of::<State>() == mem::size_of::<u8>());
};
