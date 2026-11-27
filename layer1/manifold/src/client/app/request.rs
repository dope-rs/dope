//! Generation-bound request admission and final-link publication.

use o3::base::Either;
use std::{mem::{self, ManuallyDrop, MaybeUninit}, task};

use dope_core::driver::{
    self,
    route::{Identity, KeyTag},
    schedule::{app, clock, ready},
};
use dope_net::link::egress::{data, Entries, Geometry};
use o3::{
    base::cell::region,
    depot::{self, queue::pool::{self, fair}},
    mem::Rejected,
};
use crate::network::connection::egress::{
    self, credit, metadata::pool::store::index::Index, reserve::exact,
};

use crate::client::{close, conn};

/// Static request-admission capability selected by an application.
pub trait Mode {}

/// Request admission is present. This type has no values or runtime state.
pub enum Enabled {}

/// Request admission is absent. This type has no values or runtime state.
pub enum Disabled {}

impl Mode for Enabled {}
impl Mode for Disabled {}

const _: () = {
    assert!(mem::size_of::<Enabled>() == 0);
    assert!(mem::size_of::<Disabled>() == 0);
};

/// Mutable capabilities for draining one exact connection generation.
/// Engine-private construction binds its state, egress, driver, wake target,
/// and close authority to the same slot.
pub struct Turn<'turn, 'd, C, B: data::raw::Payload<'d>, ID: Identity = KeyTag<0>> {
    connection: conn::Id<'d, ID>,
    state: &'turn mut C,
    drain: Drain<'turn, 'd, B>,
    token: &'turn mut region::Token<region::Identity<'d, 1>>,
}

/// One-word reborrow of a turn's request-admission authority.
pub struct Requests<'view, 'turn, 'd, B: data::raw::Payload<'d>, ID: Identity = KeyTag<0>> {
    connection: conn::Id<'d, ID>,
    pub(in crate::client) drain: &'view mut Drain<'turn, 'd, B>,
}

pub(in crate::client) struct Drain<'turn, 'd, B: data::raw::Payload<'d>> {
    pub(in crate::client) queue: egress::Queue<'turn, 'd, B>,
    pub(in crate::client) work: app::Work<'turn, 'd>,
    pub(in crate::client) wake: ready::Target<'d>,
    pub(in crate::client) region: &'turn mut region::Token<region::Identity<'d>>,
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
    const EMPTY: Self = Self(0);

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
    queue: egress::Queue<'turn, 'd, B>,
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

impl<'permit, 'turn, 'd, B: data::raw::Payload<'d>, S>
    Admission<'permit, 'turn, 'd, B, S>
{
    fn rejected(
        value: egress::NonEmpty<S>,
        cause: Capacity,
    ) -> Self {
        match cause {
            Capacity::Waiting => Self::Saturated(value),
            Capacity::Rejected(cause) => Self::Rejected(Rejected::new(value, cause)),
        }
    }
}

impl<'turn, 'd, C, B: data::raw::Payload<'d>, ID: Identity> Turn<'turn, 'd, C, B, ID> {
    pub(in crate::client) fn new(
        conn: conn::Id<'d, ID>,
        state: &'turn mut C,
        queue: egress::Queue<'turn, 'd, B>,
        work: app::Work<'turn, 'd>,
        wake: ready::Target<'d>,
        driver: &'turn mut driver::Local<'d>,
    ) -> Self {
        let (region, token) = driver.regions_mut();
        Self {
            connection: conn,
            state,
            drain: Drain {
                queue,
                work,
                wake,
                region,
                state: State::EMPTY,
                close: None,
            },
            token,
        }
    }

    pub const fn connection(&self) -> conn::Id<'d, ID> {
        self.connection
    }

    pub fn state(&mut self) -> &mut C {
        self.state
    }

    pub fn requests(
        &mut self,
    ) -> (
        Requests<'_, 'turn, 'd, B, ID>,
        &mut region::Token<region::Identity<'d, 1>>,
    ) {
        (
            Requests {
                connection: self.connection,
                drain: &mut self.drain,
            },
            self.token,
        )
    }

    pub fn admit(
        &mut self,
        value: egress::NonEmpty<B>,
    ) -> Result<Admission<'_, 'turn, 'd, B>, egress::NonEmpty<B>> {
        self.drain.admit(value)
    }

    /// Requests retirement of this exact connection generation.
    pub fn close(&mut self, close: close::Directive) {
        self.drain.close(close);
    }

    /// Projects protocol state and the sole request-admission authority.
    pub fn parts(&mut self) -> (&mut C, Requests<'_, 'turn, 'd, B, ID>) {
        (
            &mut *self.state,
            Requests {
                connection: self.connection,
                drain: &mut self.drain,
            },
        )
    }

    pub(in crate::client) fn finish(self) -> (State, Option<close::Directive>) {
        self.drain.finish()
    }
}

impl<'turn, 'd, B: data::raw::Payload<'d>, ID: Identity> Requests<'_, 'turn, 'd, B, ID> {
    pub const fn connection(&self) -> conn::Id<'d, ID> {
        self.connection
    }

    pub fn now(&self) -> clock::Moment<'d> {
        self.drain.work.clock().now()
    }

    pub fn region(&mut self) -> &mut region::Token<region::Identity<'d>> {
        self.drain.region
    }

    pub fn admit(
        &mut self,
        value: egress::NonEmpty<B>,
    ) -> Result<Admission<'_, 'turn, 'd, B>, egress::NonEmpty<B>> {
        self.drain.admit(value)
    }

    pub fn drain_from<W: egress::Weight>(
        &mut self,
        source: fair::Binding<'_, 'd, egress::NonEmpty<B>, W>,
    ) -> (bool, Result<(), exact::Failure>)
    where
        B: Unpin,
    {
        let drain = &mut *self.drain;
        let mut released = false;
        loop {
            let Some((head, value)) = source.view(drain.region).front_entry() else {
                return (released, Ok(()));
            };
            let Some(permit) = drain.work.permit() else {
                drain.state.insert(Flag::Exhausted);
                return (released, Ok(()));
            };
            let geometry = value.geometry();
            let index = match drain.reserve(permit, geometry) {
                Ok(index) => index,
                Err(Capacity::Waiting) => return (released, Ok(())),
                Err(Capacity::Rejected(cause)) => return (released, Err(cause)),
            };
            // SAFETY: the same token retained this source head throughout
            // admission; only the independent destination was changed.
            let retained: depot::raw::Proof<_, depot::index::Initialized<pool::Head>> =
                unsafe { depot::raw::Proof::new(((source, &mut *drain.region), head)) };
            let (value, permit) = retained.into();
            let held = permit.state_mut(drain.region);
            *held = held.wrapping_sub(W::of(geometry));
            drop(permit);
            let queue = drain.queue;
            let cell = drain.region.borrow_mut(&queue.pool.store.node(index).cell);
            cell.value.write((value.into_inner(), MaybeUninit::new(())));
            unsafe { cell.initialize(geometry, queue.lane) };
            queue.append_reserved(drain.region, index);
            released = true;
        }
    }

    pub fn close(&mut self, close: close::Directive) {
        self.drain.close(close);
    }

    pub fn finish_write(&mut self) {
        self.drain.finish_write();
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
        let Some(permit) = self.drain.permit() else { return Err(value); };
        let geometry = value.geometry();
        let index = match self.drain.reserve(permit, geometry) {
            Ok(index) => index,
            Err(cause) => return Ok(Admission::rejected(value, cause)),
        };
        let queue = self.drain.queue;
        let cell = self.drain.region.borrow_mut(&queue.pool.store.node(index).cell);
        cell.value.write((Either::Left(value.into_inner()), MaybeUninit::new(())));
        unsafe { cell.initialize(geometry, queue.lane) };
        Ok(Admission::Ready(Ready { queue, token: self.drain.region, index }))
    }

    pub fn admit_right(
        &mut self,
        value: egress::NonEmpty<R>,
    ) -> Result<Admission<'_, 'turn, 'd, Either<L, R>, R>, egress::NonEmpty<R>> {
        let Some(permit) = self.drain.permit() else { return Err(value); };
        let geometry = value.geometry();
        let index = match self.drain.reserve(permit, geometry) {
            Ok(index) => index,
            Err(cause) => return Ok(Admission::rejected(value, cause)),
        };
        let queue = self.drain.queue;
        let cell = self.drain.region.borrow_mut(&queue.pool.store.node(index).cell);
        cell.value.write((Either::Right(value.into_inner()), MaybeUninit::new(())));
        unsafe { cell.initialize(geometry, queue.lane) };
        Ok(Admission::Ready(Ready { queue, token: self.drain.region, index }))
    }
}

impl<'turn, 'd, B: data::raw::Payload<'d>> Drain<'turn, 'd, B> {
    fn admit(
        &mut self,
        value: egress::NonEmpty<B>,
    ) -> Result<Admission<'_, 'turn, 'd, B>, egress::NonEmpty<B>> {
        let Some(permit) = self.permit() else { return Err(value); };
        let geometry = value.geometry();
        let index = match self.reserve(permit, geometry) {
            Ok(index) => index,
            Err(cause) => return Ok(Admission::rejected(value, cause)),
        };
        let queue = self.queue;
        let cell = self.region.borrow_mut(&queue.pool.store.node(index).cell);
        cell.value.write((value.into_inner(), MaybeUninit::new(())));
        unsafe { cell.initialize(geometry, queue.lane) };
        Ok(Admission::Ready(Ready { queue, token: self.region, index }))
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
            if !queue.fits(amount) {
                break 'admit exact::Failure::Lane { lane: queue.lane, geometry };
            }
            match queue.pool.credit.mode.poll(
                self.region, queue, credit::Queued::one(geometry.resident()), self.wake,
            ) {
                task::Poll::Pending => {
                    self.state.insert(Flag::Waiting);
                    return Err(Capacity::Waiting);
                }
                task::Poll::Ready(Err(cause)) => {
                    break 'admit exact::Failure::Tickets { lane: queue.lane, cause };
                }
                task::Poll::Ready(Ok(())) => {}
            }
            let Some(index) = queue.pool.store.take_one(self.region) else {
                let lane = credit::Lane::new(queue);
                unsafe { lane.account().release(amount) };
                lane.released(self.region);
                break 'admit exact::Failure::Storage { lane: queue.lane, geometry };
            };
            self.state.remove(Flag::Waiting);
            return Ok(index);
        };
        self.state.remove(Flag::Waiting);
        Err(Capacity::Rejected(failure))
    }

    fn finish(self) -> (State, Option<close::Directive>) {
        if !self.state.contains(Flag::Waiting) {
            self.queue.cancel_wait(self.region);
        }
        (self.state, self.close)
    }

    pub(in crate::client) fn close(&mut self, close: close::Directive) {
        self.close = Some(match self.close {
            Some(current) => current.merge(close),
            None => close,
        });
    }

    pub(in crate::client) fn finish_write(&mut self) {
        self.state.insert(Flag::WriteShutdown);
    }
}

impl<'d, B: data::raw::Payload<'d>> Ready<'_, '_, 'd, B> {
    pub fn push(self) {
        let mut ready = ManuallyDrop::new(self);
        let (queue, index) = (ready.queue, ready.index);
        queue.append_reserved(ready.token, index);
    }
}

impl<'d, B: data::raw::Payload<'d>> Drop for Ready<'_, '_, 'd, B> {
    fn drop(&mut self) {
        let node = self.queue.pool.store.node(self.index);
        node.release_detached(
            self.queue, self.index, credit::Lane::new(self.queue).account(), self.token,
        );
        unsafe { self.token.borrow_mut(&node.cell).value.assume_init_drop() };
    }
}

const _: () = {
    assert!(mem::size_of::<State>() == mem::size_of::<u8>());
    assert!(
        mem::size_of::<Requests<'static, 'static, 'static, &'static [u8], KeyTag<0>>>()
            == mem::size_of::<conn::Id<'static, KeyTag<0>>>() + mem::size_of::<usize>()
    );
};
