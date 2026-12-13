//! Generation-bound request admission and final-link publication.

use std::{mem::MaybeUninit, task};

use crate::network::conn::egress::{
    self, credit,
    metadata::{self, pool},
    reserve::{demand, exact},
};
use dope_core::driver::{
    route::{Identity, KeyTag},
    schedule::{app, clock, ready},
};
use dope_core::io::transfer;
use dope_net::link::egress::{Geometry, data};
use o3::{
    base::cell::region,
    depot::{arena::linked::row, queue::pool::fair},
    mem::{self, Rejected, Return, lease::Open},
};

use crate::client::{close, conn};

type Taken<'turn, 'd, B> = pool::Taken<'turn, 'd, B, (), credit::Ready<'d>, demand::Fallible>;
type Posted<'turn, 'permit, 'd, B> = row::Posted<
    'turn,
    'permit,
    'd,
    B,
    MaybeUninit<()>,
    transfer::NonZero,
    <credit::Ready<'d> as credit::Access<'d>>::Book,
    demand::Fallible,
>;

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
    assert!(size_of::<Enabled>() == 0);
    assert!(size_of::<Disabled>() == 0);
};

pub struct Requests<'view, 'turn, 'd, B: data::Payload<'d>, ID: Identity = KeyTag<0>> {
    pub(in crate::client) connection: conn::Id<'d, ID>,
    pub(in crate::client) lane: Lane<'turn, 'd, B>,
    pub(in crate::client) region: &'view mut region::Token<region::Identity<'d>>,
    pub(in crate::client) close: Option<close::Directive>,
}

pub(in crate::client) struct Lane<'turn, 'd, B: data::Payload<'d>> {
    pub(in crate::client) queue: metadata::Queue<'turn, 'd, B>,
    pub(in crate::client) work: app::Work<'turn, 'd>,
    pub(in crate::client) wake: ready::Target<'d>,
    pub(in crate::client) state: State,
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
pub struct Ready<'permit, 'turn, 'd, B: data::Payload<'d>> {
    held: mem::Lease<Posted<'turn, 'permit, 'd, B>, Open>,
}

#[must_use]
pub enum Admission<'permit, 'turn, 'd, B: data::Payload<'d>> {
    Ready(Ready<'permit, 'turn, 'd, B>),
    Saturated(egress::NonEmpty<B>),
    Rejected(Rejected<egress::NonEmpty<B>, exact::Failure>),
}

pub(in crate::client) enum Capacity {
    Waiting,
    Rejected(exact::Failure),
}

#[derive(Debug)]
pub enum Refusal {
    Exhausted,
    Saturated,
    Rejected(exact::Failure),
}

impl<'turn, 'd, B: data::Payload<'d>, ID: Identity> Requests<'_, 'turn, 'd, B, ID> {
    pub const fn connection(&self) -> conn::Id<'d, ID> {
        self.connection
    }

    pub fn now(&self) -> clock::Moment<'d> {
        self.lane.work.clock().now()
    }

    pub fn region(&mut self) -> &mut region::Token<region::Identity<'d>> {
        self.region
    }

    /// Reports whether source credit was released. `Ready(())` means the source is empty.
    pub fn drain_from<W: egress::Weight>(
        &mut self,
        source: fair::Binding<'_, 'd, egress::NonEmpty<B>, W>,
    ) -> (bool, Result<task::Poll<()>, exact::Failure>)
    where
        B: Unpin,
    {
        let mut released = false;
        while let Some((head, cells)) = source.split_front(self.region) {
            let (slot, geometry) = match self.lane.claim(cells, head.get()) {
                Ok(claim) => claim,
                Err(Refusal::Saturated | Refusal::Exhausted) => {
                    return (released, Ok(task::Poll::Pending));
                }
                Err(Refusal::Rejected(cause)) => return (released, Err(cause)),
            };
            let (permit, filled) = slot.0.fill_from(cells, head, geometry.wire());
            permit.state_mut(self.region).refund(geometry.wire());
            drop(permit);
            filled.append(self.region);
            released = true;
        }
        (released, Ok(task::Poll::Ready(())))
    }

    pub fn admit(
        &mut self,
        value: egress::NonEmpty<B>,
    ) -> Result<Admission<'_, 'turn, 'd, B>, egress::NonEmpty<B>> {
        match self
            .lane
            .claim(region::Cells::from_token(self.region), &value)
        {
            Ok((slot, geometry)) => Ok(Admission::Ready(
                self.install::<0, _>(slot, geometry, value),
            )),
            Err(Refusal::Exhausted) => Err(value),
            Err(Refusal::Saturated) => Ok(Admission::Saturated(value)),
            Err(Refusal::Rejected(cause)) => Ok(Admission::Rejected(Rejected::new(value, cause))),
        }
    }

    pub fn admit_with<const BRANCH: u8, S, R>(
        &mut self,
        owner: R,
        value: egress::NonEmpty<S>,
    ) -> Result<(R, Ready<'_, 'turn, 'd, B>), Refusal>
    where
        S: mem::raw::Convert<B, BRANCH>,
        R: Return<Item = egress::NonEmpty<S>>,
    {
        let (slot, geometry) = match self
            .lane
            .claim(region::Cells::from_token(self.region), &value)
        {
            Ok(claim) => claim,
            Err(cause) => {
                owner.return_item(value);
                return Err(cause);
            }
        };
        Ok((owner, self.install::<BRANCH, _>(slot, geometry, value)))
    }

    fn install<const BRANCH: u8, S: mem::raw::Convert<B, BRANCH>>(
        &mut self,
        slot: Taken<'turn, 'd, B>,
        geometry: Geometry,
        value: egress::NonEmpty<S>,
    ) -> Ready<'_, 'turn, 'd, B> {
        let body = S::into(value.into_inner());
        let post = slot.post(self.region, body, (), geometry);
        Ready {
            held: mem::Lease::open(post, ()),
        }
    }

    pub fn close(&mut self, close: close::Directive) {
        merge(&mut self.close, close);
    }

    pub fn finish_write(&mut self) {
        self.lane.state.insert(Flag::WriteShutdown);
    }
}

pub(in crate::client) fn merge(close: &mut Option<close::Directive>, rule: close::Directive) {
    *close = Some(match *close {
        Some(current) => current.merge(rule),
        None => rule,
    });
}

impl<'turn, 'd, B: data::Payload<'d>> Lane<'turn, 'd, B> {
    fn claim<S>(
        &mut self,
        cells: &mut region::Cells<region::Identity<'d>>,
        value: &egress::NonEmpty<S>,
    ) -> Result<(Taken<'turn, 'd, B>, Geometry), Refusal> {
        let permit = self.permit().ok_or(Refusal::Exhausted)?;
        let geometry = value.geometry();
        let slot = self
            .reserve(permit, cells, geometry)
            .map_err(|cause| match cause {
                Capacity::Waiting => Refusal::Saturated,
                Capacity::Rejected(cause) => Refusal::Rejected(cause),
            })?;
        Ok((slot, geometry))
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
        cells: &mut region::Cells<region::Identity<'d>>,
        geometry: Geometry,
    ) -> Result<Taken<'turn, 'd, B>, Capacity> {
        let queue = self.queue;
        let amount = [1, geometry.resident().raw()];
        let poll = if queue.row.account().fits(amount) {
            exact::poll(queue, cells, geometry, self.wake)
        } else {
            task::Poll::Ready(Err(exact::Failure::Lane {
                lane: queue.lane(),
                geometry,
            }))
        };
        match poll {
            task::Poll::Pending => {
                self.state.insert(Flag::Waiting);
                Err(Capacity::Waiting)
            }
            task::Poll::Ready(result) => {
                self.state.remove(Flag::Waiting);
                result.map_err(Capacity::Rejected)
            }
        }
    }
}

impl<'d, B: data::Payload<'d>> Ready<'_, '_, 'd, B> {
    pub fn push(self) {
        self.held.into_parts().0.append();
    }
}

const _: () = {
    assert!(size_of::<State>() == size_of::<u8>());
};
