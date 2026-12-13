//! Retransmittable stream storage tied to its retained owner lifetime.

use std::{convert::Infallible, mem::MaybeUninit, num::NonZero};

use crate::stream;
use o3::buffer::{
    self, hold,
    segments::{self, scatter::lanes},
    storage::{self, inline},
    write::consume,
};

use o3::{
    depot::capacity,
    mem::slot::{self, Occupied},
};

pub mod admit;

/// Absolute capacity of a connection's stream send queue.
pub struct Limit {
    pub(crate) wire: NonZero<usize>,
    pub(crate) resident: NonZero<usize>,
    pub(crate) segments: NonZero<usize>,
}

impl Limit {
    pub const fn fits(&self, charge: stream::Charge) -> bool {
        charge.wire_bytes <= self.wire.get()
            && charge.resident_bytes <= self.resident.get()
            && charge.segments <= self.segments.get()
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum Boundary {
    #[default]
    More,
    End,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Overflow {
    Wire { left: usize, right: usize },
    Resident { left: usize, right: usize },
}

impl From<Infallible> for Overflow {
    fn from(error: Infallible) -> Self {
        match error {}
    }
}

const _: () = {
    assert!(size_of::<Boundary>() == size_of::<bool>());
    assert!(align_of::<Boundary>() == align_of::<bool>());
};

/// Retransmittable stream storage with exact retained-owner lifetime.
pub enum Buffer<'d> {
    Inline(inline::Bytes),
    Owned(Vec<u8>),
    Allocated(storage::Owned),
    Complete(storage::Exact),
    Retained(segments::raw::Data<'d, (), Infallible>),
}

impl Buffer<'_> {
    pub fn inline(bytes: &[u8]) -> Result<Self, consume::Error> {
        inline::Bytes::from_slice(bytes).map(Self::Inline)
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Inline(bytes) => bytes.len(),
            Self::Owned(bytes) => bytes.len(),
            Self::Allocated(bytes) => bytes.len(),
            Self::Complete(bytes) => buffer::Residency::resident(bytes),
            Self::Retained(bytes) => bytes.len().get(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn segments(&self) -> usize {
        match self {
            Self::Retained(source) => source.count().get() as usize,
            _ => usize::from(!self.is_empty()),
        }
    }

    pub fn resident(&self) -> usize {
        match self {
            Self::Inline(_) => 0,
            Self::Owned(bytes) => bytes.capacity(),
            Self::Allocated(bytes) => bytes.capacity(),
            Self::Complete(bytes) => buffer::Residency::resident(bytes),
            Self::Retained(bytes) => buffer::Residency::resident(bytes),
        }
    }
}

impl<'d> From<segments::raw::Data<'d, (), Infallible>> for Buffer<'d> {
    fn from(body: segments::raw::Data<'d, (), Infallible>) -> Self {
        Self::Retained(body)
    }
}

impl From<storage::Owned> for Buffer<'_> {
    fn from(body: storage::Owned) -> Self {
        Self::Allocated(body)
    }
}

impl From<storage::Exact> for Buffer<'_> {
    fn from(body: storage::Exact) -> Self {
        Self::Complete(body)
    }
}

impl Buffer<'_> {
    pub fn write_charge<'out>(
        &self,
        out: &'out mut MaybeUninit<hold::Charge>,
    ) -> &'out mut hold::Charge {
        use hold::Charge;
        let charge = match self {
            Self::Inline(_) => Charge::default(),
            Self::Owned(body) => Charge::from_owner(body.len(), body.capacity()),
            Self::Allocated(body) => Charge::from_owner(body.len(), body.capacity()),
            Self::Complete(body) => {
                let resident = buffer::Residency::resident(body);
                Charge::from_owner(resident, resident)
            }
            Self::Retained(body) => return body.write_charge(out),
        };
        out.write(charge)
    }
}

const _: () = assert!(size_of::<Option<Buffer<'static>>>() == size_of::<Buffer<'static>>());

pub struct Demand<P> {
    pub charge: stream::Charge,
    pub chunks: capacity::Count,
    pub plan: P,
}

impl<P> Demand<P> {
    pub fn inline(len: usize, plan: P) -> Self {
        let chunks = u32::from(len != 0);
        Self {
            charge: stream::Charge {
                wire_bytes: len,
                resident_bytes: 0,
                segments: chunks as usize,
            },
            chunks: capacity::Count::new(chunks),
            plan,
        }
    }
}

/// The input remains in its caller's storage after rejection.
pub struct Retained;

impl<'d, T: Batch<'d, Rejected = Self>> From<T> for Retained {
    fn from(loan: T) -> Self {
        drop(loan);
        Self
    }
}

pub struct Nodes<'s, 'd>(lanes::Reserve<'s, 'd>);

impl<'d> Nodes<'_, 'd> {
    pub fn append(&mut self, buffer: Buffer<'d>) {
        let Some(slot) = self.0.vacant() else {
            unreachable!("nodes")
        };
        slot.append(match buffer {
            Buffer::Inline(bytes) => lanes::Member::Inline(bytes),
            Buffer::Owned(bytes) => lanes::Member::Owned(bytes),
            Buffer::Allocated(bytes) => lanes::Member::Allocated(bytes),
            Buffer::Complete(bytes) => lanes::Member::Complete(bytes),
            Buffer::Retained(data) => lanes::Member::Retained(data),
        });
    }
}

type Parts<'s, 'd, W> = (W, &'s Demand<<W as Batch<'d>>::Plan>, Nodes<'s, 'd>);

pub struct Grant<'s, 'd, W: Batch<'d>>(Parts<'s, 'd, W>);

impl<'s, 'd, W: Batch<'d>> Grant<'s, 'd, W> {
    pub(crate) fn new(
        owner: W,
        demand: &'s Demand<W::Plan>,
        nodes: lanes::Reserve<'s, 'd>,
    ) -> Self {
        Self((owner, demand, Nodes(nodes)))
    }

    pub fn into_parts(self) -> Parts<'s, 'd, W> {
        self.0
    }
}

pub struct Discard<'s, 'd, W: Batch<'d>>(W, Option<&'s Demand<<W as Batch<'d>>::Plan>>);

impl<'s, 'd, W: Batch<'d>> Discard<'s, 'd, W> {
    pub(crate) fn new(owner: W, demand: Option<&'s Demand<W::Plan>>) -> Self {
        Self(owner, demand)
    }

    pub fn into_parts(self) -> (W, Option<&'s Demand<W::Plan>>) {
        (self.0, self.1)
    }
}

pub trait Batch<'d>: Sized {
    type Plan;
    type Error: Into<Overflow>;
    type Rejected: From<Self>;

    fn demand<'out>(
        &self,
        out: slot::Vacant<'out, Demand<Self::Plan>>,
    ) -> Result<Occupied<'out, Demand<Self::Plan>>, Self::Error>;

    fn discard(discard: Discard<'_, 'd, Self>) {
        drop(discard);
    }

    fn publish(grant: Grant<'_, 'd, Self>) -> Boundary;
}

impl<'d> Batch<'d> for Buffer<'d> {
    type Plan = bool;
    type Error = Infallible;
    type Rejected = Self;

    fn demand<'out>(
        &self,
        out: slot::Vacant<'out, Demand<bool>>,
    ) -> Result<Occupied<'out, Demand<bool>>, Infallible> {
        let charge = stream::Charge::for_buffer(self);
        let emit = charge.wire_bytes != 0;
        Ok(out.insert(Demand {
            charge,
            chunks: capacity::Count::new(u32::from(emit)),
            plan: emit,
        }))
    }

    fn publish(grant: Grant<'_, 'd, Self>) -> Boundary {
        let (owner, demand, mut nodes) = grant.into_parts();
        if demand.plan {
            nodes.append(owner);
        }
        Boundary::More
    }
}

impl<'d> Batch<'d> for (Buffer<'d>, Option<Buffer<'d>>, Boundary) {
    type Plan = [bool; 2];
    type Error = Overflow;
    type Rejected = Self;

    fn demand<'out>(
        &self,
        out: slot::Vacant<'out, Demand<[bool; 2]>>,
    ) -> Result<Occupied<'out, Demand<[bool; 2]>>, Overflow> {
        let head = stream::Charge::for_buffer(&self.0);
        let tail = match &self.1 {
            Some(tail) => stream::Charge::for_buffer(tail),
            None => stream::Charge::default(),
        };
        let wire = head
            .wire_bytes
            .checked_add(tail.wire_bytes)
            .ok_or(Overflow::Wire {
                left: head.wire_bytes,
                right: tail.wire_bytes,
            })?;
        let resident =
            head.resident_bytes
                .checked_add(tail.resident_bytes)
                .ok_or(Overflow::Resident {
                    left: head.resident_bytes,
                    right: tail.resident_bytes,
                })?;
        let first = head.wire_bytes != 0;
        let second = tail.wire_bytes != 0;
        Ok(out.insert(Demand {
            charge: stream::Charge {
                wire_bytes: wire,
                resident_bytes: resident,
                segments: head.segments + tail.segments,
            },
            chunks: capacity::Count::new(u32::from(first) + u32::from(second)),
            plan: [first, second],
        }))
    }

    fn publish(grant: Grant<'_, 'd, Self>) -> Boundary {
        let ((head, tail, boundary), demand, mut nodes) = grant.into_parts();
        let [first, second] = demand.plan;
        if first {
            nodes.append(head);
        }
        if let Some(tail) = tail
            && second
        {
            nodes.append(tail);
        }
        boundary
    }
}

impl<'d> Batch<'d> for inline::Bytes {
    type Plan = bool;
    type Error = Infallible;
    type Rejected = Self;

    fn demand<'out>(
        &self,
        out: slot::Vacant<'out, Demand<bool>>,
    ) -> Result<Occupied<'out, Demand<bool>>, Infallible> {
        let len = self.len();
        Ok(out.insert(Demand::inline(len, len != 0)))
    }

    fn publish(grant: Grant<'_, 'd, Self>) -> Boundary {
        let (owner, demand, mut nodes) = grant.into_parts();
        if demand.plan {
            nodes.append(Buffer::Inline(owner));
        }
        Boundary::More
    }
}
