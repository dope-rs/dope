use std::{convert::Infallible, mem::ManuallyDrop};

use crate::stream::{self, send};
use o3::{
    buffer::storage::inline,
    depot::{self, arena::linked, capacity},
    mem::slot::{self, Occupied},
};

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

/// # Safety
/// Demand counts the unchanged input’s exact wire, resident, range and node costs for at most two nonempty buffers.
/// Rejection returns the original input or ends its loan without consuming the queued value.
pub unsafe trait Batch<'d>: Sized {
    type Plan;
    type Error: Into<send::Overflow>;
    type Rejected: From<Self>;

    fn demand<'out>(
        &self,
        out: slot::raw::Vacant<'out, Demand<Self::Plan>>,
    ) -> Result<Occupied<'out, Demand<Self::Plan>>, Self::Error>;

    /// # Safety
    /// A supplied plan was measured from this unchanged source.
    unsafe fn discard(self, _: Option<&Demand<Self::Plan>>) {
        drop(self);
    }

    /// # Safety
    /// This is the unchanged input measured by the plan, with the complete exact
    /// node reservation. Consume every nonempty owner once, without failure.
    unsafe fn publish(
        self,
        demand: &Demand<Self::Plan>,
        nodes: linked::raw::Reserve<send::Buffer<'d>, linked::raw::Bound<'_, send::Buffer<'d>>>,
    ) -> send::Boundary;
}

unsafe impl<'d> Batch<'d> for send::Buffer<'d> {
    type Plan = bool;
    type Error = Infallible;
    type Rejected = Self;

    fn demand<'out>(
        &self,
        out: slot::raw::Vacant<'out, Demand<bool>>,
    ) -> Result<Occupied<'out, Demand<bool>>, Infallible> {
        let charge = stream::Charge::for_buffer(self);
        let emit = charge.wire_bytes != 0;
        Ok(out.insert(Demand {
            charge,
            chunks: capacity::Count::new(u32::from(emit)),
            plan: emit,
        }))
    }

    unsafe fn publish(
        self,
        demand: &Demand<Self::Plan>,
        nodes: linked::raw::Reserve<Self, linked::raw::Bound<'_, Self>>,
    ) -> send::Boundary {
        let mut nodes = ManuallyDrop::new(nodes);
        if demand.plan {
            // SAFETY: this original nonempty owner consumes its one admitted debit.
            linked::raw::Reserve::append(unsafe { depot::raw::Proof::new(&mut nodes) }, self);
        }
        send::Boundary::More
    }
}

unsafe impl<'d> Batch<'d> for (send::Buffer<'d>, Option<send::Buffer<'d>>, send::Boundary) {
    type Plan = [bool; 2];
    type Error = send::Overflow;
    type Rejected = Self;

    fn demand<'out>(
        &self,
        out: slot::raw::Vacant<'out, Demand<[bool; 2]>>,
    ) -> Result<Occupied<'out, Demand<[bool; 2]>>, send::Overflow> {
        let head = stream::Charge::for_buffer(&self.0);
        let tail = match &self.1 {
            Some(tail) => stream::Charge::for_buffer(tail),
            None => stream::Charge::default(),
        };
        let wire = head
            .wire_bytes
            .checked_add(tail.wire_bytes)
            .ok_or(send::Overflow::Wire {
                left: head.wire_bytes,
                right: tail.wire_bytes,
            })?;
        let resident = head.resident_bytes.checked_add(tail.resident_bytes).ok_or(
            send::Overflow::Resident {
                left: head.resident_bytes,
                right: tail.resident_bytes,
            },
        )?;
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

    unsafe fn publish(
        self,
        demand: &Demand<Self::Plan>,
        nodes: linked::raw::Reserve<send::Buffer<'d>, linked::raw::Bound<'_, send::Buffer<'d>>>,
    ) -> send::Boundary {
        let (head, tail, boundary) = self;
        let [first, second] = demand.plan;
        let mut nodes = ManuallyDrop::new(nodes);
        if first {
            linked::raw::Reserve::append(unsafe { depot::raw::Proof::new(&mut nodes) }, head);
        }
        if let Some(tail) = tail
            && second
        {
            linked::raw::Reserve::append(unsafe { depot::raw::Proof::new(&mut nodes) }, tail);
        }
        boundary
    }
}

unsafe impl<'d> Batch<'d> for inline::Bytes {
    type Plan = bool;
    type Error = Infallible;
    type Rejected = Self;

    fn demand<'out>(
        &self,
        out: slot::raw::Vacant<'out, Demand<bool>>,
    ) -> Result<Occupied<'out, Demand<bool>>, Infallible> {
        let len = self.len();
        Ok(out.insert(Demand::inline(len, len != 0)))
    }

    unsafe fn publish(
        self,
        demand: &Demand<Self::Plan>,
        nodes: linked::raw::Reserve<send::Buffer<'d>, linked::raw::Bound<'_, send::Buffer<'d>>>,
    ) -> send::Boundary {
        let mut nodes = ManuallyDrop::new(nodes);
        if demand.plan {
            linked::raw::Reserve::append(
                unsafe { depot::raw::Proof::new(&mut nodes) },
                send::Buffer::Inline(self),
            );
        }
        send::Boundary::More
    }
}
