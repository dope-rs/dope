use std::{num::NonZero, ops::ControlFlow};

use o3::buffer::{self, hold};

use crate::stream::outbound::{chunk, sender::Head};
use crate::stream::{outbound, release};

/// Progress within the retained first physical owner of one sender queue.
#[derive(Default)]
pub(in crate::stream::outbound) struct Cursor {
    offset: usize,
}

impl Cursor {
    pub(in crate::stream::outbound) const fn offset(&self) -> usize {
        self.offset
    }
}

pub(in crate::stream) struct Prefix<'a, 'b, O: buffer::raw::Segment> {
    entry: chunk::Front<'a, O>,
    front: &'b mut Cursor,
    amount: NonZero<usize>,
}

impl<'a, 'b, O: buffer::raw::Segment> Prefix<'a, 'b, O> {
    pub(in crate::stream::outbound) fn new(
        head: Head<'a, 'b, O>,
    ) -> ControlFlow<Self, (chunk::Front<'a, O>, Option<NonZero<usize>>)> {
        let (mut entry, front, amount) = head.into_parts();
        let free = entry.get_mut().len() - front.offset;
        if amount.get() >= free {
            return ControlFlow::Continue((entry, NonZero::new(amount.get() - free)));
        }
        ControlFlow::Break(Self {
            entry,
            front,
            amount,
        })
    }
}

impl<O: buffer::raw::Segment> Prefix<'_, '_, O> {
    pub(in crate::stream) fn retire<M: release::Mode>(
        self,
        released: &mut outbound::Charge,
        proof: &mut M::Projection,
    ) {
        let Self {
            mut entry,
            front,
            amount,
        } = self;
        front.offset += amount.get();
        let chunk::Node::Segments(owners) = entry.get_mut() else {
            return;
        };
        while let Some((len, resident)) = owners.discard_before(front.offset) {
            front.offset -= len.get();
            released.resident_bytes += resident;
            released.segments += 1;
            M::add(proof, hold::Charge::from_owner(len.get(), resident));
        }
    }
}

const _: () = assert!(size_of::<Cursor>() == size_of::<usize>());
