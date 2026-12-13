use std::{num::NonZero, ops::ControlFlow};

use o3::{
    buffer::{
        hold::{self, evidence},
        segments::scatter::lanes,
    },
    mem::slot,
};

use crate::stream::{self, cache::BufferCache, release::Mode};

/// Affine queue mutation awaiting its budget and mode-selected evidence.
pub(crate) struct Batch<M: Mode> {
    pub(crate) budget: stream::Charge,
    pub(crate) proof: M::Projection,
}

impl<M: Mode> Batch<M> {
    pub(crate) fn wire_bytes(wire: usize) -> Self {
        Self {
            budget: stream::Charge {
                wire_bytes: wire,
                ..stream::Charge::default()
            },
            proof: M::Projection::default(),
        }
    }

    fn account<const N: usize>(
        &mut self,
        resident: usize,
        segments: usize,
        delta: [hold::Charge; N],
    ) {
        self.budget.resident_bytes += resident;
        self.budget.segments += segments;
        for (proof, amount) in self.proof.as_mut().iter_mut().zip(delta) {
            proof.logical += amount.logical;
            proof.resident += amount.resident;
            proof.owners += amount.owners;
        }
    }

    pub(crate) fn drain(&mut self, mut chunks: lanes::Binding<'_, '_>, buffers: &mut BufferCache) {
        while let Some(payload) = chunks.pop_front() {
            if M::ENABLED {
                self.release::<1>(payload, buffers);
            } else {
                self.release::<0>(payload, buffers);
            }
        }
    }

    fn release<const N: usize>(
        &mut self,
        payload: slot::Occupied<'_, lanes::Member<'_>>,
        buffers: &mut BufferCache,
    ) {
        let item = lanes::Member::release::<N>(payload);
        self.account(item.resident, item.segments, item.proof);
        if let Some(owner) = item.copied {
            buffers.recycle(owner);
        }
    }

    pub(crate) fn retire(
        &mut self,
        chunks: &mut lanes::Binding<'_, '_>,
        offset: &mut usize,
        left: NonZero<usize>,
        buffers: &mut BufferCache,
    ) -> Option<NonZero<usize>> {
        if M::ENABLED {
            self.ack::<1>(chunks, offset, left, buffers)
        } else {
            self.ack::<0>(chunks, offset, left, buffers)
        }
    }

    fn ack<const N: usize>(
        &mut self,
        chunks: &mut lanes::Binding<'_, '_>,
        offset: &mut usize,
        left: NonZero<usize>,
        buffers: &mut BufferCache,
    ) -> Option<NonZero<usize>> {
        let Some(Ok(step)) = chunks.retire::<N>(*offset, left) else {
            unreachable!("lane")
        };
        match step {
            ControlFlow::Break((payload, rest)) => {
                *offset = 0;
                self.release::<N>(payload, buffers);
                NonZero::new(rest)
            }
            ControlFlow::Continue(trim) => {
                *offset = trim.front;
                self.account(trim.resident, trim.segments, trim.proof);
                None
            }
        }
    }
}

const _: () = {
    assert!(size_of::<Batch<evidence::Off>>() == size_of::<stream::Charge>());
    assert!(size_of::<Batch<evidence::On>>() == 2 * size_of::<stream::Charge>());
};
