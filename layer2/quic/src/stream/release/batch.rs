use o3::buffer::hold;

use crate::stream::{outbound, release};
use hold::evidence;
use outbound::chunk;

/// Affine queue mutation awaiting its budget and mode-selected evidence.
pub(crate) struct Batch<M: release::Mode> {
    pub(crate) budget: outbound::Charge,
    pub(crate) proof: M::Projection,
}

impl<M: release::Mode> Batch<M> {
    pub(crate) fn wire_bytes(wire: usize) -> Self {
        Self {
            budget: outbound::Charge {
                wire_bytes: wire,
                ..outbound::Charge::default()
            },
            proof: M::Projection::default(),
        }
    }
}

const _: () = {
    assert!(
        core::mem::size_of::<Batch<evidence::Off>>() == core::mem::size_of::<outbound::Charge>()
    );
    assert!(
        core::mem::size_of::<Batch<evidence::On>>() == 2 * core::mem::size_of::<outbound::Charge>()
    );
};

mod raw {
    use std::{mem::MaybeUninit, ptr};

    use o3::{
        buffer::{Residency, segments::Source},
        depot::queue::pool,
        mem::slot,
    };

    use super::*;

    impl<M: release::Mode> Batch<M> {
        pub(crate) fn release<'a, 'd>(
            &mut self,
            mut front: pool::Front<'a, chunk::Node<'d>, ()>,
            buffers: &mut outbound::BufferCache,
        ) -> pool::Lane<'a, chunk::Node<'d>> {
            let value = ptr::from_mut(front.get_mut());
            let lane = front.forget();
            // SAFETY: this same exclusive Map/Lanes loan retains the allocation.
            // Forget changed only disjoint links and free counters. No admission,
            // observer or failure occurs before every original field is consumed.
            // The accumulated evidence is a subset of this admitted stream's owners.
            let (resident_bytes, segments) = unsafe {
                match &mut *value {
                    chunk::Node::Inline(_) => (0, 1),
                    chunk::Node::Copied(owner) => {
                        let resident = owner.resident();
                        M::owned(&mut self.proof, owner.as_slice().len(), resident);
                        buffers.recycle(ptr::read(owner));
                        (resident, 1)
                    }
                    chunk::Node::Owned(owner) => {
                        let resident = owner.capacity();
                        M::owned(&mut self.proof, owner.len(), resident);
                        ptr::drop_in_place(owner);
                        (resident, 1)
                    }
                    chunk::Node::Retained(source) => {
                        let resident = source.resident();
                        let segments = source.count().into_raw() as usize;
                        let owner = slot::Vacant::new(
                            &mut *ptr::from_mut(source).cast::<MaybeUninit<Source<'d>>>(),
                        )
                        .assume_init();
                        M::retained(&mut self.proof, owner);
                        (resident, segments)
                    }
                }
            };
            self.budget.resident_bytes += resident_bytes;
            self.budget.segments += segments;
            lane
        }
    }
}
