//! Send-owner retirement committed after its queue budget release.

mod cause;
mod mode;
mod sink;

pub use cause::Cause;
pub use mode::Mode;
pub use sink::Sink;

use std::{convert::Infallible, mem::MaybeUninit, ptr};

use o3::{
    buffer::{Residency, hold::evidence, segments},
    depot::queue::pool,
    mem::slot,
};

use crate::stream::{self, outbound};
use outbound::chunk;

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

    fn owned(&mut self, logical: usize, resident: usize) {
        for proof in self.proof.as_mut() {
            proof.logical_bytes += logical;
            proof.resident_bytes += resident;
            proof.owners += 1;
        }
    }

    pub(crate) fn release<'a, 'd>(
        &mut self,
        mut front: pool::Front<'a, chunk::Node<'d>, ()>,
        buffers: &mut outbound::BufferCache,
    ) -> pool::raw::Lane<'a, chunk::Node<'d>> {
        let value = ptr::from_mut(front.get_mut());
        let lane = front.forget();
        // SAFETY: this same exclusive Map/Lanes loan retains the allocation.
        // Forget changed only disjoint links and free counters. No admission,
        // observer or failure occurs before every original field is consumed.
        // The accumulated evidence is a subset of this admitted stream's owners.
        let (resident, segments) = unsafe {
            match &mut *value {
                chunk::Node::Inline(_) => (0, 1),
                chunk::Node::Copied(owner) => {
                    let resident = owner.resident();
                    if M::ENABLED {
                        self.owned(owner.as_slice().len(), resident);
                    }
                    buffers.recycle(ptr::read(owner).into_vec());
                    (resident, 1)
                }
                chunk::Node::Owned(owner) => {
                    let resident = owner.capacity();
                    if M::ENABLED {
                        self.owned(owner.len(), resident);
                    }
                    ptr::drop_in_place(owner);
                    (resident, 1)
                }
                chunk::Node::Allocated(owner) => {
                    let resident = owner.capacity();
                    if M::ENABLED {
                        self.owned(owner.len(), resident);
                    }
                    ptr::drop_in_place(owner);
                    (resident, 1)
                }
                chunk::Node::Complete(owner) => {
                    let resident = owner.resident();
                    if M::ENABLED {
                        self.owned(resident, resident);
                    }
                    ptr::drop_in_place(owner);
                    (resident, 1)
                }
                chunk::Node::Retained(source) => {
                    let resident = source.resident();
                    let segments = source.count().get() as usize;
                    let owner = slot::raw::Vacant::new(
                        &mut *ptr::from_mut(source)
                            .cast::<MaybeUninit<segments::raw::Data<'d, (), Infallible>>>(),
                    )
                    .assume_init();
                    M::retained(&mut self.proof, owner);
                    (resident, segments)
                }
            }
        };
        self.budget.resident_bytes += resident;
        self.budget.segments += segments;
        lane
    }
}

const _: () = {
    assert!(core::mem::size_of::<Batch<evidence::Off>>() == core::mem::size_of::<stream::Charge>());
    assert!(
        core::mem::size_of::<Batch<evidence::On>>() == 2 * core::mem::size_of::<stream::Charge>()
    );
};
