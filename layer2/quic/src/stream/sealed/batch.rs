use std::{mem::MaybeUninit, ptr};

use o3::{
    buffer::{Residency, hold::evidence},
    depot::queue::pool,
    mem::slot,
};

use crate::stream::{self, outbound, release::Mode, send};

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

    fn owned(&mut self, logical: usize, resident: usize) -> (usize, usize) {
        for proof in self.proof.as_mut() {
            proof.logical_bytes += logical;
            proof.resident_bytes += resident;
            proof.owners += 1;
        }
        (resident, 1)
    }

    unsafe fn destroy<T>(
        &mut self,
        logical: usize,
        resident: usize,
        owner: &mut T,
    ) -> (usize, usize) {
        let charge = self.owned(logical, resident);
        // SAFETY: the detached field has exactly one remaining destructor.
        unsafe { ptr::drop_in_place(owner) };
        charge
    }

    pub(crate) fn release<'a, 'd>(
        &mut self,
        mut front: pool::Front<'a, send::Buffer<'d>, ()>,
        buffers: &mut outbound::BufferCache,
    ) -> pool::raw::Lane<'a, send::Buffer<'d>> {
        let value = ptr::from_mut(front.get_mut());
        let lane = front.forget();
        // SAFETY: forget refunds the node and writes only disjoint links and counters.
        // The same exclusive Map/Lanes loan prevents reuse until this field is consumed.
        // All evidence sums are bounded by the original admission.
        let (resident, segments) = unsafe {
            match &mut *value {
                send::Buffer::Inline(_) => (0, 1),
                send::Buffer::Copied(owner) => {
                    let owner = ptr::read(owner).into_vec();
                    let logical = if M::ENABLED { owner.len() } else { 0 };
                    let charge = self.owned(logical, owner.capacity());
                    buffers.recycle(owner);
                    charge
                }
                send::Buffer::Owned(owner) => {
                    let logical = if M::ENABLED { owner.len() } else { 0 };
                    self.destroy(logical, owner.capacity(), owner)
                }
                send::Buffer::Allocated(owner) => {
                    let logical = if M::ENABLED { owner.len() } else { 0 };
                    self.destroy(logical, owner.capacity(), owner)
                }
                send::Buffer::Complete(owner) => {
                    let resident = owner.resident();
                    self.destroy(resident, resident, owner)
                }
                send::Buffer::Retained(source) => {
                    let resident = source.resident();
                    let segments = source.count().get() as usize;
                    let place: &mut MaybeUninit<_> = &mut *ptr::from_mut(source).cast();
                    M::retained(&mut self.proof, slot::raw::Vacant::new(place).assume_init());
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
    assert!(size_of::<Batch<evidence::Off>>() == size_of::<stream::Charge>());
    assert!(size_of::<Batch<evidence::On>>() == 2 * size_of::<stream::Charge>());
};
