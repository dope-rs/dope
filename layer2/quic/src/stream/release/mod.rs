//! Send-owner retirement committed after its queue budget release.

mod cause;
mod mode;

pub use cause::Cause;
pub use mode::Mode;

use std::{convert::Infallible, marker::PhantomData, mem::MaybeUninit, ptr};

use o3::{
    buffer::{Residency, hold::evidence, segments},
    depot::queue::pool,
    mem::slot,
};

use crate::stream::{self, outbound, send};
use send::admit::Source;

pub(crate) struct Bound<'a, I, E> {
    pub(crate) sink: &'a mut E,
    pub(crate) identity: I,
}

impl<'a, I: Copy, E: Sink<I>> Bound<'a, I, E> {
    pub(crate) fn new(sink: &'a mut E, identity: I) -> Self {
        Self { sink, identity }
    }

    pub(crate) fn notify(
        &mut self,
        proof: <E::Mode as evidence::Mode>::Projection,
        source: Source,
        cause: Cause,
    ) {
        if let Some(observer) = self.sink.receipts() {
            observer.release(self.identity, proof, source, cause);
        }
    }
}

pub trait Sink<I = ()> {
    type Mode: Mode;

    fn receipts(&mut self) -> Option<&mut impl Observer<I, Mode = Self::Mode>> {
        None::<&mut (Infallible, PhantomData<Self>)>
    }
}

pub trait Observer<I = ()> {
    type Mode: Mode;
    const ENABLED: bool = true;

    fn release(
        &mut self,
        owner: I,
        proof: <Self::Mode as evidence::Mode>::Projection,
        source: Source,
        cause: Cause,
    );
}

impl<I, S: Sink<I> + ?Sized> Observer<I> for (Infallible, PhantomData<S>) {
    type Mode = S::Mode;

    fn release(&mut self, _: I, _: <S::Mode as evidence::Mode>::Projection, _: Source, _: Cause) {
        match self.0 {}
    }
}

impl<I, O: Observer<I>> Sink<I> for O {
    type Mode = O::Mode;

    fn receipts(&mut self) -> Option<&mut impl Observer<I, Mode = Self::Mode>> {
        O::ENABLED.then_some(self)
    }
}

impl Sink for () {
    type Mode = evidence::Off;
}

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
        mut front: pool::Front<'a, send::Buffer<'d>, ()>,
        buffers: &mut outbound::BufferCache,
    ) -> pool::raw::Lane<'a, send::Buffer<'d>> {
        let value = ptr::from_mut(front.get_mut());
        let lane = front.forget();
        // SAFETY: this same exclusive Map/Lanes loan retains the allocation.
        // Forget changed only disjoint links and free counters. No admission,
        // observer or failure occurs before every original field is consumed.
        // The accumulated evidence is a subset of this admitted stream's owners.
        let (resident, segments) = unsafe {
            match &mut *value {
                send::Buffer::Inline(_) => (0, 1),
                send::Buffer::Copied(owner) => {
                    let resident = owner.resident();
                    if M::ENABLED {
                        self.owned(owner.as_slice().len(), resident);
                    }
                    buffers.recycle(ptr::read(owner).into_vec());
                    (resident, 1)
                }
                send::Buffer::Owned(owner) => {
                    let resident = owner.capacity();
                    if M::ENABLED {
                        self.owned(owner.len(), resident);
                    }
                    ptr::drop_in_place(owner);
                    (resident, 1)
                }
                send::Buffer::Allocated(owner) => {
                    let resident = owner.capacity();
                    if M::ENABLED {
                        self.owned(owner.len(), resident);
                    }
                    ptr::drop_in_place(owner);
                    (resident, 1)
                }
                send::Buffer::Complete(owner) => {
                    let resident = owner.resident();
                    if M::ENABLED {
                        self.owned(resident, resident);
                    }
                    ptr::drop_in_place(owner);
                    (resident, 1)
                }
                send::Buffer::Retained(source) => {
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
