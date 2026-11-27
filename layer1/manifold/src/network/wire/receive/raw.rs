use std::num;

use o3::buffer;
use o3::buffer::bytes;
use receive::mode;

use crate::network::wire::{
    self,
    receive::{self, batch, batch::Capacity},
};

/// Bounded receive batch with producer floor `MIN_CAPACITY`.
/// # Safety
/// `MIN_CAPACITY <= MAX_ITEMS <= 32` must hold for the declared item limits.
/// Exact `len <= MAX_ITEMS` changes only through `next`, consuming one item or returning `None` at zero.
/// `is_empty` agrees with `len == 0`.
pub unsafe trait Batch<'input> {
    type Item: bytes::TryRetain + 'input;

    /// Absolute maximum number of items returned by one receive call.
    const MAX_ITEMS: num::NonZero<usize> = num::NonZero::<usize>::MIN;

    /// Smallest per-call capacity under which the producer can consume valid input.
    const MIN_CAPACITY: num::NonZero<usize> = Self::MAX_ITEMS;

    fn len(&self) -> usize;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn next(&mut self) -> Option<Self::Item>;
}

/// # Safety
/// Own all counted output until returning; its length must fit this exact
/// capacity, using its value or the policy's statically guaranteed minimum.
pub unsafe trait Producer<'input, W: wire::Spec + 'input> {
    fn produce(
        self,
        capacity: &Capacity<'_, W>,
    ) -> <W::Receive as receive::Policy<W>>::Batch<'input>;
}

// SAFETY: the option discriminant is the exact remaining-item count;
// taking it consumes the sole item and leaves an empty batch.
unsafe impl<'input, T: bytes::TryRetain + 'input> receive::raw::Batch<'input> for batch::One<T> {
    type Item = T;

    fn len(&self) -> usize {
        usize::from(self.item.is_some())
    }

    fn next(&mut self) -> Option<Self::Item> {
        self.item.take()
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'w, C: mode::Credit> buffer::Cursor
    for receive::Chunk<'w, 'd, W, C>
where
    <W::Receive as receive::Policy<W>>::Cursor<'w, 'd>: buffer::Cursor,
{
    fn select<'input>(view: buffer::View<'input, Self>) -> Self::View<'input> {
        let (owner, bytes) = view.into_parts();
        // SAFETY: Chunk exposes exactly its retained inner cursor's unchanged bytes.
        <<W::Receive as receive::Policy<W>>::Cursor<'w, 'd> as buffer::Cursor>::select(unsafe {
            buffer::View::from_parts(&owner.inner.0, bytes)
        })
    }

    fn try_get<'input>(
        &'input self,
        range: std::ops::Range<usize>,
    ) -> Result<Self::View<'input>, buffer::storage::range::Error> {
        self.inner.0.try_get(range)
    }
}

// SAFETY: the inner cursor retains the same exclusive source and admitted prefix.
unsafe impl<'w, 'd: 'w, W: wire::Spec + 'w, C: mode::Credit> buffer::raw::Consume
    for receive::Chunk<'w, 'd, W, C>
where
    <W::Receive as receive::Policy<W>>::Cursor<'w, 'd>: buffer::Cursor + buffer::raw::Consume,
{
    fn consume<const MAX: u32>(prefix: buffer::raw::Consumed<'_, Self, MAX>) {
        let (chunk, end) = prefix.into_parts();
        // SAFETY: this projects the original owner's unchanged prefix to its inner field.
        <<W::Receive as receive::Policy<W>>::Cursor<'w, 'd> as buffer::raw::Consume>::consume(
            unsafe { buffer::raw::Consumed::from_parts(&mut chunk.inner.0, end) },
        );
    }
}
