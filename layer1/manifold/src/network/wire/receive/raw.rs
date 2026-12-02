use o3::buffer::write::consume;
use std::{mem::MaybeUninit, num};

use o3::buffer::{self, hold, resident, storage};
use receive::mode;

use crate::network::wire::{self, receive};

/// # Safety
/// Len is exact, at most MAX_ITEMS, and decreases only through next.
/// MAX_ITEMS is fixed for the type and at most 32.
pub unsafe trait Batch: ExactSizeIterator {
    const MAX_ITEMS: num::NonZero<usize> = num::NonZero::<usize>::MIN;
}

// SAFETY: the option iterator contains at most one item and consumes it once.
unsafe impl<T> Batch for std::option::IntoIter<T> {}

impl<'w, 'd: 'w, W: wire::Spec + 'w, C: mode::Credit> buffer::Residency
    for receive::Chunk<'w, 'd, W, C>
{
    fn resident(&self) -> usize {
        buffer::Residency::resident(&self.inner.0)
    }
}

// SAFETY: the view borrows the unchanged range of this chunk's original cursor.
unsafe impl<'w, 'd: 'w, W: wire::Spec + 'w, C: mode::Credit> hold::raw::Retain<'d>
    for receive::Chunk<'w, 'd, W, C>
{
    fn try_copy<T: From<storage::Owned<resident::Budget<'d>>>>(
        view: buffer::View<'_, Self>,
        budget: &resident::Budget<'d>,
        place: &mut MaybeUninit<T>,
    ) -> Result<(), hold::Error> {
        let chunk = view.source();
        // SAFETY: the inner cursor exposes this view's unchanged range.
        let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, &chunk.inner.0) };
        <<W::Receive as receive::Policy<W>>::Cursor<'w, 'd> as hold::raw::Retain<'d>>::try_copy(
            view, budget, place,
        )
    }

    fn try_retain<T: From<storage::Shared<hold::Owner<'d>>> + From<storage::Owned<resident::Budget<'d>>>>(
        view: buffer::View<'_, Self>,
        budget: &resident::Budget<'d>,
        place: &mut MaybeUninit<T>,
    ) -> Result<(), hold::Error> {
        let chunk = view.source();
        // SAFETY: the inner cursor exposes this view's unchanged range.
        let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, &chunk.inner.0) };
        <<W::Receive as receive::Policy<W>>::Cursor<'w, 'd> as hold::raw::Retain<'d>>::try_retain(
            view, budget, place,
        )
    }

    fn try_share<T: From<storage::Shared<hold::Owner<'d>>>>(
        view: buffer::View<'_, Self>,
        budget: &resident::Budget<'d>,
        limit: usize,
        place: &mut MaybeUninit<T>,
    ) -> Result<bool, hold::Error> {
        let chunk = view.source();
        // SAFETY: the inner cursor exposes this view's unchanged range.
        let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, &chunk.inner.0) };
        <<W::Receive as receive::Policy<W>>::Cursor<'w, 'd> as hold::raw::Retain<'d>>::try_share(
            view, budget, limit, place,
        )
    }
}

// SAFETY: the inner cursor retains the same exclusive source and admitted prefix.
unsafe impl<'w, 'd: 'w, W: wire::Spec + 'w, C: mode::Credit> buffer::raw::Consume
    for receive::Chunk<'w, 'd, W, C>
{
    fn consume<const MAX: u32>(prefix: buffer::raw::Input<&mut Self, consume::scope::Prefix<MAX>>) {
        let (chunk, end) = prefix.into_parts();
        // SAFETY: this projects the original owner's unchanged prefix to its inner field.
        <<W::Receive as receive::Policy<W>>::Cursor<'w, 'd> as buffer::raw::Consume>::consume(
            unsafe { buffer::raw::Input::from_parts(&mut chunk.inner.0, end) },
        );
    }
}
