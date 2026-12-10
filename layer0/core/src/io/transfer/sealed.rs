use std::num::NonZero;

use o3::{
    base::num::bounded,
    buffer::{self, bytes},
};

use crate::io::transfer::{self, Len, View};

type Count = bounded::raw::U32<0, { transfer::MAX_BYTES as u32 }>;
type Positive = bounded::raw::NonZeroU32<1, { transfer::MAX_BYTES as u32 }>;

pub(super) fn chunk_prefix(
    chunk: buffer::raw::Chunk<'_, { transfer::MAX_BYTES }>,
) -> bytes::Prefix<'_, { transfer::MAX_BYTES }> {
    use bytes::bounded;
    // SAFETY: the immutable chunk preserves the transfer bound.
    unsafe { bounded::raw::Input::new(chunk.bytes()) }.into_prefix()
}

pub(super) const fn positive<const NONEMPTY: bool>(
    view: &View<'_, NONEMPTY>,
) -> Option<transfer::NonZero> {
    if !NONEMPTY {
        return None;
    }
    // SAFETY: the nonempty specialization is called only by the view created
    // from a bounded chunk.
    Some(transfer::NonZero::from_bound(unsafe {
        Positive::from_proven(NonZero::new_unchecked(view.len().0.get()))
    }))
}

pub(super) const fn widen(bytes: transfer::NonZero) -> Count {
    // SAFETY: every constructor retains the transfer or framed payload bound.
    unsafe { Count::from_proven(bytes.into_nonzero().get()) }
}

/// # Safety
/// The subtracted count fits within the original extent.
pub(super) const unsafe fn subtract(whole: Len, part: Len) -> Len {
    let left = unsafe { whole.into_raw().unchecked_sub(part.into_raw()) };
    // SAFETY: left is between zero and the original ABI-bounded extent.
    Len::from_bound(unsafe { Count::from_proven(left as u32) })
}
