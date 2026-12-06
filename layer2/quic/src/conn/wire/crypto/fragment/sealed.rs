use std::borrow::Borrow;

use o3::alloc::tail;

use crate::conn::wire::crypto::fragment::{Fragment, Index, Slots, Span};

pub(super) fn active<S: Borrow<Slots>>(index: &Index<S>) -> &[Span] {
    // SAFETY: applying an insertion writes the union before publishing its count.
    // Removing or resetting only shortens the prefix, and shadow copies that exact prefix.
    unsafe { index.count.prefix(index.slots.borrow()).assume_init_ref() }
}

pub(super) fn front(fragment: &Fragment) -> Option<&[u8]> {
    let view = tail::raw::View::new(&fragment.workspace);
    let first = active(view.header()).first()?;
    let bytes = view.as_slice().get(first.range())?;
    // SAFETY: only the live index selects this range. Fragment::apply writes its
    // uncovered bytes before merging with previously initialized ranges.
    Some(unsafe { bytes.assume_init_ref() })
}
