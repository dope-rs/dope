use o3::depot::arena::slab;

pub(super) type Inner<T, D, S> = slab::Pinned<T, D, { u32::MAX }, false, 1, S>;
pub(super) type Anchor<'a, T, D, S> = slab::Anchor<'a, T, D, { u32::MAX }, false, 1, S>;
