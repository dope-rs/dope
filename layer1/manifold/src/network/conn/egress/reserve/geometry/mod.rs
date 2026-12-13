use o3::buffer::resident::bound;

pub(super) mod sealed;

pub trait Geometry<const BYTES: usize>: sealed::Slots {
    type Limit<B: bound::Bound>: bound::Bound;
}
