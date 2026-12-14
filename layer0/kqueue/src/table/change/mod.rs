use o3::depot;

mod bound;
pub(crate) use bound::Bound;
pub trait Slots {
    type Index: depot::raw::Compact + Eq;
    type Physical: Copy + Eq + Into<Self::Index>;
    type Capacity: depot::raw::Compact;
    type Data: Copy + Into<usize>;

    const MAX: usize = <Self::Capacity as depot::raw::Compact>::MAX as usize;
}

pub trait Batch: Bound {
    type Event;

    const MAX: usize;

    fn as_slice(&self) -> &[Self::Event];
}

impl<T, const N: usize> Batch for [T; N] {
    type Event = T;

    const MAX: usize = N;

    fn as_slice(&self) -> &[T] {
        self
    }
}
