use o3::depot;

mod bound;
mod changes;
mod id;
mod interest;
mod write;
pub(crate) use bound::Bound;
pub use changes::Changes;
pub use id::Id;
pub use interest::Interest;
pub use write::Write;

/// Owns a fully validated deletion plan and its exclusive changelist borrow.
pub trait Delete {
    fn commit(self);
}

#[must_use = "a successful readiness submission must commit its changelist"]
pub trait Tail: Batch {
    fn as_mut_slice(&mut self) -> &mut [Self::Event];
    fn commit(self);
}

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
