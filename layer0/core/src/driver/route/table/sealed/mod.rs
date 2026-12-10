use crate::driver::route::{
    self,
    table::{self, entries::vacant},
};
use o3::depot::arena::slab::{entries::Exclusive, external::Occupied};
use o3::depot::{self, index::Initialized};
pub(super) mod slab;

pub(super) fn publish<'a, T, Tag: route::Tag>(
    proof: depot::raw::Proof<vacant::Entry<'a, T, Tag>, Initialized<T>>,
) -> Occupied<'a, T, route::Epoch, Tag, Exclusive<true>, { table::PARTITIONS }> {
    // SAFETY: the inner vacancy is the exact physical reservation that the proof initialized.
    unsafe { depot::raw::Proof::new(proof.into_inner().inner) }.into()
}
