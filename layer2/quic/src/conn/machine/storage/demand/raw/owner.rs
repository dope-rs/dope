use crate::conn::machine::storage::demand;
use o3::depot;
use o3::depot::index::Initialized;
use o3::depot::queue::links;

/// # Safety
/// Own one resident vacancy; context must exclude backing and vacancy mutation.
/// The value constructed for the reserved index must prove `Plane`.
/// `finish` retains the original table and lifetime.
pub(in crate::conn) unsafe trait Owner<const MAX: u32 = { u32::MAX }>:
    Sized
{
    type Value: From<(links::Index, Self::Context)>;
    type Tag;
    type Plane;
    type Output;
    type Context;

    fn parts(
        &mut self,
    ) -> (
        &mut demand::Table<Self::Value, Self::Tag, MAX>,
        Self::Context,
    );

    fn finish(self) -> Self::Output;

    /// Initializes the admitted slot without checking capacity again.
    fn insert(mut self) -> depot::raw::Proof<(Self::Output, links::Index), Initialized<Self::Plane>> {
        let (table, context) = self.parts();
        // SAFETY: self owns one vacancy in this exact table.
        let lease = unsafe { table.core.reserve() };
        let index = lease.insert(context);
        // SAFETY: this owner retains the table containing its initialized value.
        unsafe { depot::raw::Proof::new((self.finish(), index)) }
    }
}
