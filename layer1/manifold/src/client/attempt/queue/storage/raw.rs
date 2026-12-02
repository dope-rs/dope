use dope_core::driver::route::Identity;
use o3::depot::{
    self,
    arena::slab,
    index,
    queue::{links, tagged},
};

use crate::client::attempt::queue::storage::{Resident, Table};

/// # Safety
/// The caller retains this table's initialized, unborrowed slot at index.
pub(in crate::client::attempt::queue) unsafe fn admit<
    'a,
    'd,
    T: dope_net::Transport,
    ID: Identity,
>(
    table: &'a Table<'d, T, ID>,
    index: links::Index,
) -> Resident<'a, 'd, T, ID> {
    // SAFETY: the retained proof admits the original resident without a second busy probe.
    let live = unsafe { depot::raw::Proof::<_, index::Unborrowed<()>>::new((&table.nodes, index)) };
    slab::Cell::from_live(live)
}

// SAFETY: construction validates the immutable slab extent and its two private heads.
unsafe impl<'d, T: dope_net::Transport, ID: Identity> depot::raw::TagStore for Table<'d, T, ID> {
    type Head = links::raw::Chain;
    type Heads = [links::raw::Chain; 2];
    fn heads(&self) -> &Self::Heads {
        &self.heads
    }
    unsafe fn hook(&self, index: links::Index) -> &tagged::raw::Hook {
        // SAFETY: the private link retains initialization; hook is disjoint from payload access.
        unsafe {
            let node = slab::Cell::value_ptr(depot::raw::Proof::<_, index::Initialized<()>>::new(
                (&self.nodes, index),
            ));
            &(*node).hook
        }
    }
}
