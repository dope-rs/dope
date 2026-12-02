mod plane;
mod pool;
pub mod queue;
pub mod ready;
pub mod result;
pub mod selected;

pub use pool::{Admission, Entry, Storage};

pub type Id<'s, 'd, D> = crate::executor::task::storage::fixed::Id<
    's,
    'd,
    D,
    o3::depot::arena::slab::external::Key<o3::base::num::Epoch>,
>;

impl<'s, 'd, D> Id<'s, 'd, D> {
    pub fn position(&self) -> ready::Global {
        ready::Global::from_slot(self.key.index())
    }
}
