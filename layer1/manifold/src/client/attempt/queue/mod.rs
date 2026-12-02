pub mod storage;

use o3::depot::{self, index::Initialized};

use crate::client::attempt;

type Held<'a, 'd, T, ID> = depot::raw::Proof<
    (&'a storage::Table<'d, T, ID>, attempt::Id<'d, ID>),
    Initialized<entry::Pending>,
>;

mod entry;
mod lease;
pub mod mailbox;

pub use lease::Lease;
