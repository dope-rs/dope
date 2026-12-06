pub mod storage;

use o3::depot::{self, index::Initialized};

use crate::client::attempt::{
    self,
    queue::storage::sealed::{Pending, Table},
};

type Held<'a, 'd, T, ID> =
    depot::raw::Proof<(&'a Table<'d, T, ID>, attempt::Id<'d, ID>), Initialized<Pending>>;

mod lease;
pub mod mailbox;

pub use lease::Lease;
