use crate::wire::Id;
use o3::depot::index::set;

type Removed<'s> = set::Entry<&'s set::State<Id, u16, 2, set::Disjoint>, Id, u16, 2, set::Id<2>>;

mod cookies;
mod lease;
mod table;

pub(in crate::storage::queries) use cookies::Cookie;
pub(crate) use lease::Commit;
pub(in crate::storage::queries) use lease::{Lease, Occupied};
pub(crate) use table::Epoch;
pub(in crate::storage::queries) use table::{Queue, Table};
