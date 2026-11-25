pub(crate) mod bounds;
pub(crate) mod geometry;
pub mod demand;
pub mod error;
pub mod exact;
pub mod limit;

pub use bounds::Bounds;
pub(crate) use bounds::Entries;
pub use demand::Capacity;
pub use geometry::{Geometry, Prefix};

use crate::network::connection::egress::metadata::pool::store::index::Index;

pub(crate) enum Slots<'d, Q: Geometry> {
    Empty(Q::Empty),
    First(Index<'d>, Q::First),
    Second(Index<'d>, Q::Second),
    Pair(Index<'d>, Index<'d>, Q::Pair),
}
