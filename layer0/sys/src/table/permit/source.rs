use o3::{base::num::Step, depot};

use crate::table::permit;

/// Native selection of storage for the caller's slot and its generation.
pub trait Source {
    type Queue<G: Step, I: depot::raw::Compact>: permit::Queue<Generation = G, Index = I>;
}
