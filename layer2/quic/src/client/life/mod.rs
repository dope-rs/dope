mod attempt;
mod table;
pub(super) mod topology;

pub(in crate::client) use attempt::Attempt;
pub(in crate::client) use table::Admission;
pub use table::Table;
