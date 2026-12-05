//! Fixed-capacity minimum heap with independently leased resident storage.

use o3::base::num::bounded;

pub use lease::Lease;
pub use min::{Min, vacancy::Vacancy};
pub use minimum::Minimum;

pub mod raw;

mod lease;
mod min;
mod minimum;

const FREE: u32 = u32::MAX;
const IDLE: u32 = u32::MAX - 1;
const FIRED: u32 = u32::MAX - 2;

type Slot = bounded::raw::U32<0, { u32::MAX - 1 }>;

/// Scheduling state of a leased slot.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum State<P> {
    Idle,
    Armed(P),
    Fired,
}
