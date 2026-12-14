use crate::table::{self, change};

/// The exact byte-count and completion types retained by the driver.
pub trait Context {
    type Slots: table::Slots;
    type Key: Copy + Eq + Into<usize> + Into<<Self::Slots as change::Slots>::Data>;
    type Hold;
}
