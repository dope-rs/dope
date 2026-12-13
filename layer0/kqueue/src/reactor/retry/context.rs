use crate::table::{self, change};
use dope_sys::{Errno, memory::buffer};

/// The exact byte-count and completion types retained by the driver.
pub trait Context {
    type Slots: table::Slots;
    type Key: Copy + Eq + Into<usize> + Into<<Self::Slots as change::Slots>::Data>;
    type Operation: Copy;
    type Hold;
    type Extent: buffer::Extent;
    type Outcome;
    type Unit;

    const SEND: Self::Operation;
    const CONNECT: Self::Operation;

    fn sent(result: Result<<Self::Extent as buffer::Extent>::Length, Errno>) -> Self::Outcome;
    fn connected(result: Result<(), Errno>) -> Self::Unit;
}
