use dope_sys::engine;

use crate::{
    RemoveSlot,
    driver::result::{IoOperation, Kernel},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Removal {
    operation: IoOperation,
    slot: RemoveSlot,
    cause: Kernel,
}

impl<S> From<((IoOperation, Kernel), S)> for Removal
where
    crate::Backend: engine::Removal<Slot = S>,
{
    fn from(((op, cause), slot): ((IoOperation, Kernel), S)) -> Self {
        Self {
            operation: op,
            slot,
            cause,
        }
    }
}
