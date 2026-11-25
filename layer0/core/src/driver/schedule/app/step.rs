use std::mem;

use crate::driver::schedule::app;

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub enum Flow {
    Batch,
    Yield,
}

#[must_use = "delegated admission receipts must be settled"]
pub struct Receipt<'turn, 'd> {
    permit: app::Permit<'turn, 'd>,
}

impl<'turn, 'd> Receipt<'turn, 'd> {
    pub const fn direct(permit: app::Permit<'turn, 'd>) -> Self {
        Self { permit }
    }

    pub fn settle(self, flow: Flow) -> Flow {
        let _permit = self.permit;
        flow
    }
}

const _: () = {
    assert!(mem::size_of::<Flow>() == 1);
    assert!(mem::size_of::<Receipt<'static, 'static>>() == 0);
};
