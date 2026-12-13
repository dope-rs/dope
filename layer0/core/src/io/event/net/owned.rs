use crate::{Errno, driver::retained::flight, io::transfer::Len};

pub struct Owned<'d> {
    pub(crate) completion: flight::Terminal<'d>,
    pub(crate) result: Result<Len, Errno>,
}

impl<'d> Owned<'d> {
    pub(crate) fn new(done: flight::Terminal<'d>, result: Result<Len, Errno>) -> Self {
        Self {
            completion: done,
            result,
        }
    }

    pub const fn outcome(&self) -> Result<Len, Errno> {
        self.result
    }
}
