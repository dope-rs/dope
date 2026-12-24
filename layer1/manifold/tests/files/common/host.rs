use crate::common;
use dope_manifold::{desk, worker};

pub(crate) struct Host<'d> {
    pub(crate) desk: desk::Desk<'d, common::Pool>,
}

impl worker::Host for Host<'_> {
    type Log = ();
}

impl<'d> desk::Lend<'d, common::Pool> for Host<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, common::Pool> {
        &mut self.desk
    }
}
