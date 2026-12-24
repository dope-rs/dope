use crate::common;
use dope::wake;
use dope_manifold::desk::{self, disk};

pub(crate) struct User<'d> {
    pub(crate) wait: desk::Wait<'d, common::Pool>,
    pub(super) wake: wake::Wake<'d>,
}

impl<'d> User<'d> {
    pub(crate) fn done<'a>(
        &'a mut self,
        desk: &'a desk::Desk<'d, common::Pool>,
    ) -> (
        &'a Result<disk::Reply, common::Fault>,
        desk::Busy<'a, 'a, 'd, common::Pool>,
    ) {
        use dope_manifold::desk::Look;
        match self.wait.look(desk) {
            Look::Done(answer, busy) => Some((answer, busy)),
            _ => None,
        }
        .expect("expected reply")
    }
}
