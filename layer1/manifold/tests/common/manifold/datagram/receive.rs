use dope_core::driver::route::{self, Identity, Materialize, indices::SlotIndex, table};
use dope_core::{
    dope_sys::io::reactor::{
        complete::flags::Flow,
        event::{Reclaimed, kind},
    },
    driver::route::kind::{Any, Kind},
};
use dope_manifold::network::datagram::socket;
use dope_test::reclaim::{Matches, Reports};
use o3::base::num::Epoch;
use std::{ops::ControlFlow, pin::Pin};

pub(super) fn activate<'d, ID: Identity>(
    receive: Pin<&mut socket::Receive<'d, ID>>,
    target: route::Erased<'d, Any>,
) -> ControlFlow<()> {
    if target.route() != ID::ROUTE {
        return ControlFlow::Continue(());
    }
    receive.resume();
    ControlFlow::Break(())
}

pub struct Receive<ID: Identity>(pub(crate) table::Parts<<ID as Materialize<kind::Recv>>::With>);

impl<ID: Identity> Matches<crate::common::Reported> for Receive<ID> {
    fn matches(&self, event: &crate::common::Reported) -> bool {
        matches!(event, Reclaimed::RecvRoute { target, result, flow }
            if target.route() == ID::ID.into()
            && target.kind() == Ok(Kind::Recv)
            && target.slot() == self.0.slot()
            && target.epoch() == self.0.epoch()
            && *result == Err(dope_core::Errno::CANCELED)
            && matches!(flow, Flow::Last))
    }
}

impl<ID: Identity> Receive<ID> {
    #[track_caller]
    pub fn expect_one<const ROUTES: usize>(reports: &Reports<ROUTES>) {
        let expected = Self(table::Parts::new(SlotIndex::ZERO, Epoch::INITIAL));
        assert!(
            matches!(reports.matches_one(&expected), Ok(true)),
            "{reports:?}"
        );
    }
}
