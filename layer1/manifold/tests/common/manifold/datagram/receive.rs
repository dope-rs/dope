use dope_core::driver::route::{Identity, Materialize, table};
use dope_core::{
    dope_sys::io::reactor::{
        complete::flags::Flow,
        event::{Reclaimed, kind},
    },
    driver::route::kind::Kind,
};
use dope_test::reclaim::Matches;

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
