use dope_core::dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{Reclaimed, Report},
};
use dope_test::reclaim;

pub struct Canceled;

impl reclaim::Matches<crate::common::Reported> for Canceled {
    fn matches(&self, event: &crate::common::Reported) -> bool {
        matches!(event, Reclaimed::Recv { result: Err(error), flow: Flow::Last, .. } if *error == dope_core::Errno::CANCELED)
    }
}

pub struct Reported(pub bool);

impl Report for Reported {
    type Event = crate::common::Reported;

    fn report(&mut self, _: crate::common::Reported) {
        self.0 = true;
    }
}
