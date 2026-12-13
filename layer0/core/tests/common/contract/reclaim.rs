use dope_core::dope_sys::io::reactor::{complete::flags::Flow, event::Reclaimed};
use dope_core::io::event::net::accept::Failure;
use dope_test::reclaim::{self, Matches};

pub struct Canceled;

impl Canceled {
    pub fn check<const N: usize>(&self, reports: &reclaim::Reports<N>) {
        let valid = match reports.events() {
            Ok([]) => true,
            Ok([event]) => self.matches(event),
            _ => false,
        };
        assert!(valid, "unexpected reclamation: {reports:?}");
    }

    pub fn network(&self, events: &[crate::common::Reported]) {
        for event in events {
            assert!(
                self.matches(event)
                    || matches!(event,
                        Reclaimed::Accept {
                            result: Err(Failure::Syscall(error)), flow: Flow::Last, ..
                        } if *error == dope_core::Errno::CANCELED
                    )
            );
        }
    }
}

impl Matches<crate::common::Reported> for Canceled {
    fn matches(&self, event: &crate::common::Reported) -> bool {
        matches!(event, Reclaimed::Recv { result: Err(error), flow: Flow::Last, .. } if *error == dope_core::Errno::CANCELED)
    }
}
