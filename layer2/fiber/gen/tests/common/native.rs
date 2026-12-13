use engine::core::dope_sys::io::reactor::event::{self, Reclaimed};
use engine::{core::driver::settings, manifold::timing::Throughput};

pub const CONFIG: settings::Config = settings::Config::for_profile::<Throughput>();

pub struct Report;

impl event::Report for Report {
    type Event = crate::common::Reported;

    fn report(&mut self, event: Self::Event) {
        assert!(
            matches!(event, Reclaimed::Shutdown),
            "unexpected operation: {event:?}"
        );
    }
}
