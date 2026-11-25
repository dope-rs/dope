use dope_core::driver::{
    route::KeyTag,
    settings,
    settings::{claim::Needs, errors},
};
use dope_manifold::timing;
use dope_test::{fibers, reclaim::Reports};

pub type Report = crate::common::contract::Report<error::Error, 16>;



impl Report {
    pub fn no_faults(&self) {
        let faults = self.faults.values().expect("fault observations");
        assert!(faults.is_empty(), "{faults:?}");
    }

    pub fn checked(&self, expected: (usize, usize)) {
        self.no_faults();
        assert_eq!(
            (self.sent.get(), self.cancelled.get()),
            (Some(expected.0), Some(expected.1))
        );
    }
}

pub fn assert_reclaimed<const R: usize>(reports: &Reports<R>) {
    assert!(
        matches!(reports.events(), Ok(events) if events.is_empty()),
        "unexpected reclaimed operations: {reports:?}"
    );
}

pub fn reached(wait: Result<fibers::Wait, fibers::Run>, audit: &Report) {
    audit.checked((0, 0));
    assert!(
        matches!(wait, Ok(fibers::Wait::Reached)),
        "progress: {wait:?}"
    );
}

pub mod backoff;
pub mod error;
pub mod kind;
pub mod probe;
pub mod send;
pub mod side;
pub mod switch;

pub trait Configure: settings::Resource {
    fn configured(&self) -> Result<settings::Config, errors::Claim>;
}
impl<T: settings::Resource> Configure for T {
    fn configured(&self) -> Result<settings::Config, errors::Claim> {
        Needs::from_tree(self)
            .and_then(|needs| needs.apply_to(settings::Config::for_profile::<timing::Balanced>()))
    }
}

pub mod connect;
pub mod finish;
