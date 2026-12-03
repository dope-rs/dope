use crate::driver::{
    self,
    schedule::{
        app,
        ready::{
            self,
            wake::{Drain, fanout::storage::Step},
        },
    },
};

pub(in crate::driver::schedule::ready::wake) fn one<'d>(
    driver: driver::Reference<'d>,
    work: app::Work<'_, 'd>,
    mut pending: impl FnMut() -> bool,
    mut next: impl FnMut() -> Option<Step<ready::Retained<'d>>>,
) -> Drain {
    loop {
        if !pending() {
            let _ = next();
            return Drain::Empty;
        }
        let Some(lease) = work.lease() else {
            work.defer();
            return Drain::Exhausted;
        };
        let Some(step) = next() else {
            return Drain::Empty;
        };
        let _permit = lease.commit();
        match step {
            Step::Idle => {}
            Step::Item(target) => {
                target.wake(driver);
                return Drain::Woke;
            }
        }
    }
}
