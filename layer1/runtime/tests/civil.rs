use std::time::Duration;

use dope_core::driver::schedule::clock;
use dope_runtime::civil::{Error, Source as _};
use o3::base::time::{Offset, Shift, Unix};

pub mod common;
use common::civil::Source;

#[test]
fn anchor_projects_elapsed() {
    clock::Scope::run(|scope| {
        let origin = scope.now();
        let raw = origin.into_raw();
        let civil = Source(Unix::new(13), raw + Duration::from_nanos(3));
        let anchor = civil.anchor(&origin).expect("valid sample");
        assert_eq!(anchor.observe(&origin), Ok(Unix::new(10)));
        let later = origin.moment_at(raw + Duration::from_nanos(7));
        assert_eq!(anchor.observe(&later), Ok(Unix::new(17)));
        let observed = raw - Duration::from_nanos(1);
        assert_eq!(
            anchor.observe(&origin.moment_at(observed)),
            Err(Error::MonotonicRegression {
                origin: raw,
                observed
            })
        );

        let at = Unix::new(1);
        let duration = Duration::from_nanos(2);
        let source = Shift::Range(Offset { at, duration });
        let observed = raw - duration;
        let early = Error::MonotonicRegression {
            origin: raw,
            observed,
        };
        for (sample, error) in [(raw + duration, Error::Sub { source }), (observed, early)] {
            assert_eq!(Source(at, sample).anchor(&origin).err(), Some(error));
        }
    });
}
