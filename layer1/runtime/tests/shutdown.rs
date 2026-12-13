pub mod common;

use common::{runtime::topology::PROFILE_CONFIG, scenario::app::Empty};
use dope_core::{
    driver::life::domain::Place,
    executor::{Build as _, session::PROPAGATE},
};
use dope_runtime::shutdown;
use dope_test::{harness::scenario::TIMEOUT, reclaim::Events};

#[test]
fn reclaims_shutdown() {
    for (signaled, drive) in [(false, false), (true, false), (false, true)] {
        let (source, trigger) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut place = Place::default();
        let native = source
            .try_build(PROFILE_CONFIG, &mut place)
            .unwrap_or_else(|error| panic!("{:?}", error.kind()));
        let mut pending = Some(trigger);
        if signaled {
            pending
                .take()
                .expect("trigger")
                .fire()
                .expect("ready shutdown trigger");
        }
        let mut observed = Events::default();
        native
            .run(
                (),
                (),
                |_, _, scope, _: &mut (), _| {
                    if drive {
                        pending
                            .take()
                            .expect("trigger")
                            .fire()
                            .expect("readiness shutdown");
                        PROPAGATE
                            .run(scope, Empty {}, TIMEOUT, |app| app.run(()).map(|_| ()))
                            .expect("teardown")
                            .expect("readiness drive");
                    }
                },
                &mut observed,
            )
            .unwrap_or_else(|error| panic!("{:?}", error.cause()));
        observed.assert_stop();
    }
}
