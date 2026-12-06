pub mod common;

use common::{runtime::topology::PROFILE_CONFIG, scenario::app::Empty};
use dope_core::{
    driver::life::domain::Place,
    executor::{Build as _, session::PROPAGATE},
};
use dope_runtime::shutdown;
use dope_test::{harness::scenario::TIMEOUT, reclaim::Events};

#[test]
fn delivers_readiness() {
    let (source, trigger) = shutdown::Pair::new().expect("shutdown pair").split();
    let mut observed = Events::default();
    source.run(
        PROFILE_CONFIG,
        (),
        (),
        &mut observed,
        |_, _, scope| {
            trigger.fire().expect("readiness shutdown");
            let result = PROPAGATE.run_for(scope, Empty {}, TIMEOUT, |app| app.run(()).map(|_| ()));
            assert!(
                matches!(result, Ok(Ok(()))),
                "readiness drive and teardown: {result:?}"
            );
        },
        |result| result.expect("executor completion"),
    );
    observed.assert_stop();
}

#[test]
fn reclaims_shutdown() {
    for signaled in [false, true] {
        let (source, trigger) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut place = Place::default();
        let native = source
            .try_build(PROFILE_CONFIG, &mut place)
            .map_err(|error| format!("{:?}", error.kind()))
            .expect("executor creation");
        if signaled {
            trigger.fire().expect("ready shutdown trigger");
        }
        let mut observed = Events::default();
        native
            .run((), (), |_, _, _| {}, &mut observed)
            .as_ref()
            .map_err(|error| error.cause())
            .expect("executor completion");
        observed.assert_stop();
    }
}
