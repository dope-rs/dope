pub mod common;

use common::{runtime::topology::PROFILE_CONFIG, scenario::app::Empty};
use dope_core::{
    executor::{Build as _, session::Session},
    io::Reclaimed,
};
use dope_runtime::shutdown;
use dope_test::{harness::scenario::TIMEOUT, reclaim::Events};

#[test]
fn delivers_readiness() {
    let (source, trigger) = shutdown::Pair::new().expect("shutdown pair").split();
    let mut observed = Events::default();
    source
        .try_run(PROFILE_CONFIG, (), (), &mut observed, |_, _, scope| {
            trigger.fire().expect("readiness shutdown");
            let result = Session::run_for(scope, Empty {}, TIMEOUT, |app| app.run(()).map(|_| ()));
            assert!(
                matches!(result, Ok(Ok(()))),
                "readiness drive and teardown: {result:?}"
            );
        })
        .as_ref()
        .map_err(|error| error.cause())
        .expect("executor completion");
    assert!(
        observed.0.len() <= 1,
        "one shutdown registration: {:?}",
        observed.0
    );
    assert!(
        observed
            .0
            .iter()
            .all(|event| matches!(event, Reclaimed::Shutdown))
    );
}

#[test]
fn reclaims_shutdown() {
    for signaled in [false, true] {
        let (source, trigger) = shutdown::Pair::new().expect("shutdown pair").split();
        let native = source.try_build(PROFILE_CONFIG);
        native
            .as_ref()
            .map_err(|error| error.kind())
            .expect("executor creation");
        let native = native.ok().expect("validated executor");
        if signaled {
            trigger.fire().expect("ready shutdown trigger");
        }
        let mut observed = Events::default();
        {
            let result = native.run((), (), |_, _, _| {}, &mut observed);
            assert!(
                observed.0.len() <= 1,
                "one shutdown registration: {:?}",
                observed.0
            );
            assert!(
                observed
                    .0
                    .iter()
                    .all(|event| matches!(event, Reclaimed::Shutdown))
            );
            result
                .as_ref()
                .map_err(|error| error.cause())
                .expect("executor completion");
        };
    }
}
