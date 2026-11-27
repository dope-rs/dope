pub mod common;

use common::{scenario::app::Empty, shutdown::try_create};
use dope_core::driver::life::creation;
use dope_core::executor::session::Completion;
use dope_runtime::shutdown;
use dope_test::harness::scenario::TIMEOUT;

#[test]
fn delivers_readiness() {
    let mut create = creation::Attempt::new();
    let executor = try_create(&mut create, shutdown::Pair::new().expect("shutdown pair"));
    executor
        .as_ref()
        .map_err(|error| error.kind())
        .expect("executor creation");
    let (executor, trigger) = executor.ok().expect("validated executor");
    {
        let mut observed = Vec::new();
        {
            let generation = executor;
            let mut teardown = dope_core::driver::life::domain::Teardown::default();
            let result = dope_core::executor::enter(
                generation,
                &mut teardown,
                (),
                dope_test::scope::Run::new(|_, mut scope| {
                    let mut finish = Completion::new();
                    trigger.fire().expect("readiness shutdown");
                    let result = scope
                        .with_quiesce(&mut finish, Empty {}, TIMEOUT, |app| app.run().map(|_| ()));
                    assert!(
                        matches!(result, Ok(Ok(()))),
                        "readiness drive and teardown: {result:?}"
                    );
                }),
                |event| observed.push(event),
            );
            result
                .as_ref()
                .map_err(|error| error.cause())
                .expect("executor completion");
            assert!(
                observed.len() <= 1,
                "one shutdown registration: {observed:?}"
            );
            assert!(
                observed
                    .iter()
                    .all(|event| matches!(event, dope_core::io::Reclaimed::Shutdown))
            );
        };
    }
}

#[test]
fn reclaims_shutdown() {
    for signaled in [false, true] {
        let mut create = creation::Attempt::new();
        let executor = try_create(&mut create, shutdown::Pair::new().expect("shutdown pair"));
        executor
            .as_ref()
            .map_err(|error| error.kind())
            .expect("executor creation");
        let (executor, trigger) = executor.ok().expect("validated executor");
        if signaled {
            trigger.fire().expect("ready shutdown trigger");
        }
        let mut observed = Vec::new();
        {
            let generation = executor;
            let mut teardown = dope_core::driver::life::domain::Teardown::default();
            let result = dope_core::executor::enter(
                generation,
                &mut teardown,
                (),
                dope_test::scope::Run::new(|_, _| {}),
                |event| observed.push(event),
            );
            assert!(
                observed.len() <= 1,
                "one shutdown registration: {observed:?}"
            );
            assert!(
                observed
                    .iter()
                    .all(|event| matches!(event, dope_core::io::Reclaimed::Shutdown))
            );
            result
                .as_ref()
                .map_err(|error| error.cause())
                .expect("executor completion");
        };
    }
}
