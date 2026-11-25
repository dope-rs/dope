use dope::{
    core::driver::life::{creation::Attempt},
    runtime::{
        executor::{drive, session::Completion},
        shutdown::Pair,
    },
};
use dope_test::harness::scenario;

use crate::common::runtime::profile::Tasks;
pub mod common;

use dope_fiber::{BlockOn, abi::Pending};

use crate::common::runtime::Empty;

#[test]
#[deny(unsafe_code)]
fn finishes_interrupted_app() {
    let mut finish = Completion::new();
    let mut create = Attempt::new();
    let pair = Pair::new().expect("shutdown pair creation");
    let (source, trigger) = pair.split();
    assert!(trigger.fire().is_ok(), "fire shutdown");
    let executor = dope::runtime::executor::Build::try_build(
        source,
        &mut create,
        dope::core::driver::settings::Config::for_profile::<Tasks>(),
    )
    .map_err(|error| format!("{:?}", error.kind()))
    .expect("shutdown test driver");
    let mut reports = Vec::new();

    {
        let mut teardown = dope::core::driver::life::domain::Teardown::default();
        let entered = dope::runtime::executor::enter(
            executor,
            &mut teardown,
            (),
            dope_test::scope::Run::new(|_, mut session| {
                let result = session
                    .with_quiesce(&mut finish, Empty, scenario::TIMEOUT, |mut app| {
                        app.block_on(Pending::<()>::default())
                    })
                    .expect("shutdown application teardown failed");
                let error = result.expect_err("pending app must be interrupted");
                assert!(matches!(error, drive::Error::Shutdown));
            }),
            |event| reports.push(event),
        );
        assert!(
            reports.is_empty(),
            "unexpected reclaimed operations: {reports:?}"
        );

        entered
            .as_ref()
            .map_err(|error| error.cause())
            .expect("shutdown driver domain");
    };
}
