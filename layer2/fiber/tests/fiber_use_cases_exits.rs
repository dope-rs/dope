use dope::{
    core::{
        driver::settings::Config,
        executor::{drive, session::Session, task::PollFn},
    },
    runtime::shutdown::Pair,
};
use dope_test::harness::Executor;
use dope_test::{harness::scenario, reclaim::Events};
use std::{convert::Infallible, task::Poll};

use crate::common::runtime::profile::Tasks;
pub mod common;

#[test]
#[deny(unsafe_code)]
fn finishes_interrupted_app() {
    let pair = Pair::new().expect("shutdown pair creation");
    let (source, trigger) = pair.split();
    assert!(trigger.fire().is_ok(), "fire shutdown");
    let mut reports = Events::default();
    Executor(source, Config::for_profile::<Tasks>()).run(
        &mut reports,
        |core| {
            let result = Session::run_for(core, (), scenario::TIMEOUT, |app| {
                app.drive(PollFn::new(|_| Poll::<Infallible>::Pending))
            })
            .expect("shutdown application teardown failed");
            assert!(
                matches!(result, Err(drive::Error::Shutdown)),
                "pending app must be interrupted"
            );
        },
        |native| native.expect("shutdown driver domain"),
    );
    reports.assert_empty();
}
