use dope::{
    core::{
        driver::settings::Config,
        executor::{drive, session::PROPAGATE, task::PollFn},
    },
    runtime::shutdown::Pair,
};
use dope_test::harness::Executor;
use dope_test::harness::scenario;
use std::{convert::Infallible, task::Poll};

use crate::common::runtime::profile::Tasks;
pub mod common;

#[test]
#[deny(unsafe_code)]
fn finishes_interrupted_app() {
    let pair = Pair::new().expect("shutdown pair creation");
    let (source, trigger) = pair.split();
    assert!(trigger.fire().is_ok(), "fire shutdown");
    Executor(source, Config::for_profile::<Tasks>())
        .try_clean(|core| {
            let result = PROPAGATE
                .run_for(core, (), scenario::TIMEOUT, |app| {
                    app.drive(PollFn::new(|_| Poll::<Infallible>::Pending))
                })
                .expect("shutdown application teardown failed");
            assert!(
                matches!(result, Err(drive::Error::Shutdown)),
                "pending app must be interrupted"
            );
        })
        .expect("shutdown driver domain");
}
