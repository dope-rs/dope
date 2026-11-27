use std::{ time};

use dope_core::driver::{
    life::{creation::Attempt, domain},
    settings,
};
use dope_core::executor::{self, session::Completion};
use dope_runtime::process;
use dope_test::{harness::{observe::Trace, scenario::TIMEOUT, server::Pair}, scope::Run};

pub const STARTUP_TIMEOUT: time::Duration = time::Duration::from_millis(20);
pub const E2E_DEADLINE: time::Duration = time::Duration::from_secs(2);

#[derive(Debug)]
pub struct LateFailure;

pub fn with_harness(deadline: time::Duration, run: impl FnOnce(Pair)) {
    let harness = Pair::bind().and_then(|harness| harness.timeouts(STARTUP_TIMEOUT, deadline));
    let harness = (harness).expect("bounded harness");
    run(harness);
}

pub fn serve(source: process::Shutdown<'_>) {
    let mut finish = Completion::new();
    let config = settings::Config::new(
        settings::QueueLayout::fixed::<256, 1024>(),
        settings::Schedule::DEFAULT,
        settings::FileSlots::fixed::<0, 16>(),
        settings::Datagram::fixed::<2, 8>().receive(),
        settings::Domain::ONE,
        settings::Progress::Prompt,
    );
    let mut create = Attempt::new();
    let generation = executor::Build::try_build(source, &mut create, config)
        .ok()
        .expect("executor");
    let mut reports = Vec::new();

    let mut teardown = domain::Teardown::default();
    let result = executor::enter(
        generation,
        &mut teardown,
        (),
        Run::new(|_, mut session| {
            let trace = Trace::<_, 0>::new();
            let _request = session
                .with_quiesce(&mut finish, &trace, TIMEOUT, |app| app.run())
                .expect("application teardown")
                .expect("application drive");
            assert!(trace.values().expect("application observations").is_empty());
        }),
        |event| reports.push(event),
    );
    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );

    assert!(result.is_ok(), "server executor must finish");
}

