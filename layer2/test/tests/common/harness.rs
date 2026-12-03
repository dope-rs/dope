use std::time;

use dope_core::{
    driver::settings,
    executor::{self, session::Session},
};
use dope_runtime::process;
use dope_test::{
    harness::{observe::Trace, scenario::TIMEOUT, server::Pair},
    reclaim::Events,
};

pub const STARTUP_TIMEOUT: time::Duration = time::Duration::from_millis(20);
pub const E2E_DEADLINE: time::Duration = time::Duration::from_secs(2);

#[derive(Debug)]
pub struct LateFailure;

pub fn harness(deadline: time::Duration) -> Pair {
    Pair::bind()
        .and_then(|harness| harness.timeouts(STARTUP_TIMEOUT, deadline))
        .expect("bounded harness")
}

pub fn serve(source: process::Shutdown<'_>) {
    let config = settings::Config::new(
        settings::QueueLayout::fixed::<256, 1024>(),
        settings::Schedule::DEFAULT,
        settings::FileSlots::fixed::<0, 16>(),
        settings::Datagram::fixed::<2, 8>().receive(),
        settings::Domain::ONE,
        settings::Progress::Prompt,
    );
    let generation = executor::Build::try_build(source, config)
        .ok()
        .expect("executor");
    let mut reports = Events::default();

    let result = generation.try_run(
        (),
        (),
        |_, _, core| {
            let trace = Trace::<_, 0>::new();
            let _request = Session::run_for(core, &trace, TIMEOUT, |app| app.run(()))
                .expect("application teardown")
                .expect("application drive");
            assert!(trace.values().expect("application observations").is_empty());
        },
        &mut reports,
    );
    let reports = reports.0;
    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );

    assert!(result.is_ok(), "server executor must finish");
}
