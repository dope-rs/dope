//! Shared execution support for tests of dope-core and higher layers.

use dope_core::driver::{life, settings, storage};

pub mod alloc;
pub mod fibers;
pub mod harness;
pub mod quic;
pub mod reclaim;

pub fn run<F>(config: settings::Config, body: F)
where
    F: for<'env, 'life, 'p, 'd> FnOnce(
        (),
        storage::Loan<'life, 'p, 'd, ()>,
        &mut life::Core<'env, 'd, (), reclaim::Events>,
    ),
{
    let mut reports = reclaim::Events(Vec::new());
    run_with(config, (), (), &mut reports, body);
    let reports = reports.0;
    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

pub fn run_with<'env, S, I, F, Report, R>(
    config: settings::Config,
    plan: S,
    input: I,
    reports: &'env mut Report,
    body: F,
) -> R
where
    S: storage::Build + 'env,
    S::Error: std::fmt::Debug,
    I: 'env,
    Report: dope_core::io::Report,
    F: 'env
        + for<'life, 'p, 'd> FnOnce(
            I,
            storage::Loan<'life, 'p, 'd, S>,
            &mut life::Core<'env, 'd, (), Report>,
        ) -> R,
{
    match life::creation::try_run(config, plan, input, body, reports) {
        Ok(output) => output,
        Err(error) => Result::<R, _>::Err(error.cause()).expect("driver lifecycle"),
    }
}
