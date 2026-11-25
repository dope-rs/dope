use dope_test::scope::{Driver, Error, Run};
use engine::{
    core::{driver::settings, io::Reclaimed},
    manifold::timing::Throughput,
    runtime::executor::session,
};

pub fn run<R, Done>(
    run: impl for<'scope, 'life, 'd> FnOnce(session::Session<'scope, 'life, 'd, ()>) -> R,
    finish: impl for<'owner> FnOnce(Result<R, Error<'owner, R>>) -> Done,
) -> Done {
    Driver::new(settings::Config::for_profile::<Throughput>())
        .run((), Run::new(|_, session| run(session)), shutdown, finish)
}

pub fn shutdown(event: Reclaimed) {
    assert!(
        matches!(event, Reclaimed::Shutdown),
        "unexpected operation: {event:?}"
    );
}
