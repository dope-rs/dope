use dope::core::io::Reclaimed;

mod empty;
pub use empty::Empty;
pub mod profile;

pub fn check_scope(result: Result<(), dope_test::scope::Error<'_, ()>>) {
    result
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver lifecycle");
}

pub fn check_reports(reports: &[Reclaimed]) {
    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

pub fn check_reclaimed(reports: &[Reclaimed]) {
    assert!(
        matches!(reports, [] | [Reclaimed::Shutdown]),
        "unexpected reclaimed operations: {reports:?}"
    );
}

pub fn terminate() {
    // SAFETY: this single-threaded executable owns its SIGTERM receiver.
    assert_eq!(unsafe { libc::kill(libc::getpid(), libc::SIGTERM) }, 0);
}
