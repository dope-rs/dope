use dope::core::io::Reclaimed;

mod empty;
pub use empty::Empty;
pub mod profile;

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

pub struct TimerChild;

impl<'d> dope::core::executor::task::Fiber<'d> for TimerChild {
    type Output = u8;

    fn poll(_: dope::core::executor::task::context::PollCall<'_, '_, 'd, Self>) -> std::task::Poll<u8> {
        std::task::Poll::Pending
    }
}
