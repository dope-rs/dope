use dope_sys::{
    Timer as _,
    thread::{Thread, timer::Error},
};
use dope_uring::Backend;
use o3::base::time::Positive;

#[test]
fn rejects_exhaustion() {
    let limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: the initialized limit is borrowed only for this call in the single-test executable.
    assert_eq!(
        unsafe { libc::setrlimit(libc::RLIMIT_SIGPENDING, &limit) },
        0
    );
    let fault = <Backend as Thread>::Timer::try_new(Positive::from_secs::<3600>())
        .err()
        .expect("exhausted watchdog quota");
    assert!(matches!(fault, Error::Create(code) if code.code().get() == libc::EAGAIN));
}
