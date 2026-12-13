use dope_sys::{
    Timer as _,
    thread::{Thread, timer::Error},
};
use dope_test::harness::{Native as _, scenario::process::Child};
use dope_uring::Backend;
use o3::base::time::Positive;

#[test]
fn timer_eagain() {
    if !Child::try_run("system::quota::timer_eagain").expect("isolated process") {
        return;
    }
    Backend::try_exhaust(libc::RLIMIT_SIGPENDING as u8).expect("pending signal limit");
    let fault = <Backend as Thread>::Timer::try_new(Positive::from_secs::<3600>())
        .err()
        .expect("exhausted watchdog quota");
    assert!(matches!(fault, Error::Create(code) if code.code().get() == libc::EAGAIN));
}
