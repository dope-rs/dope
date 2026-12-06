use std::mem::MaybeUninit;

use dope_sys::thread::{Thread, signal::raw::Receiver as _};
use dope_uring::Backend;
use o3::mem::slot::raw::Vacant;

#[test]
fn restores_mask() {
    let high = libc::SIGRTMAX();
    let mut extra = MaybeUninit::<libc::sigset_t>::uninit();
    let mut before = MaybeUninit::<libc::sigset_t>::uninit();
    // SAFETY: all outputs have native extent; high is a valid signal.
    unsafe {
        assert_eq!(libc::sigemptyset(extra.as_mut_ptr()), 0);
        assert_eq!(libc::sigaddset(extra.as_mut_ptr(), high), 0);
        assert_eq!(
            libc::pthread_sigmask(libc::SIG_BLOCK, extra.as_ptr(), before.as_mut_ptr()),
            0
        );
    }
    let mut storage = MaybeUninit::uninit();
    let vacant = Vacant::new(&mut storage);
    // SAFETY: this executable has one SIGTERM policy owner, sends no signals,
    // and starts no workers inheriting the acquired policy.
    let receiver =
        unsafe { <Backend as Thread>::Receiver::try_new(vacant) }.expect("signal receiver");
    let mut blocked = MaybeUninit::<libc::sigset_t>::uninit();
    // SAFETY: removing high changes only this thread's mask. The receiver
    // must restore it even though high is outside its termination signals.
    assert_eq!(
        unsafe { libc::pthread_sigmask(libc::SIG_UNBLOCK, extra.as_ptr(), blocked.as_mut_ptr()) },
        0
    );
    // SAFETY: the successful query initialized blocked and SIGTERM is valid.
    assert_eq!(
        unsafe { libc::sigismember(blocked.as_ptr(), libc::SIGTERM) },
        1
    );
    receiver.restore().expect("restore original mask");
    let mut after = MaybeUninit::<libc::sigset_t>::uninit();
    // SAFETY: put this test thread's initial mask back and capture the receiver's result.
    assert_eq!(
        unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, before.as_ptr(), after.as_mut_ptr()) },
        0
    );
    for signal in 1..=high {
        // SAFETY: both successful calls supplied these signal sets.
        assert_eq!(
            unsafe { libc::sigismember(after.as_ptr(), signal) },
            if signal == high {
                1
            } else {
                unsafe { libc::sigismember(before.as_ptr(), signal) }
            }
        );
    }
}
