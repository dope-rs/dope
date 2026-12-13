use dope_test::harness::scenario::process::Entry;
use std::{convert::Infallible, mem::MaybeUninit};

use dope_sys::thread::signal;
use dope_uring::Backend;
use linux_raw_sys::general;

type Mask = [u8; general::_NSIG.div_ceil(u8::BITS) as usize];

const _: () = assert!(size_of::<Mask>() <= size_of::<libc::sigset_t>());

pub(crate) struct Policy;

impl Entry for Policy {
    extern "C" fn run() {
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
        signal::Source::<Backend>::scope(|_| {
            let mut blocked = MaybeUninit::<libc::sigset_t>::uninit();
            // SAFETY: removing high changes only this thread's mask. The receiver
            // must restore it even though high is outside its termination signals.
            assert_eq!(
                unsafe {
                    libc::pthread_sigmask(libc::SIG_UNBLOCK, extra.as_ptr(), blocked.as_mut_ptr())
                },
                0
            );
            // SAFETY: the successful query initialized blocked and SIGTERM is valid.
            assert_eq!(
                unsafe { libc::sigismember(blocked.as_ptr(), libc::SIGTERM) },
                1
            );
            Ok::<_, Infallible>(())
        })
        .expect("restore original mask");
        let mut after = MaybeUninit::<libc::sigset_t>::uninit();
        // SAFETY: put this test thread's initial mask back and capture the receiver's result.
        let (restored, expected) = unsafe {
            assert_eq!(
                libc::pthread_sigmask(libc::SIG_SETMASK, before.as_ptr(), after.as_mut_ptr()),
                0
            );
            assert_eq!(libc::sigaddset(before.as_mut_ptr(), high), 0);
            (
                after.as_ptr().cast::<Mask>().read(),
                before.as_ptr().cast::<Mask>().read(),
            )
        };
        assert_eq!(restored, expected);
    }
}
