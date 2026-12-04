use std::{mem, num::NonZero};

use dope_sys::{Errno, kernel, ring};
use dope_uring::Backend;

pub trait Prefix {
    /// # Safety
    /// Own registered ring zero on this thread; publish `count` SQEs and retain
    /// their backing storage through completion.
    unsafe fn submit_part(&mut self, count: NonZero<u32>) -> Result<u32, Errno>;
}

impl Prefix for <super::Owner as ring::Owner>::Registered {
    unsafe fn submit_part(&mut self, count: NonZero<u32>) -> Result<u32, Errno> {
        const REGISTERED: u32 = 1 << 4;
        // SAFETY: the caller retains the registered ring and published requests;
        // this enter supplies no signal mask or extended argument pointers.
        let result = unsafe {
            libc::syscall(
                libc::SYS_io_uring_enter,
                0 as libc::c_long,
                count.get() as libc::c_long,
                0 as libc::c_long,
                REGISTERED as libc::c_long,
                0 as libc::c_long,
                mem::size_of::<libc::sigset_t>() as libc::c_long,
            )
        };
        if result < 0 {
            // SAFETY: the failed enter left this thread's positive errno unchanged.
            Err(unsafe { kernel::raw::Code::last::<Backend>() }.into())
        } else {
            Ok(result as u32)
        }
    }
}
