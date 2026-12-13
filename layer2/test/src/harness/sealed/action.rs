use std::{
    mem::{MaybeUninit, offset_of},
    ptr,
};

use dope_core::Errno;

const REST: usize = size_of::<libc::sigaction>()
    - size_of::<libc::sighandler_t>()
    - size_of::<libc::sigset_t>()
    - size_of::<libc::c_int>();

#[repr(C)]
struct Action {
    handler: libc::sighandler_t,
    mask: MaybeUninit<libc::sigset_t>,
    flags: libc::c_int,
    tail: [MaybeUninit<u8>; REST],
}

const _: () = {
    assert!(size_of::<Action>() == size_of::<libc::sigaction>());
    assert!(align_of::<Action>() == align_of::<libc::sigaction>());
    assert!(offset_of!(Action, handler) == offset_of!(libc::sigaction, sa_sigaction));
    assert!(offset_of!(Action, mask) == offset_of!(libc::sigaction, sa_mask));
    assert!(offset_of!(Action, flags) == offset_of!(libc::sigaction, sa_flags));
};

#[derive(Debug, Eq, PartialEq)]
pub struct Interrupt {
    handler: libc::sighandler_t,
    flags: libc::c_int,
    action: [libc::c_int; 2],
    thread: [libc::c_int; 2],
}

impl Interrupt {
    pub fn try_capture() -> Result<Self, Errno> {
        let mut action = Action {
            handler: 0,
            mask: MaybeUninit::uninit(),
            flags: 0,
            tail: [MaybeUninit::uninit(); REST],
        };
        let output = ptr::from_mut(&mut action).cast::<libc::sigaction>();
        super::try_zero(unsafe { libc::sigaction(libc::SIGINT, ptr::null(), output) })?;
        let mut thread = MaybeUninit::uninit();
        let code =
            unsafe { libc::pthread_sigmask(libc::SIG_BLOCK, ptr::null(), thread.as_mut_ptr()) };
        if code != 0 {
            let Ok(cause) = Errno::try_from(code) else {
                unreachable!("pthread");
            };
            return Err(cause);
        }
        let mut snapshot = Self {
            handler: action.handler,
            flags: action.flags,
            action: [0; 2],
            thread: [0; 2],
        };
        for (set, members) in [
            (&action.mask, &mut snapshot.action),
            (&thread, &mut snapshot.thread),
        ] {
            for (slot, signal) in members.iter_mut().zip([libc::SIGTERM, libc::SIGINT]) {
                let value = unsafe { libc::sigismember(set.as_ptr(), signal) };
                if value == -1 {
                    return Err(super::errno());
                }
                *slot = value;
            }
        }
        Ok(snapshot)
    }
}
