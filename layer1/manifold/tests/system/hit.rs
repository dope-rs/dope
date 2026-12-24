extern "C" fn empty(_: libc::c_int) {}

/// a signal that only interrupts; the old handler returns on drop
pub(super) struct Hit(libc::sigaction);

impl Hit {
    pub(super) fn new() -> Self {
        // SAFETY: a record of zeros has an empty mask and no flags
        let mut act: libc::sigaction = unsafe {
            use std::mem::zeroed;
            zeroed()
        };
        act.sa_sigaction = empty as *const () as usize;
        let mut old = act;
        // SAFETY: both records live here, and `empty` has the form of a handler
        let code = unsafe { libc::sigaction(libc::SIGRTMIN(), &act, &mut old) };
        assert_eq!(code, 0);
        Self(old)
    }

    /// the thread must not be joined yet
    pub(super) fn send(&self, id: libc::pthread_t) {
        // SAFETY: the thread can still be joined, and the handler stands as long as `self`
        assert_eq!(
            unsafe {
                use libc::pthread_kill;
                pthread_kill(id, libc::SIGRTMIN())
            },
            0
        );
    }
}

impl Drop for Hit {
    fn drop(&mut self) {
        // SAFETY: the record is the one that stood before
        let code = unsafe {
            use std::ptr::null_mut;
            libc::sigaction(libc::SIGRTMIN(), &self.0, null_mut())
        };
        assert_eq!(code, 0);
    }
}
