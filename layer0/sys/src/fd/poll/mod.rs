use crate::kernel;
use o3::proof::region;
use std::{
    marker, num,
    os::fd::{self, AsRawFd as _},
    time,
};

mod sealed;

/// one native poll registration and the events the kernel reported for it
#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub struct Entry<'fd>(
    libc::pollfd,
    marker::PhantomData<(fd::BorrowedFd<'fd>, region::Inborn)>,
);

impl<'fd> Entry<'fd> {
    pub(crate) fn is_ready(file: fd::BorrowedFd<'fd>, events: libc::c_short) -> bool {
        sealed::probe(&mut [Self::new(file, events)], 0) == 1
    }

    /// how many are ready; none after the timeout, or after a signal in a timed wait
    pub fn wait<const N: usize>(
        entries: &mut [Entry<'fd>; N],
        timeout: Option<time::Duration>,
    ) -> Result<Option<num::NonZeroUsize>, kernel::Error> {
        use o3::proof::{outcome::Dry, range::Tenure};
        let millis = match timeout {
            None => -1,
            Some(span) => match Tenure::try_new(span) {
                Err(Dry) => 0,
                Ok(positive) => match positive.ceil() {
                    Ok(ms) => ms.get().min(i32::MAX as u64) as i32,
                    Err(_span) => i32::MAX,
                },
            },
        };
        loop {
            use crate::kernel::sealed::failure;
            use libc::ssize_t;
            let count = sealed::probe(entries, millis);
            if count >= 0 {
                return Ok(num::NonZeroUsize::new(count as usize));
            }
            match failure(count as ssize_t) {
                kernel::Error::EINTR if millis <= 0 => {}
                kernel::Error::EINTR => return Ok(None),
                cause => return Err(cause),
            }
        }
    }

    /// wait for input
    pub fn readable(fd: fd::BorrowedFd<'fd>) -> Self {
        use libc::POLLIN;
        Self::new(fd, POLLIN)
    }

    /// wait for room to write
    pub fn writable(fd: fd::BorrowedFd<'fd>) -> Self {
        use libc::POLLOUT;
        Self::new(fd, POLLOUT)
    }

    fn new(fd: fd::BorrowedFd<'fd>, events: libc::c_short) -> Self {
        let entry = libc::pollfd {
            fd: fd.as_raw_fd(),
            events,
            revents: 0,
        };
        Self(entry, marker::PhantomData)
    }
}
