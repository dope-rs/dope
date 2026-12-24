use crate::kernel;
use std::{os, os::fd::AsFd as _};

/// standard output and standard error
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(i32)]
pub enum Output {
    Stdout = libc::STDOUT_FILENO,
    Stderr = libc::STDERR_FILENO,
}

impl os::fd::AsFd for Output {
    fn as_fd(&self) -> os::fd::BorrowedFd<'_> {
        // SAFETY: std keeps 1 and 2 open for the life of the process
        unsafe {
            use std::os::fd::RawFd;
            os::fd::BorrowedFd::borrow_raw(*self as RawFd)
        }
    }
}

impl Output {
    pub const fn path(&self) -> &std::ffi::CStr {
        match self {
            Self::Stdout => c"/proc/self/fd/1",
            Self::Stderr => c"/proc/self/fd/2",
        }
    }

    pub fn write(self, mut input: &[u8]) -> Result<(), Print> {
        while !input.is_empty() {
            use crate::fd::Write;
            let written = Write::write(self.as_fd(), &mut input).map_err(Print::Native)?;
            if written.is_empty() {
                return Err(Print::Zero);
            }
        }
        Ok(())
    }

    pub fn offer(self, input: &[u8]) -> Result<usize, kernel::Error> {
        use crate::{
            fd::{poll::Entry, sealed::streams::send},
            kernel::{pending, sealed::written},
        };
        use libc::PIPE_BUF;
        use std::{task::Poll, time::Duration};
        let mut entries = [Entry::writable(self.as_fd())];
        if Entry::wait(&mut entries, Some(Duration::ZERO))?.is_none() {
            return Ok(0);
        }
        let mut input = &input[..input.len().min(PIPE_BUF)];
        let raw = send(self.as_fd(), input, None);
        match pending(written(raw, &mut input)) {
            Poll::Ready(done) => done.map(<[u8]>::len),
            Poll::Pending => Ok(0),
        }
    }

    pub fn status(self) -> Result<crate::fd::Status, kernel::Error> {
        crate::fd::Status::read(self.as_fd())
    }
}

/// why a write to one stopped short
#[derive(Debug)]
pub enum Print {
    Native(crate::fd::Transfer),
    Zero,
}
