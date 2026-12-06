mod create;
mod dir;
mod open;
mod queue;
mod receive;
mod receiver;
mod retain;

pub(crate) use queue::Queue;
pub(crate) use receiver::Receiver;

use std::{mem::MaybeUninit, os::fd::OwnedFd};

use dope_sys::{
    Errno,
    io::{
        file::{self, metadata},
        pipe,
    },
    kernel,
};

use crate::Backend;

pub(crate) fn pipe() -> Result<(OwnedFd, OwnedFd), pipe::Error> {
    let mut fds = MaybeUninit::<[OwnedFd; 2]>::uninit();
    // SAFETY: OwnedFd has RawFd's representation. Zero transfers both new descriptors.
    unsafe {
        let status = libc::pipe(fds.as_mut_ptr().cast());
        kernel::raw::Status::new(status)
            .try_zero::<Backend, Errno>()
            .map_err(pipe::Error::Open)?;
        Ok(fds.assume_init().into())
    }
}

#[repr(transparent)]
pub struct Metadata(MaybeUninit<metadata::Metadata>);

impl Metadata {
    pub const UNINIT: Self = Self(MaybeUninit::uninit());

    pub(crate) fn write(&mut self, value: metadata::Metadata) {
        self.0.write(value);
    }

    /// # Safety
    /// The matching metadata operation succeeded and all native access to this output ended.
    pub unsafe fn try_result(
        &self,
    ) -> Result<(file::Kind, file::Offset, Option<metadata::Identity>), metadata::Error> {
        // SAFETY: the caller retains this output's successful completion proof.
        let value = unsafe { self.0.assume_init_ref() };
        let size = value.size();
        let length = file::Offset::new(size as u64).ok_or(metadata::Error::Negative(size))?;
        Ok((value.kind(), length, Some(value.identity())))
    }
}

// SAFETY: reads expose this thread's unchanged native errno slot directly.
unsafe impl kernel::raw::Source for Backend {
    fn read() -> i32 {
        // SAFETY: this native TLS cell is read synchronously on its owning thread.
        unsafe { libc::__error().read() }
    }
}
