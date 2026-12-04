mod create;
mod dir;
mod open;
mod receive;
mod retain;

use std::mem::MaybeUninit;

use dope_sys::{
    io::file::{self, metadata},
    kernel,
};

use crate::Backend;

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
