use std::os::fd::{AsRawFd as _, BorrowedFd};

use o3::{
    base::num::bounded::U64,
    buffer::{bytes::bounded::Value, write},
};

use crate::{
    Count, Errno,
    io::fd::sealed,
    kernel::{self, errno},
};

/// An absolute file position, excluding native current-position sentinels.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct Offset(U64<0, { i64::MAX as u64 }>);

impl Offset {
    pub const fn new(value: u64) -> Option<Self> {
        match U64::new(value) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }

    pub const fn clamp(value: u64) -> Self {
        Self(U64::clamp(value))
    }

    pub const fn get(self) -> u64 {
        self.0.get()
    }

    pub fn read_spare<E: From<Errno>>(
        self,
        file: BorrowedFd<'_>,
        output: &mut Vec<u8>,
        limit: usize,
    ) -> Result<usize, E> {
        let mut stage = write::Reserved::from(output).into_staged();
        let view = write::raw::Slice::from((&mut stage, limit));
        sealed::read::<E>(file.as_raw_fd(), view, Some(self))?;
        Ok(stage.commit().len())
    }

    pub fn read_count<S: errno::Source + ?Sized, E: From<Errno>>(
        self,
        file: BorrowedFd<'_>,
        output: Value<&mut write::Output>,
    ) -> Result<Count, E> {
        let output = output.into_inner();
        unsafe {
            let count = libc::pread(
                file.as_raw_fd(),
                output.as_mut_ptr().cast(),
                output.len(),
                self.get() as libc::off_t,
            );
            kernel::raw::Status::from_count(count).try_count::<S, E>()
        }
    }
}
