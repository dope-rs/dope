use crate::kernel;
use std::{
    mem,
    os::{self, fd::AsRawFd as _},
    task,
};

/// reads from a descriptor
pub enum Read {}

impl Read {
    pub fn read<'a>(
        file: os::fd::BorrowedFd<'_>,
        mut output: &'a mut [u8],
        offset: Option<crate::fd::Offset>,
    ) -> Result<&'a mut [u8], crate::fd::Transfer> {
        Ok(read(file, &mut output, offset)?)
    }

    pub fn append(
        file: os::fd::BorrowedFd<'_>,
        output: &mut Vec<u8>,
        limit: usize,
        offset: Option<crate::fd::Offset>,
    ) -> Result<usize, crate::fd::Transfer> {
        let room = output.spare_capacity_mut();
        let most = limit.min(room.len());
        let count = pull(file, &mut room[..most], offset)?.len();
        // SAFETY: the read wrote this many bytes behind the length
        unsafe { output.set_len(output.len() + count) };
        Ok(count)
    }

    pub fn fill<'a>(
        file: os::fd::BorrowedFd<'_>,
        output: &'a mut [mem::MaybeUninit<u8>],
    ) -> Result<&'a mut [u8], crate::fd::Transfer> {
        Ok(pull(file, output, None)?)
    }
}

/// writes to a descriptor
pub enum Write {}

impl Write {
    pub fn write<'a>(
        file: os::fd::BorrowedFd<'_>,
        input: &mut &'a [u8],
    ) -> Result<&'a [u8], crate::fd::Transfer> {
        write(file, input, None)
    }

    pub(crate) fn at<'a>(
        file: os::fd::BorrowedFd<'_>,
        input: &mut &'a [u8],
        offset: crate::fd::Offset,
    ) -> Result<&'a [u8], crate::fd::Transfer> {
        write(file, input, Some(offset))
    }
}

/// a byte that a read may fill, initialized or not
trait Byte {}
impl Byte for u8 {}
impl Byte for mem::MaybeUninit<u8> {}

fn receive<B: Byte>(
    file: os::fd::BorrowedFd<'_>,
    room: &mut [B],
    offset: Option<crate::fd::Offset>,
) -> libc::ssize_t {
    let (file, len) = (file.as_raw_fd(), room.len());
    // SAFETY: an exclusive buffer with its length, valid for any bytes
    unsafe {
        use libc::pread;
        match offset {
            Some(at) => pread(file, room.as_mut_ptr().cast(), len, at.raw()),
            None => libc::read(file, room.as_mut_ptr().cast(), len),
        }
    }
}

pub(super) fn send(
    file: os::fd::BorrowedFd<'_>,
    input: &[u8],
    offset: Option<crate::fd::Offset>,
) -> libc::ssize_t {
    let (file, len) = (file.as_raw_fd(), input.len());
    // SAFETY: borrowed bytes with their length
    unsafe {
        use libc::pwrite;
        match offset {
            Some(at) => pwrite(file, input.as_ptr().cast(), len, at.raw()),
            None => libc::write(file, input.as_ptr().cast(), len),
        }
    }
}

fn write<'a>(
    file: os::fd::BorrowedFd<'_>,
    input: &mut &'a [u8],
    offset: Option<crate::fd::Offset>,
) -> Result<&'a [u8], crate::fd::Transfer> {
    loop {
        use crate::kernel::sealed::written;
        let raw = send(file, input, offset);
        if let task::Poll::Ready(done) = kernel::pending(written(raw, input)) {
            return Ok(done?);
        }
    }
}

fn read<'a>(
    file: os::fd::BorrowedFd<'_>,
    output: &mut &'a mut [u8],
    offset: Option<crate::fd::Offset>,
) -> Result<&'a mut [u8], kernel::Error> {
    loop {
        use crate::kernel::sealed::extent;
        let raw = receive(file, output, offset);
        if let task::Poll::Ready(done) = kernel::pending(extent(raw, output)) {
            return done;
        }
    }
}

fn pull<'a>(
    file: os::fd::BorrowedFd<'_>,
    output: &'a mut [mem::MaybeUninit<u8>],
    offset: Option<crate::fd::Offset>,
) -> Result<&'a mut [u8], kernel::Error> {
    loop {
        use crate::kernel::sealed::failure;
        let raw = receive(file, output, offset);
        if raw >= 0 {
            // SAFETY: the prefix that the read wrote
            return Ok(unsafe { output[..raw.cast_unsigned()].assume_init_mut() });
        }
        if let task::Poll::Ready(done) = kernel::pending(Err(failure(raw))) {
            return done;
        }
    }
}
