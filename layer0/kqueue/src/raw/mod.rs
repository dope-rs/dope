mod create;
mod dir;
mod open;
mod output;
mod queue;
mod receive;
mod receiver;
mod retain;

pub(crate) use queue::{Event, Queue};
pub(crate) use receiver::Receiver;

use std::{
    mem::{self, MaybeUninit},
    os::fd::{AsRawFd as _, BorrowedFd, OwnedFd},
    ptr,
};

use dope_sys::{
    Errno,
    io::{
        file::{self, metadata},
        pipe,
    },
    kernel,
};

use crate::{Backend, Listening};

unsafe extern "C" {
    fn fdatasync(file: libc::c_int) -> libc::c_int;
}

pub(super) fn crc32() -> Result<bool, Errno> {
    let mut failure = None;
    for name in [c"hw.optional.armv8_crc32", c"hw.optional.arm.FEAT_CRC32"] {
        let mut enabled = 0_i32;
        let mut len = size_of_val(&enabled);
        // SAFETY: these read-only sysctl keys write an integer and report -1 with errno.
        let result = unsafe {
            let status = libc::sysctlbyname(
                name.as_ptr(),
                (&raw mut enabled).cast(),
                &mut len,
                ptr::null_mut(),
                0,
            );
            kernel::raw::Status::new(status).try_zero::<Backend, Errno>()
        };
        match result {
            Ok(()) if len == size_of_val(&enabled) && enabled != 0 => return Ok(true),
            Err(error) => {
                failure.get_or_insert(error);
            }
            Ok(()) => {}
        }
    }
    failure.map_or(Ok(false), Err)
}

pub(crate) fn sync_data(file: BorrowedFd<'_>) -> Result<(), Errno> {
    // SAFETY: the descriptor remains borrowed and fdatasync returns zero or -1 with errno.
    unsafe { kernel::raw::Status::new(fdatasync(file.as_raw_fd())).try_zero::<Backend, Errno>() }
}

pub(crate) fn peer_uid(fd: BorrowedFd<'_>) -> Result<u32, Errno> {
    let mut uid = 0;
    let mut gid = 0;
    // SAFETY: the fd and both outputs are live; -1 leaves the failing errno on this thread.
    unsafe {
        let status = libc::getpeereid(fd.as_raw_fd(), &mut uid, &mut gid);
        kernel::raw::Status::new(status).try_zero::<Backend, Errno>()?;
    }
    Ok(uid)
}

pub(super) fn is_listening(file: BorrowedFd<'_>) -> Result<bool, Listening> {
    const LISTEN: u8 = 1;
    let mut info = MaybeUninit::<libc::tcp_connection_info>::uninit();
    let capacity = size_of_val(&info) as libc::socklen_t;
    let mut len = capacity;
    // SAFETY: getsockopt has exclusive access to the full native record and sets len on success.
    unsafe {
        let status = libc::getsockopt(
            file.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_CONNECTION_INFO,
            info.as_mut_ptr().cast(),
            &mut len,
        );
        kernel::raw::Status::new(status).try_zero::<Backend, Errno>()
    }
    .map_err(Listening::Native)?;
    if len <= mem::offset_of!(libc::tcp_connection_info, tcpi_state) as libc::socklen_t
        || len > capacity
    {
        return Err(Listening::Length { actual: len });
    }
    // SAFETY: the reported initialized prefix covers this one-byte state field.
    Ok(unsafe { (&raw const (*info.as_ptr()).tcpi_state).read() } == LISTEN)
}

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

pub(super) fn clear_errno() {
    // SAFETY: this native TLS cell is written synchronously on its owning thread.
    unsafe { libc::__error().write(0) };
}
