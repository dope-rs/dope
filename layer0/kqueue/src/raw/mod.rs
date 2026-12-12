mod create;
mod dir;
mod output;
mod queue;
mod receiver;
mod retain;

pub(crate) use queue::{Event, Queue};
pub(crate) use receiver::Receiver;

use std::{
    mem::{self, MaybeUninit},
    num,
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

/// # Safety
/// Output belongs to a datagram pool with at least sixteen metadata bytes
/// followed by sockaddr_storage and the admitted payload capacity.
pub(crate) unsafe fn datagram(
    file: BorrowedFd<'_>,
    output: &mut [u8],
) -> Result<num::NonZero<usize>, Errno> {
    const NAME: usize = mem::size_of::<libc::sockaddr_storage>();
    const MIN: usize = 16 + NAME;
    // SAFETY: the caller's contract reserves at least sixteen metadata bytes
    // followed by sockaddr_storage, so this split point stays in bounds.
    let (head, payload) = unsafe { output.split_at_mut_unchecked(MIN) };
    let (prefix, name) = head.split_at_mut(16);
    let mut iov = libc::iovec {
        iov_base: payload.as_mut_ptr().cast(),
        iov_len: payload.len(),
    };
    let mut header = libc::msghdr {
        msg_name: name.as_mut_ptr().cast(),
        msg_namelen: NAME as libc::socklen_t,
        msg_iov: ptr::from_mut(&mut iov),
        msg_iovlen: 1,
        msg_control: ptr::null_mut(),
        msg_controllen: 0,
        msg_flags: 0,
    };
    let raw = unsafe { libc::recvmsg(file.as_raw_fd(), &mut header, 0) };
    // SAFETY: the originating memory::raw::Layout bounds this output by
    // i32::MAX. recvmsg completes at most its exact payload.len(), or returns
    // -1 with unchanged errno.
    let received =
        unsafe { kernel::raw::Status::from_count(raw).try_count::<Backend, Errno>() }?.get();
    let total = num::NonZero::<usize>::MIN.saturating_add(MIN - 1 + received);
    prefix[0..4].copy_from_slice(&(header.msg_namelen as u32).to_ne_bytes());
    prefix[4..8].copy_from_slice(&0u32.to_ne_bytes());
    prefix[8..12].copy_from_slice(&(received as u32).to_ne_bytes());
    prefix[12..16].copy_from_slice(&(header.msg_flags as u32).to_ne_bytes());
    Ok(total)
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
    pub unsafe fn try_kind_len(&self) -> Result<(file::Kind, file::Offset), metadata::Error> {
        // SAFETY: the caller retains this output's successful completion proof.
        Self::kind_len(unsafe { self.0.assume_init_ref() })
    }

    /// # Safety
    /// The matching metadata operation succeeded and all native access to this output ended.
    pub unsafe fn try_result(
        &self,
    ) -> Result<(file::Kind, file::Offset, Option<metadata::Identity>), metadata::Error> {
        // SAFETY: the caller retains this output's successful completion proof.
        let value = unsafe { self.0.assume_init_ref() };
        let (kind, len) = Self::kind_len(value)?;
        Ok((kind, len, Some(value.identity())))
    }

    fn kind_len(value: &metadata::Metadata) -> Result<(file::Kind, file::Offset), metadata::Error> {
        let size = value.size();
        let len = file::Offset::new(size as u64).ok_or(metadata::Error::Negative(size))?;
        Ok((value.kind(), len))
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
