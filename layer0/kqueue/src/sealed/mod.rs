mod dir;
mod native;
mod queue;
mod receiver;
mod retain;
mod source;

pub(crate) use queue::{Event, Queue};
pub(crate) use receiver::Receiver;

use std::{
    mem::MaybeUninit,
    os::fd::{AsRawFd as _, BorrowedFd, OwnedFd},
    ptr,
};

use dope_sys::{
    Errno,
    engine::admit::Issued,
    io::{
        file::metadata,
        pipe,
        socket::{accept, addr},
    },
    kernel,
    memory::{self, buffer},
};

use crate::{Backend, Metadata, sockets::Handle, store::buffer::ReceivePool};
use o3::{
    base::num::bounded,
    buffer::bytes::bounded::{MAX, Value},
};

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

#[derive(Clone, Copy)]
pub(crate) struct Peer(ptr::NonNull<addr::Storage>);

impl Peer {
    pub(crate) fn accept(file: &Handle, peer: Option<Self>) -> Result<Handle, accept::Error> {
        let addr = match peer {
            Some(mut peer) => Some(unsafe { peer.0.as_mut() }),
            None => None,
        };
        file.accept(addr)
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Datagram(());

impl Datagram {
    pub(crate) fn admit<L: buffer::Layout>(pool: &ReceivePool<L>) -> Option<Self> {
        (pool.capacity() >= memory::Receive::CANARY).then_some(Self(()))
    }
}

pub(crate) fn datagram(
    file: BorrowedFd<'_>,
    output: Value<&mut [u8]>,
    _: Datagram,
) -> Result<bounded::raw::U32<0, { MAX as u32 }>, Errno> {
    const NAME: usize = addr::CAPACITY;
    const MIN: usize = memory::Receive::HEADER;
    unsafe {
        let (head, payload) = output.into_inner().split_at_mut_unchecked(MIN);
        let (prefix, name) = head.split_at_mut(memory::Receive::PREFIX);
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
        let raw = libc::recvmsg(file.as_raw_fd(), &mut header, 0);
        let received = kernel::raw::Status::from_count(raw)
            .try_count::<Backend, Errno>()?
            .get();
        prefix.as_mut_ptr().cast::<[u32; 4]>().write_unaligned([
            header.msg_namelen,
            0,
            received as u32,
            header.msg_flags as u32,
        ]);
        Ok(bounded::raw::U32::from_proven((MIN + received) as u32))
    }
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

pub(super) fn completed(issued: Issued<(), (), &Metadata>) -> &metadata::Metadata {
    let ((), (), output) = issued.into_parts();
    unsafe { output.0.assume_init_ref() }
}
