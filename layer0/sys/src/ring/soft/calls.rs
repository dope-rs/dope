use crate::{
    kernel,
    ring::soft,
    socket::{self, msg},
};
use std::{io, num, os};

pub(super) fn disk<P: soft::Posix>(
    own: os::fd::BorrowedFd<'_>,
    call: soft::Disk<'_>,
) -> Result<u32, kernel::Error> {
    use crate::file::Base;
    match call {
        soft::Disk::Read(room, offset) => {
            use crate::fd::Read;
            return Ok(Read::read(own, room, offset)?.len() as u32);
        }
        soft::Disk::Write(mut bytes, offset) => {
            return Ok(crate::fd::Write::at(own, &mut bytes, offset)?.len() as u32);
        }
        soft::Disk::Open(name, how) => {
            use std::os::fd::IntoRawFd as _;
            return Ok(P::open(own, name, how)?.into_raw_fd().cast_unsigned());
        }
        soft::Disk::Connect(to) => connect(own, to)?,
        soft::Disk::Facts(name, room) => *room = Base::Dir(own).stat(name)?,
        soft::Disk::Folder(name, mode) => {
            Base::Dir(own).mkdir(name, mode)?;
        }
        soft::Disk::Link(dir, name) => P::link([own, dir], name)?,
        soft::Disk::Rename(old, dir, new, kind) => P::rename([own, dir], [old, new], kind)?,
        soft::Disk::Sync => P::sync(own)?,
        soft::Disk::Unlink(name) => {
            use crate::file::Open;
            Base::Dir(own).unlink(name).map_err(Open::from)?;
        }
    }
    Ok(0)
}

pub(super) fn left(due: crate::time::Timespec) -> std::time::Duration {
    use crate::System;
    std::time::Duration::from_nanos(due.nanos().saturating_sub(System::mono()))
}

pub(super) fn ready(
    own: os::fd::BorrowedFd<'_>,
    events: libc::c_short,
) -> Result<(), kernel::Error> {
    use crate::fd::poll::Entry;
    if Entry::is_ready(own, events) {
        Ok(())
    } else {
        Err(kernel::Error::EAGAIN)
    }
}

pub(super) fn receive(
    own: os::fd::BorrowedFd<'_>,
    mut room: &mut [u8],
) -> Result<u32, kernel::Error> {
    let bytes = msg::Recv::recv::<{ libc::MSG_DONTWAIT }>(own, &mut room, None)?;
    Ok(bytes.len() as u32)
}

pub(super) fn send(
    own: os::fd::BorrowedFd<'_>,
    mut bytes: &[u8],
    to: Option<socket::Addr<'_>>,
) -> Result<u32, kernel::Error> {
    use crate::socket::NOW;
    let sent = msg::Send::send::<NOW>(own, &mut bytes, to)?;
    Ok(sent.len() as u32)
}

/// sends the parts as packets of one width, after the `done` bytes already sent
pub(super) fn train(
    own: os::fd::BorrowedFd<'_>,
    (to, width): (socket::Addr<'_>, num::NonZeroU16),
    parts: &[io::IoSlice<'_>],
    space: &mut [u8],
    done: &mut u32,
) -> Result<u32, kernel::Error> {
    let mut end = 0;
    for part in parts {
        let Some(room) = space[end..].get_mut(..part.len()) else {
            return Err(kernel::Error::EMSGSIZE);
        };
        room.copy_from_slice(part);
        end += part.len();
    }
    for packet in space[*done as usize..end].chunks(width.get().into()) {
        match send(own, packet, Some(to)) {
            Ok(count) => *done += count,
            Err(cause) if *done == 0 || cause == kernel::Error::EAGAIN => return Err(cause),
            Err(_) => break,
        }
    }
    Ok(*done)
}

pub(super) fn listen(
    own: os::fd::BorrowedFd<'_>,
    mut space: &mut [u8],
    page: &mut [u8],
) -> Result<u32, kernel::Error> {
    use crate::{
        ring::{HEAD, NAME, WORDS},
        socket::addr::Storage,
    };
    use o3::proof::Primal as _;
    let Some((head, body)) = page.split_at_mut_checked(HEAD) else {
        use crate::kernel::raw::Native;
        use libc::EFAULT;
        Native::invalid(format_args!("errno {EFAULT}"));
    };
    let mut from = Storage::BLANK;
    let bytes = msg::Recv::recv::<{ libc::MSG_DONTWAIT }>(own, &mut space, Some(&mut from))?;
    let from = from.observed();
    let name = from.as_ref().map_or(&[][..], socket::Addr::as_bytes);
    let count = bytes.len().min(body.len());
    let cut = if count < bytes.len() {
        use libc::MSG_TRUNC;
        MSG_TRUNC.cast_unsigned()
    } else {
        0
    };
    let words = [name.len() as u32, 0, bytes.len() as u32, cut].map(u32::to_ne_bytes);
    let (front, room) = head.split_at_mut(WORDS);
    front.copy_from_slice(words.as_flattened());
    let part = name.len().min(NAME);
    room[..part].copy_from_slice(&name[..part]);
    body[..count].copy_from_slice(&bytes[..count]);
    Ok((HEAD + count) as u32)
}

pub(super) fn append(own: os::fd::BorrowedFd<'_>, bytes: &[u8]) -> Result<u32, kernel::Error> {
    let mut rest = bytes;
    while !rest.is_empty() {
        use libc::PIPE_BUF;
        let mut part = &rest[..rest.len().min(PIPE_BUF)];
        let free = ready(own, libc::POLLOUT);
        let done = free.and_then(|()| Ok(crate::fd::Write::write(own, &mut part)?.len()));
        match done {
            Ok(0) => break,
            Ok(count) => rest = &rest[count..],
            Err(cause) if rest.len() == bytes.len() => return Err(cause),
            Err(_) => break,
        }
    }
    Ok((bytes.len() - rest.len()) as u32)
}

pub(super) fn connect(
    own: os::fd::BorrowedFd<'_>,
    to: socket::Addr<'_>,
) -> Result<(), kernel::Error> {
    use crate::socket::option::Kind;
    use libc::{SO_ERROR, SOL_SOCKET};
    use std::io::Error;
    match to.connect(own) {
        Err(
            kernel::Error::EALREADY
            | kernel::Error::EINPROGRESS
            | kernel::Error::EINTR
            | kernel::Error::EISCONN,
        ) => {}
        done => return done,
    }
    ready(own, libc::POLLOUT)?;
    match Kind::read(own, SOL_SOCKET, SO_ERROR)? {
        0 => Ok(()),
        code => Err(Error::from_raw_os_error(code).into()),
    }
}
