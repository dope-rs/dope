use std::{
    mem, net, num,
    os::fd::{AsRawFd as _, BorrowedFd, FromRawFd as _, OwnedFd},
    ptr,
};

use dope_sys::{
    Errno,
    engine::register,
    io::socket::{
        self, accept, addr, gso,
        msg::{self, source},
        route::install::{Error, Operation},
    },
    kernel,
};
use o3::{
    base::{Either, num::bounded},
    buffer::{bytes::bounded::MAX, storage::inline},
};

use crate::{
    Backend,
    reactor::{
        buffers::GROUP,
        op::{controls, sockets},
        sq,
        sq::Borrowed,
    },
};

const LENGTH: usize = mem::size_of::<u16>();
const HEADER: usize = mem::size_of::<libc::cmsghdr>();
const SPACE: usize = HEADER + LENGTH.next_multiple_of(mem::size_of::<usize>());

const WORD: usize = mem::size_of::<usize>();
const LABEL: usize = HEADER - WORD;
const SOURCE: usize = LABEL + mem::size_of::<libc::in6_pktinfo>();

fn label<const N: usize>(level: libc::c_int, kind: libc::c_int) -> [u8; N] {
    let mut bytes = [0; N];
    bytes[..4].copy_from_slice(&level.to_ne_bytes());
    bytes[4..LABEL].copy_from_slice(&kind.to_ne_bytes());
    bytes
}

/// Native UDP segmentation authority.
#[derive(Clone, Copy)]
pub struct Permit(());

/// Aligned ancillary storage whose payload retains its nonzero segment size.
#[repr(C, align(8))]
pub struct Control(inline::Field<HEADER>);

impl gso::Mode for Control {
    type Capability = self::Permit;

    const CAPABILITY: Option<Self::Capability> = Some(Permit(()));

    fn max_bytes(Permit(()): Self::Capability) -> bounded::raw::U32<1, { MAX as u32 }> {
        bounded::raw::U32::exact::<65_535>()
    }

    fn segments(Permit(()): Self::Capability) -> bounded::raw::U32<2, { u16::MAX as u32 }> {
        bounded::raw::U32::exact::<64>()
    }

    fn control(cap: Self::Capability, size: num::NonZero<u16>) -> Self {
        let Permit(()) = cap;
        let mut bytes = [0; HEADER];
        bytes[..WORD].copy_from_slice(&(HEADER + LENGTH).to_ne_bytes());
        bytes[WORD..].copy_from_slice(&label::<LABEL>(libc::SOL_UDP, libc::UDP_SEGMENT));
        Self(inline::Field::new(bytes, size))
    }

    fn release(self) -> (Self::Capability, num::NonZero<u16>) {
        (Permit(()), self.0.into_value())
    }

    fn bytes(&mut self) -> &[u8] {
        self.0.as_ref()
    }
}

/// Precomputed source selection retained through each datagram submission.
#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub struct Source(inline::Record<SOURCE>);

impl From<source::Address> for Source {
    fn from(source: source::Address) -> Self {
        Self(match source.get() {
            net::SocketAddr::V4(address) => {
                const DEST: usize = LABEL + mem::offset_of!(libc::in_pktinfo, ipi_spec_dst);
                const USED: usize = LABEL + mem::size_of::<libc::in_pktinfo>();
                let mut bytes = label(libc::IPPROTO_IP, libc::IP_PKTINFO);
                bytes[DEST..DEST + 4].copy_from_slice(&address.ip().octets());
                inline::Record::new::<USED>(bytes)
            }
            net::SocketAddr::V6(address) => {
                let mut bytes = label(libc::IPPROTO_IPV6, libc::IPV6_PKTINFO);
                bytes[LABEL..LABEL + 16].copy_from_slice(&address.ip().octets());
                bytes[LABEL + 16..].copy_from_slice(&address.scope_id().to_ne_bytes());
                inline::Record::new::<SOURCE>(bytes)
            }
        })
    }
}

impl AsRef<[u8]> for Source {
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref()
    }
}

/// One source with its optional retained segmentation capability.
#[repr(transparent)]
pub struct Combined(Either<Source, Segmented>);

type Segmented = inline::Record<SOURCE, inline::Field<HEADER>>;

impl AsRef<[u8]> for Combined {
    fn as_ref(&self) -> &[u8] {
        match &self.0 {
            Either::Left(source) => source.as_ref(),
            Either::Right(control) => control.as_ref(),
        }
    }
}

impl source::Source for Backend {
    type Control = Source;
    type Combined = Combined;

    fn compose(source: Source, gso: Option<Control>) -> Combined {
        Combined(match gso {
            Some(gso) => Either::Right(gso.0.join(source.0)),
            None => Either::Left(source),
        })
    }

    fn release(control: Combined) -> (Source, Option<Control>) {
        match control.0 {
            Either::Left(source) => (source, None),
            Either::Right(control) => {
                let (field, source) = control.into_parts();
                (Source(source), Some(Control(field)))
            }
        }
    }
}

pub(super) fn attach(
    socket: BorrowedFd<'_>,
    code: &[libc::sock_filter],
    op: Operation,
) -> Result<(), Error> {
    let program = libc::sock_fprog {
        len: code.len() as u16,
        filter: code.as_ptr().cast_mut(),
    };
    let option = match op {
        Operation::Program => libc::SO_ATTACH_REUSEPORT_CBPF,
        Operation::Filter => libc::SO_ATTACH_FILTER,
    };
    // SAFETY: the bounded instruction array and its descriptor remain borrowed
    // until setsockopt returns zero or -1 with this thread's errno.
    unsafe {
        kernel::raw::Status::new(libc::setsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            option,
            ptr::from_ref(&program).cast(),
            mem::size_of_val(&program) as libc::socklen_t,
        ))
        .try_zero::<Backend, Errno>()
    }
    .map_err(|errno| Error {
        operation: op,
        errno,
    })
}

const _: () = {
    assert!(mem::size_of::<Permit>() == 0);
    assert!(mem::size_of::<libc::cmsghdr>() == HEADER);
    assert!(mem::offset_of!(libc::cmsghdr, cmsg_len) == 0);
    assert!(mem::offset_of!(libc::cmsghdr, cmsg_level) == mem::size_of::<usize>());
    assert!(mem::offset_of!(libc::cmsghdr, cmsg_type) == HEADER - mem::size_of::<libc::c_int>());
    assert!(HEADER == mem::size_of::<usize>() + 2 * mem::size_of::<libc::c_int>());
    assert!(mem::offset_of!(Control, 0) == 0);
    assert!(mem::size_of::<Control>() == SPACE);
    assert!(mem::size_of::<Control>() == 24);
    assert!(mem::align_of::<Control>() == 8);
    assert!(mem::size_of::<Option<Control>>() == 24);
    assert!(mem::align_of::<Control>() >= mem::align_of::<libc::cmsghdr>());
    assert!(mem::size_of::<libc::in_pktinfo>() == 12);
    assert!(mem::size_of::<libc::in_addr>() == 4);
    assert!(mem::offset_of!(libc::in_addr, s_addr) == 0);
    assert!(mem::size_of::<libc::in6_pktinfo>() == 20);
    assert!(LABEL == 8);
    assert!(mem::offset_of!(libc::in6_pktinfo, ipi6_addr) == 0);
    assert!(mem::offset_of!(libc::in6_addr, s6_addr) == 0);
    assert!(mem::offset_of!(libc::in6_pktinfo, ipi6_ifindex) == 16);
    assert!(mem::align_of::<Source>() >= mem::align_of::<libc::in_pktinfo>());
    assert!(mem::align_of::<Source>() >= mem::align_of::<libc::in6_pktinfo>());
    assert!(mem::size_of::<Source>() == 40);
    assert!(mem::size_of::<inline::Field<HEADER>>() == SPACE);
    assert!(mem::size_of::<Segmented>() == SPACE + mem::size_of::<Source>());
};

#[derive(Clone, Copy)]
pub struct Batch;

impl accept::Batch for Backend {
    type Select<Enabled, Disabled> = Enabled;
    type Request<'a> = Borrowed<'a>;
    type Permit = Batch;

    fn batch() -> Option<Batch> {
        Some(Batch)
    }

    fn accept(
        _: Batch,
        listener: BorrowedFd<'_>,
        peer: addr::Output<'_>,
    ) -> Result<OwnedFd, Errno> {
        let (address, length) = peer.into_parts();
        // SAFETY: accept4 borrows the listener and only writes the exclusive peer output.
        unsafe {
            let raw = libc::accept4(listener.as_raw_fd(), address, length, libc::SOCK_CLOEXEC);
            let value = kernel::raw::Status::new(raw).try_value::<Backend, Errno>()?;
            Ok(OwnedFd::from_raw_fd(value.get()))
        }
    }

    fn poll(_: Batch, listener: BorrowedFd<'_>) -> Borrowed<'_> {
        controls::poll::<false>(register::Source::new(
            listener,
            register::Interest::Readable,
        ))
    }

    fn recv(_: Batch, stream: BorrowedFd<'_>) -> Borrowed<'_> {
        Borrowed::new(sq::Entry::recv::<GROUP>(stream.into()))
    }

    fn send_msg<'a>(_: Batch, stream: BorrowedFd<'a>, msg: msg::Message<'a>) -> Borrowed<'a> {
        Borrowed::new(sockets::send_msg(stream.into(), msg))
    }

    fn shutdown(_: Batch, stream: BorrowedFd<'_>) -> Borrowed<'_> {
        Borrowed::new(sockets::shutdown(stream.into(), socket::How::WRITE))
    }
}
