use std::{cell, marker, mem, net, num, os::fd};

use dope_sys::io::socket::{
    addr, gso, msg,
    route::{self, count},
};
use gso::{Mode, Source};
use o3::{
    base::num::bounded::Overflow,
    buffer::{bytes::bounded, resident::Budget},
    mem::Rejected,
};

use crate::{
    Backend,
    driver::result,
    io::{Received, transfer},
};

mod decoded;
mod error;
mod group;
pub mod payload;
mod sealed;
pub mod source;

pub use decoded::Decoded;
pub use error::Error;
pub use group::Group;
pub(crate) use sealed::Sealed;

pub trait Steering: Sealed {
    fn selection(self) -> (count::Count, Option<route::Plan>);
}

impl Steering for count::Count {
    fn selection(self) -> (count::Count, Option<route::Plan>) {
        (self, None)
    }
}

impl Steering for route::Plan {
    fn selection(self) -> (count::Count, Option<route::Plan>) {
        (self.count(), Some(self))
    }
}

/// Operating-system operation that failed while constructing a routed group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Operation {
    ReusePort,
    DontFragment,
    ProgramAttach,
    FilterAttach,
    Bind,
    SendBuffer,
}

/// Exact reason a received datagram frame could not produce a packet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cause {
    Frame {
        actual: usize,
        required: usize,
    },
    Name {
        actual: usize,
        capacity: usize,
    },
    Flags {
        actual: u32,
        payload: usize,
        stored: usize,
    },
    Payload {
        actual: usize,
        stored: usize,
    },
}

/// Exact submission, native or frame failure at the datagram receive boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReceiveError {
    Submit(result::SubmitError),
    Socket(crate::Errno),
    Address(addr::Error),
    Rejected(Cause),
    Truncated(Cause),
}

/// Rejected receive storage together with its exact decode cause.
type Failure<'d> = Rejected<Received<'d>, Cause>;

const _: () = assert!(mem::size_of::<Cause>() == 3 * mem::size_of::<usize>());
const _: () = assert!(mem::size_of::<Failure<'static>>() == 6 * mem::size_of::<usize>());

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct GsoLimits(<<Backend as Source>::Mode as Mode>::Capability);

/// A nonempty GSO packet count with the minimum required for segmentation.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Segments(num::NonZero<u16>);

impl Segments {
    const fn from_count(count: u16) -> Self {
        Self(num::NonZero::<u16>::MIN.saturating_add(count.saturating_sub(2)))
    }

    pub const fn count(self) -> usize {
        self.0.get().saturating_add(1) as usize
    }
}

/// Exact admission failure before an owner acquires a native GSO proof.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GsoError {
    Unavailable,
    Shape(Shape),
}

/// Exact reason a GSO segment layout could not be proven valid.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    Segments {
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    Transfer(Overflow<{ bounded::MAX as u32 }>),
    Batch {
        actual: transfer::Len,
        maximum: transfer::Len,
    },
}

impl<M: Mode> GsoLimits
where
    Backend: Source<Mode = M>,
{
    const NATIVE: Option<Self> = match M::CAPABILITY {
        Some(cap) => Some(Self(cap)),
        None => None,
    };

    /// Mechanical array capacity required by the backend's fixed GSO bound.
    pub fn capacity(self) -> Segments {
        Segments::from_count(M::segments(self.0).get() as u16)
    }

    /// Maximum payload bytes admitted by the backend's fixed GSO bound.
    pub fn max_bytes(self) -> transfer::Len {
        transfer::Len::prefix(M::max_bytes(self.0).into_usize(), transfer::Len::MAX)
    }
}

pub const GSO_LIMITS: Option<GsoLimits> = GsoLimits::NATIVE;

pub struct GsoSegment {
    size: num::NonZero<u16>,
    gso: <<Backend as Source>::Mode as Mode>::Capability,
}

#[repr(transparent)]
pub struct GsoControl(<Backend as Source>::Mode);

impl<M: Mode> GsoControl
where
    Backend: Source<Mode = M>,
{
    pub fn new(segment: GsoSegment) -> Self {
        let GsoSegment { size, gso } = segment;
        Self(M::control(gso, size))
    }

    pub fn into_segment(self) -> GsoSegment {
        let (gso, size) = M::release(self.0);
        GsoSegment { size, gso }
    }
}

impl GsoControl {
    pub fn attach<'a>(&'a mut self, message: &mut msg::Builder<'a>) {
        message.control(Mode::bytes(&mut self.0));
    }
}

/// One affine socket lease from an installed routed group.
pub struct Lease<'g> {
    socket: fd::BorrowedFd<'g>,
    local: &'g net::SocketAddr,
    thread: marker::PhantomData<cell::Cell<()>>,
}

impl<'g> Lease<'g> {
    pub const fn local_addr(&self) -> net::SocketAddr {
        *self.local
    }

    pub fn reborrow(&mut self) -> Lease<'_> {
        Lease {
            socket: self.socket,
            local: self.local,
            thread: self.thread,
        }
    }

    pub fn shorten<'a>(self) -> Lease<'a>
    where
        'g: 'a,
    {
        self
    }

    pub(crate) fn into_parts(self) -> (fd::BorrowedFd<'g>, net::SocketAddr) {
        let local = self.local_addr();
        (self.socket, local)
    }
}

const _: () = {
    assert!(mem::size_of::<Lease<'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::align_of::<Lease<'static>>() == mem::align_of::<usize>());
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Residency {
    capacity: Capacity,
    resident: Resident,
}

impl From<&Budget<'_>> for Residency {
    fn from(budget: &Budget<'_>) -> Self {
        Self {
            capacity: Capacity(budget.capacity()),
            resident: Resident(budget.resident()),
        }
    }
}

impl Residency {
    pub const fn capacity(self) -> Capacity {
        self.capacity
    }

    pub const fn resident(self) -> Resident {
        self.resident
    }
}

const _: () = assert!(mem::size_of::<Residency>() == 2 * mem::size_of::<usize>());

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct Capacity(usize);

impl Capacity {
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    pub const fn into_raw(self) -> usize {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct Resident(usize);

impl Resident {
    pub const ZERO: Self = Self(0);

    pub const fn into_raw(self) -> usize {
        self.0
    }
}
