use std::os::fd;

use crate::{
    reactor::{read, retry},
    table::{self, change},
};
use dope_sys::{Errno, io::reactor::complete::flags::Flow};
use o3::{base::num::bounded, buffer::bytes::bounded::MAX};

use crate::ring::Slot;

const LIMIT: u32 = 1 << 24;
type Bound = bounded::raw::U32<1, LIMIT>;
type Length = bounded::raw::U32<0, { MAX as u32 }>;

type Capacity = bounded::raw::U32<0, LIMIT>;

#[derive(Clone, Copy)]
pub(crate) struct Layout(Capacity, Capacity);

impl Layout {
    pub(crate) fn try_new(files: Bound, range: Option<Bound>) -> Result<Self, Errno> {
        let accepted = match range {
            None => Capacity::exact::<0>(),
            Some(end) => end.abs_diff(Bound::exact::<1>()),
        };
        if accepted.get() >= files.get() {
            return Err(Errno::INVALID_ARGUMENT);
        }
        Ok(Self(files.widen(), accepted))
    }
}

impl From<Layout> for (Capacity, Capacity) {
    fn from(layout: Layout) -> Self {
        (layout.0, layout.1)
    }
}

pub(crate) struct Accepted(u32);

impl TryFrom<(u32, Capacity)> for Accepted {
    type Error = Errno;

    fn try_from((index, end): (u32, Capacity)) -> Result<Self, Errno> {
        if index >= end.get() {
            return Err(Errno::INVALID_ARGUMENT);
        }
        Ok(Self(index))
    }
}

impl From<Accepted> for u32 {
    fn from(accepted: Accepted) -> Self {
        accepted.0
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Slots {}

impl change::Slots for Slots {
    type Index = u32;
    type Physical = Slot;
    type Capacity = Capacity;
    type Data = usize;
}

impl table::Slots for Slots {
    type Layout = Layout;
    type Owned = Slot;
    type Accepted = Accepted;
    type Missing = Errno;

    fn excludes(capacity: Capacity, index: u32) -> Option<Errno> {
        (index >= capacity.get()).then_some(Errno::INVALID_ARGUMENT)
    }

    fn backing(_: u32) -> Errno {
        Errno::PROTOCOL
    }

    fn vacant(_: u32) -> Errno {
        Errno::BAD_DESCRIPTOR
    }

    fn replaced(index: u32, _: fd::RawFd, _: fd::RawFd) -> Errno {
        Self::vacant(index)
    }
}

impl read::Context for Slots {
    type Slots = Self;
    type Key = usize;
    type Datagram = crate::sealed::Datagram;
    type Peer = crate::sealed::Peer;
    type Flow = Flow;
    type Operation = ();

    const ACCEPT: () = ();
    const RECV: () = ();
    const MESSAGE: () = ();
}

impl retry::Context for Slots {
    type Slots = Self;
    type Key = usize;
    type Operation = ();
    type Hold = ();
    type Extent = ();
    type Outcome = Result<Length, Errno>;
    type Unit = Result<(), Errno>;

    const SEND: () = ();
    const CONNECT: () = ();

    fn sent(result: Result<Length, Errno>) -> Self::Outcome {
        result
    }

    fn connected(result: Result<(), Errno>) -> Self::Unit {
        result
    }
}
