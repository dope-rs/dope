use crate::queue::{self, sealed::rows};
use dope_sys::{kernel, ring};

/// a power of two, from 2 KiB to 1 GiB
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Bound(u8);

/// how much the kernel may hold of a connection; it counts twice the size, and keeps to it from then on
#[derive(Clone, Copy, Debug)]
pub enum Set {
    /// received, and not read
    Come(Bound),
    /// the window that the peer is told of
    Open(Bound),
    /// sent, and not taken
    Gone(Bound),
}

/// asks how many bytes the peer has not taken
pub enum Untaken {}

const LEAST: u32 = 11;
const COUNT: usize = 20;

/// the kernel reads a value when it takes the request, so none of them ever moves
static SIZES: [libc::c_int; COUNT] = {
    let mut sizes = [0; COUNT];
    let mut at = 0;
    while at < COUNT {
        sizes[at] = 1 << (LEAST + at as u32);
        at += 1;
    }
    sizes
};

impl Bound {
    /// what an accepted connection may hold until it has a loan
    pub const FIRST: Self = Self::of(8 << 10);
    /// less than any system lets a socket have
    pub const LEAST: Self = Self(0);

    /// the least that holds `bytes`
    pub const fn of(bytes: u32) -> Self {
        let bits = bytes.saturating_sub(1).checked_ilog2();
        let bits = match bits {
            Some(bits) => bits + 1,
            None => 0,
        };
        let most = COUNT as u32 - 1;
        let at = bits.saturating_sub(LEAST);
        Self(if at < most { at } else { most } as u8)
    }

    pub const fn get(self) -> u32 {
        1 << (LEAST + self.0 as u32)
    }

    fn value(self) -> &'static libc::c_int {
        &SIZES[usize::from(self.0)]
    }
}

impl Set {
    /// the option's level and name, and its value
    pub(in crate::queue) fn option(self) -> ([libc::c_int; 2], &'static libc::c_int) {
        use libc::{IPPROTO_TCP, SO_RCVBUF, SO_SNDBUF, SOL_SOCKET};
        match self {
            Self::Come(size) => ([SOL_SOCKET, SO_RCVBUF], size.value()),
            Self::Open(size) => ([IPPROTO_TCP, WINDOW], size.value()),
            Self::Gone(size) => ([SOL_SOCKET, SO_SNDBUF], size.value()),
        }
    }
}

/// TCP_WINDOW_CLAMP
const WINDOW: libc::c_int = 10;

impl rows::Kind for Untaken {
    const OP: u8 = ring::raw::COMMAND;
    type Args<'a> = ();
    type To<'d> = queue::Slot<'d>;
    type Reply = Result<u32, kernel::Error>;

    fn entry((): (), slot: queue::Slot<'_>) -> ring::raw::Entry {
        use dope_sys::ring::raw::UNTAKEN;
        ring::raw::Entry {
            offset: UNTAKEN,
            ..slot.entry(ring::raw::COMMAND)
        }
    }

    fn reply(row: rows::Row) -> Self::Reply {
        row.0.count()
    }
}
