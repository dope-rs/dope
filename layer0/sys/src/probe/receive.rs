use o3::base::num::bounded;

use crate::io::{reactor::complete::message, socket::addr};

/// The two multishot receive contracts checked on one canary session.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Mode {
    Data,
    Message,
}

/// Fixed-file installation failed before any receive was submitted.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Install<E> {
    pub mode: Mode,
    pub error: E,
}

/// A capability probe sent a different number of bytes than requested.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Partial {
    actual: usize,
    expected: usize,
}

impl Partial {
    pub const fn classify(actual: usize, expected: usize) -> Option<Self> {
        if actual == expected {
            None
        } else {
            Some(Self { actual, expected })
        }
    }
}

/// Exact failure from sending one probe payload.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Send {
    Syscall(crate::Errno),
    Partial(Partial),
}

/// A capability probe received a different payload or a non-loopback peer.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Corrupt;

/// Native framing and address failures retain their original evidence.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Failure<C, L> {
    Payload(Corrupt),
    Frame(message::Error<C, L>),
    Truncated,
    Address(addr::Error),
}

/// Verifies probe data while borrowing the native frame only for this call.
pub trait Receive {
    type Capacity: Copy + Eq + Into<bounded::U64<0, { u64::MAX }>>;
    type Length: Copy + Eq + Into<bounded::U64<0, { u64::MAX }>>;

    fn bytes(actual: &[u8], want: &[u8]) -> Result<(), Corrupt>;

    fn message(bytes: &[u8], want: &[u8]) -> Result<(), Failure<Self::Capacity, Self::Length>>;
}
