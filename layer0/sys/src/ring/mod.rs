use std::num;

mod inbound;
mod packet;
pub mod raw;
mod refuse;
pub mod soft;
mod transfer;

pub use inbound::Inbound;
pub use packet::Packet;
pub use refuse::Refuse;
pub use transfer::Transfer;

/// bytes in io_uring_recvmsg_out for the three lengths and flags
pub const WORDS: usize = 4 * size_of::<u32>();
/// bytes reserved for the sender's address
pub const NAME: usize = size_of::<libc::sockaddr_in6>();
/// byte offset of the payload in a multishot recvmsg buffer
pub const HEAD: usize = WORDS + NAME;

/// no room left
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Full;

/// the depth of a queue, a power of two
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct Depth(num::NonZeroU32);

impl Depth {
    pub const fn fixed<const N: usize>() -> Self {
        const {
            assert!(N.is_power_of_two() && N <= 1 << 31);
            Self(num::NonZeroU32::MIN.saturating_add(N as u32 - 1))
        }
    }

    pub const fn get(self) -> num::NonZeroU32 {
        self.0
    }

    pub const fn bytes<T>(self) -> usize {
        const { assert!(size_of::<T>() > 0 && size_of::<T>() <= isize::MAX as usize >> 31) }
        self.0.get() as usize * size_of::<T>()
    }

    pub const fn mask(self) -> u32 {
        self.0.get() - 1
    }
}

/// the sizes of a ring
#[derive(Clone, Copy, Debug)]
pub struct Plan {
    pub entries: Depth,
    pub returns: Depth,
    /// file slots: one for each listener, one for `Worker::watch`, and `NEED + MORE` of every kind on the worker
    pub files: num::NonZeroU32,
}
