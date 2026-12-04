use std::{mem, net, num};

use crate::io::{socket, transfer};

/// Failure to represent a requested datagram payload in one backend slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Empty {
        actual: u32,
        minimum: u32,
    },
    TooLarge {
        payload: u32,
        prefix: u32,
        actual: u64,
        maximum: u32,
    },
}

/// Failure to fit one nonempty payload and its prefix in an ordinary UDP datagram.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExtentError {
    Overflow {
        payload: num::NonZero<usize>,
        prefix: usize,
    },
    TooLarge {
        actual: num::NonZero<usize>,
        maximum: num::NonZero<u16>,
    },
}

pub const IPV4: num::NonZero<u16> = num::NonZero::<u16>::MIN.saturating_add(65_506);
pub const IPV6: num::NonZero<u16> = num::NonZero::<u16>::MIN.saturating_add(65_526);

/// Physical UDP payload bounds for the destination address.
pub trait Wire {
    fn maximum(self) -> num::NonZero<u16>;
    fn try_extent(
        self,
        payload: num::NonZero<usize>,
        prefix: usize,
    ) -> Result<num::NonZero<u16>, ExtentError>;
}

impl Wire for net::SocketAddr {
    fn maximum(self) -> num::NonZero<u16> {
        match self {
            Self::V6(address) if address.ip().to_ipv4_mapped().is_none() => IPV6,
            _ => IPV4,
        }
    }

    fn try_extent(
        self,
        payload: num::NonZero<usize>,
        prefix: usize,
    ) -> Result<num::NonZero<u16>, ExtentError> {
        let actual = payload
            .checked_add(prefix)
            .ok_or(ExtentError::Overflow { payload, prefix })?;
        let maximum = self.maximum();
        if actual.get() > usize::from(maximum.get()) {
            return Err(ExtentError::TooLarge { actual, maximum });
        }
        Ok(num::NonZero::<u16>::MIN.saturating_add(actual.get() as u16 - 1))
    }
}

/// Slot length that guarantees one payload byte on every backend.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct Len(num::NonZero<u32>);

impl Len {
    /// Common ceiling: io_uring UAPI fields plus backend socket-address storage.
    const PREFIX: u32 = (4 * mem::size_of::<u32>() + socket::Addr::STORAGE_CAPACITY) as u32;

    pub const fn fixed<const BYTES: u32>() -> Self {
        const {
            assert!(BYTES != 0);
            assert!((Self::PREFIX as u64 + BYTES as u64) <= transfer::MAX_BYTES as u64);
        }
        Self(num::NonZero::<u32>::MIN.saturating_add(Self::PREFIX + BYTES - 1))
    }

    pub(crate) const fn nonzero(self) -> num::NonZero<u32> {
        self.0
    }
}

impl From<num::NonZero<u16>> for Len {
    fn from(payload: num::NonZero<u16>) -> Self {
        const { assert!(Len::PREFIX + u16::MAX as u32 <= transfer::MAX_BYTES as u32) };
        Self(num::NonZero::<u32>::from(payload).saturating_add(Self::PREFIX))
    }
}

impl TryFrom<u32> for Len {
    type Error = Error;

    fn try_from(payload: u32) -> Result<Self, Self::Error> {
        if payload == 0 {
            return Err(Error::Empty {
                actual: payload,
                minimum: 1,
            });
        }
        let actual = Self::PREFIX as u64 + payload as u64;
        if actual > transfer::MAX_BYTES as u64 {
            return Err(Error::TooLarge {
                payload,
                prefix: Self::PREFIX,
                actual,
                maximum: transfer::MAX_BYTES as u32,
            });
        }
        Ok(Self(
            num::NonZero::<u32>::MIN.saturating_add(actual as u32 - 1),
        ))
    }
}

const _: () = assert!(mem::size_of::<Len>() == mem::size_of::<u32>());
