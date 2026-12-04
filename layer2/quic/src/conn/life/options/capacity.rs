use std::{marker, mem, num::NonZero};

use crate::conn::{self, life::options::Invalid};

pub trait Role {
    const MIN: NonZero<u16>;

    fn invalid(actual: usize) -> Invalid;
}

pub enum Packet {}

pub enum Crypto {}

pub enum Control {}

pub enum Stream {}

impl Role for Packet {
    const MIN: NonZero<u16> = NonZero::<u16>::MIN.saturating_add(1);

    fn invalid(actual: usize) -> Invalid {
        Invalid::PacketJournal {
            actual,
            minimum: Self::MIN.get() as usize,
            maximum: u16::MAX as usize,
        }
    }
}

impl Role for Crypto {
    const MIN: NonZero<u16> = NonZero::<u16>::MIN;

    fn invalid(actual: usize) -> Invalid {
        Invalid::CryptoJournal {
            actual,
            minimum: Self::MIN.get() as usize,
            maximum: u16::MAX as usize,
        }
    }
}

impl Role for Control {
    const MIN: NonZero<u16> =
        NonZero::<u16>::MIN.saturating_add(conn::PACKET_CONTROL_CAPACITY as u16 * 2 - 1);

    fn invalid(actual: usize) -> Invalid {
        Invalid::ControlJournal {
            actual,
            minimum: Self::MIN.get() as usize,
            maximum: u16::MAX as usize,
        }
    }
}

impl Role for Stream {
    const MIN: NonZero<u16> =
        NonZero::<u16>::MIN.saturating_add(conn::RECOVERY_STREAM_LIMIT as u16 * 2 - 1);

    fn invalid(actual: usize) -> Invalid {
        Invalid::StreamJournal {
            actual,
            minimum: Self::MIN.get() as usize,
            maximum: u16::MAX as usize,
        }
    }
}

/// Exact, role-bound journal capacity promoted at configuration.
#[repr(transparent)]
pub struct Capacity<R: Role>(NonZero<u16>, marker::PhantomData<fn(R) -> R>);

impl<R: Role> Capacity<R> {
    pub const fn constant<const N: usize>() -> Self {
        const { assert!(N >= R::MIN.get() as usize && N <= u16::MAX as usize) }
        Self(
            NonZero::<u16>::MIN.saturating_add(N as u16 - 1),
            marker::PhantomData,
        )
    }

    pub(in crate::conn) const fn get(self) -> u16 {
        self.0.get()
    }

    pub(in crate::conn) const fn as_u32(&self) -> u32 {
        self.0.get() as u32
    }
}

impl<R: Role> TryFrom<usize> for Capacity<R> {
    type Error = Invalid;

    fn try_from(actual: usize) -> Result<Self, Invalid> {
        if let Ok(value) = u16::try_from(actual)
            && let Some(value) = NonZero::new(value)
            && value >= R::MIN
        {
            return Ok(Self(value, marker::PhantomData));
        }
        Err(R::invalid(actual))
    }
}

impl Capacity<Packet> {
    pub(in crate::conn) const fn crypto_epoch(self) -> Self {
        const CEILING: NonZero<u16> = NonZero::<u16>::MIN.saturating_add(127);
        Self(
            if self.get() < CEILING.get() {
                self.0
            } else {
                CEILING
            },
            marker::PhantomData,
        )
    }
}

impl<R: Role> Clone for Capacity<R> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<R: Role> Copy for Capacity<R> {}

#[derive(Clone, Copy)]
pub struct Capacities {
    pub packet: Capacity<Packet>,
    pub crypto: Capacity<Crypto>,
    pub control: Capacity<Control>,
    pub stream: Capacity<Stream>,
}

impl Default for Capacities {
    fn default() -> Self {
        Self {
            packet: Capacity::constant::<{ conn::PACKET_JOURNAL_CAPACITY }>(),
            crypto: Capacity::constant::<{ conn::CRYPTO_JOURNAL_CAPACITY }>(),
            control: Capacity::constant::<{ conn::CONTROL_JOURNAL_CAPACITY }>(),
            stream: Capacity::constant::<{ conn::STREAM_JOURNAL_CAPACITY }>(),
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Capacity<Packet>>() == mem::size_of::<u16>());
    assert!(mem::size_of::<Option<Capacity<Crypto>>>() == mem::size_of::<u16>());
    assert!(mem::size_of::<Capacities>() == 4 * mem::size_of::<u16>());
    assert!(!mem::needs_drop::<Capacities>());
};
