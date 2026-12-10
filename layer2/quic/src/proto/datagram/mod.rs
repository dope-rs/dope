use dope::core::io::datagram::payload;
use o3::buffer::{self, pool};
use pool::{borrowed, state};
use std::num::NonZero;

use crate::conn;

pub mod batch;
mod size;

pub(crate) use size::Size;

pub struct Arena {
    pool: pool::Pool<state::Initialized>,
}

/// An exclusive packet slot borrowed from its arena.
#[must_use = "a pooled QUIC datagram packet owns one exclusive arena slot"]
pub struct Packet<'pool> {
    pub(crate) lease: borrowed::Slice<'pool>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Full;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Full(Full),
    Extent(payload::ExtentError),
    Storage(borrowed::Error),
    Maximum {
        bytes: usize,
        maximum: usize,
    },
    Resident {
        required: NonZero<usize>,
        maximum: usize,
    },
}

/// Protected wire bytes retaining their original arena slot until consumed.
pub struct Sealed<'pool> {
    pub(crate) lease: borrowed::Slice<'pool>,
}

impl Arena {
    pub const fn payload_max(bytes: usize, cid: usize) -> Option<usize> {
        let Some(overhead) = cid.checked_add(conn::MAX_PACKET_NUMBER_LEN as usize) else {
            return None;
        };
        let Some(overhead) = overhead.checked_add(conn::TAG_LEN + 2) else {
            return None;
        };
        bytes.checked_sub(overhead)
    }

    pub fn try_new(slots: usize, bytes: usize) -> Result<Self, pool::CreateError> {
        let pool = pool::Pool::try_new(slots, bytes)?;
        Ok(Self { pool })
    }

    pub fn try_acquire(&self, payload: usize) -> Result<Packet<'_>, Error> {
        Ok(Packet {
            lease: self.acquire(payload)?,
        })
    }

    fn acquire<const SUFFIX: usize>(
        &self,
        payload: usize,
    ) -> Result<borrowed::Slice<'_, SUFFIX>, Error> {
        borrowed::Source::try_new(&self.pool, payload, conn::TAG_LEN)
            .map_err(Error::Storage)?
            .acquire()
            .ok_or(Error::Full(Full))
    }

    /// Acquires one exact payload and lends its fixed extent before publishing the packet.
    pub fn try_with<const N: usize>(
        &self,
        write: impl FnOnce(&mut [u8; N]),
    ) -> Result<Packet<'_>, Error> {
        let mut lease = self.acquire::<N>(N)?;
        write(lease.split_mut().1);
        Ok(Packet {
            lease: lease.into_whole(),
        })
    }

    pub fn available(&self) -> usize {
        self.pool.available()
    }

    pub fn slots(&self) -> usize {
        self.pool.slots()
    }
}

impl Packet<'_> {
    pub fn payload(&self) -> &[u8] {
        self.lease.as_slice()
    }

    pub fn payload_mut(&mut self) -> &mut [u8] {
        self.lease.as_mut_slice()
    }

    pub fn truncate(&mut self, len: usize) {
        self.lease.truncate(len);
    }

    pub fn len(&self) -> usize {
        self.lease.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl AsRef<[u8]> for Packet<'_> {
    fn as_ref(&self) -> &[u8] {
        self.lease.as_slice()
    }
}

impl buffer::Residency for Packet<'_> {
    fn resident(&self) -> usize {
        self.lease.resident()
    }
}

impl Sealed<'_> {
    pub fn as_slice(&self) -> &[u8] {
        self.lease.as_slice()
    }
}

impl AsRef<[u8]> for Sealed<'_> {
    fn as_ref(&self) -> &[u8] {
        self.lease.as_slice()
    }
}

impl buffer::Residency for Sealed<'_> {
    fn resident(&self) -> usize {
        self.lease.resident()
    }
}

const _: () = {
    assert!(size_of::<Sealed<'static>>() == size_of::<borrowed::Slice<'static>>());
    assert!(align_of::<Sealed<'static>>() == align_of::<borrowed::Slice<'static>>());
    assert!(size_of::<Packet<'static>>() == 3 * size_of::<usize>());
    assert!(size_of::<dope::core::io::datagram::payload::ExtentError>() == 3 * size_of::<usize>());
    assert!(size_of::<Error>() == 4 * size_of::<usize>());
    assert!(size_of::<Result<Packet<'static>, Error>>() == 4 * size_of::<usize>());
};

// SAFETY: the sealed packet retains its immutable arena extent and original borrow.
unsafe impl buffer::raw::Source for Sealed<'_> {}
