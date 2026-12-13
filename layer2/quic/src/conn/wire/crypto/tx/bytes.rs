use crate::conn::wire::crypto::tx::sealed::space::Space;
use crate::{
    conn::{
        self,
        wire::{self, tls},
    },
    wire::varint,
};
use o3::depot::array::Index;
use rustls::quic;
use std::{mem, num::NonZero};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Crypto {
    offset: u64,
    len: NonZero<u32>,
    pub(super) carriers: u16,
}

impl Crypto {
    pub(super) const fn offset(self) -> u64 {
        self.offset
    }

    pub(super) const fn len(self) -> usize {
        self.len.get() as usize
    }

    pub(super) fn end(self) -> u64 {
        self.offset + self.len.get() as u64
    }

    pub(super) fn split(self, max: usize) -> Option<(Self, Option<Self>)> {
        let len = NonZero::new(max.min(self.len()) as u32)?;
        let prefix = Self {
            offset: self.offset,
            len,
            carriers: 1,
        };
        let suffix = NonZero::new(self.len.get() - len.get()).map(|len| Self {
            offset: prefix.end(),
            len,
            carriers: 0,
        });
        Some((prefix, suffix))
    }
}

/// Unique owner of all outbound TLS bytes and their epoch-local offsets.
pub(in crate::conn::wire) struct Store {
    spaces: [Space; 3],
    spare: Vec<u8>,
}

impl Store {
    /// Native output consumes TLS state. A rejected suffix is unpublished and
    /// the caller must fail the handshake before exposing returned key changes.
    pub(in crate::conn::wire) fn try_write(
        &mut self,
        epoch: conn::Epoch,
        state: &mut quic::Connection,
    ) -> Result<Option<quic::KeyChange>, wire::Tls> {
        let space = epoch.bind_mut(&mut self.spaces);
        space.compact();
        if space.bytes.is_empty() && self.spare.capacity() > space.bytes.capacity() {
            mem::swap(&mut space.bytes, &mut self.spare);
        }
        let start = space.bytes.len();
        let offset = varint::VarInt::MAX
            .saturating_sub(space.stored)
            .saturating_sub(start as u64);
        let room = (tls::MAX_CRYPTO_BYTES - start).min(offset.min(usize::MAX as u64) as usize);
        let change = state.write_hs(&mut space.bytes);
        let actual = space.bytes.len() - start;
        if actual > room {
            space.bytes.truncate(start);
            return Err(wire::Tls::Output {
                epoch,
                actual,
                available: room,
            });
        }
        Ok(change)
    }

    pub(super) fn new() -> Self {
        Self {
            spaces: [const { Space::new() }; 3],
            spare: Vec::new(),
        }
    }

    pub(super) fn has_unsent(&self, epoch: conn::Epoch) -> bool {
        let space = epoch.bind(&self.spaces);
        space.next_unsent < space.end_offset()
    }

    pub(super) fn peek_unsent(&self, epoch: conn::Epoch) -> Option<Crypto> {
        let space = epoch.bind(&self.spaces);
        let len = space.end_offset().checked_sub(space.next_unsent)? as u32;
        Some(Crypto {
            offset: space.next_unsent,
            len: NonZero::new(len)?,
            carriers: 0,
        })
    }

    pub(super) fn slice(&self, epoch: conn::Epoch, record: Crypto) -> Option<&[u8]> {
        let space = epoch.bind(&self.spaces);
        let start = space.index(record.offset())?;
        let end = start.checked_add(record.len())?;
        space.bytes.get(start..end)
    }

    pub(super) fn advance(&mut self, route: Index<3>, record: Crypto) {
        route.get_mut(&mut self.spaces).next_unsent = record.end();
    }

    pub(super) fn reclaim_to(&mut self, epoch: conn::Epoch, offset: u64) {
        epoch.bind_mut(&mut self.spaces).reclaim_to(epoch, offset);
    }

    pub(super) fn discard(&mut self, epoch: conn::Epoch) {
        let space = epoch.bind_mut(&mut self.spaces);
        let mut bytes = space.take();
        if epoch == conn::Epoch::Handshake {
            self.spare = Vec::new();
            let app = conn::Epoch::Application.bind_mut(&mut self.spaces);
            if app.bytes.is_empty() {
                app.bytes = Vec::new();
            }
        } else {
            bytes.clear();
            if bytes.capacity() > self.spare.capacity() {
                mem::swap(&mut bytes, &mut self.spare);
            }
        }
    }

    pub(super) fn retry(&mut self, epoch: conn::Epoch) {
        let space = epoch.bind_mut(&mut self.spaces);
        space.next_unsent = space.stored;
    }

    pub(in crate::conn::wire) fn is_empty(&self, epoch: conn::Epoch) -> bool {
        epoch.bind(&self.spaces).bytes.is_empty()
    }
}

const _: () = {
    assert!(usize::BITS <= u64::BITS);
    assert!(tls::MAX_CRYPTO_BYTES <= u32::MAX as usize);
};
