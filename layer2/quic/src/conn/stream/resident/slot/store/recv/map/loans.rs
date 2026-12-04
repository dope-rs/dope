use crate::conn::stream::resident::slot::store::recv::map::Handle;
use crate::stream::Recv;
use std::num::NonZero;

/// The delivered owner and the occupied epoch charged for its bytes.
pub(in crate::conn) struct Held<B: Recv> {
    pub(super) buffer: B,
    pub(super) handle: Handle,
    pub(super) bytes: usize,
}

impl<B: Recv> Held<B> {
    pub(in crate::conn) fn into_parts(self) -> (B, Credit) {
        (
            self.buffer,
            Credit {
                handle: self.handle,
                bytes: self.bytes,
            },
        )
    }

    pub(in crate::conn) const fn len(&self) -> usize {
        self.bytes
    }
}

impl<B: Recv> AsRef<[u8]> for Held<B> {
    fn as_ref(&self) -> &[u8] {
        self.buffer.as_ref()
    }
}

/// An affine balance derived only from a delivered owner or an existing balance.
#[derive(Debug)]
pub(in crate::conn) struct Credit {
    pub(in crate::conn::stream) handle: Handle,
    pub(in crate::conn::stream) bytes: usize,
}

impl Credit {
    pub(in crate::conn) const fn len(&self) -> usize {
        self.bytes
    }

    pub(in crate::conn) fn take_prefix(&mut self, bytes: NonZero<usize>) -> Option<Self> {
        let bytes = bytes.get();
        let remain = self.bytes.checked_sub(bytes)?;
        self.bytes = remain;
        Some(Self {
            handle: self.handle,
            bytes,
        })
    }

    pub(in crate::conn) fn try_merge(&mut self, other: Self) -> Result<(), Self> {
        self.try_admit(other).map(Merge::commit)
    }

    pub(in crate::conn) fn try_admit(&mut self, incoming: Self) -> Result<Merge<'_>, Self> {
        if self.handle != incoming.handle {
            return Err(incoming);
        }
        let Some(bytes) = self.bytes.checked_add(incoming.bytes) else {
            return Err(incoming);
        };
        Ok(Merge {
            target: self,
            incoming,
            bytes,
        })
    }
}

/// The original target and incoming reservation remain owned until commitment.
pub(in crate::conn) struct Merge<'target> {
    target: &'target mut Credit,
    incoming: Credit,
    bytes: usize,
}

impl Merge<'_> {
    pub(in crate::conn) const fn incoming_len(&self) -> usize {
        self.incoming.len()
    }

    pub(in crate::conn) fn into_input(self) -> Credit {
        self.incoming
    }

    pub(in crate::conn) fn commit(self) {
        self.target.bytes = self.bytes;
    }
}
