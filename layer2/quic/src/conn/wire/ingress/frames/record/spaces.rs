use std::{
    iter,
    mem::{self, MaybeUninit},
};

use o3::{alloc, buffer::storage::range::sparse};

use crate::conn::wire::tls::{self, MAX_CRYPTO_BYTES};
use crate::conn::{
    stream::state,
    wire::ingress::{events, frames},
};
use crate::{
    conn,
    stream::Recv,
    wire::{ranges, varint},
};

#[derive(Clone, Copy)]
enum Kind {
    Ignore,
    Direct,
    Reset,
    Buffered { insert: Insert, read: bool },
}

pub(super) struct CryptoRecord<'wire> {
    offset: varint::VarInt,
    data: &'wire [u8],
    step: Kind,
}

type Slots = [MaybeUninit<sparse::Span>; ranges::MAX];
type Shadow<'a> = sparse::Shadow<'a, MAX_CRYPTO_BYTES, { ranges::MAX }>;
type Fragment = sparse::Store<MAX_CRYPTO_BYTES, { ranges::MAX }>;
type Insert = sparse::Insert<MAX_CRYPTO_BYTES, { ranges::MAX }>;

fn exceeded(_: sparse::Error) -> conn::Error {
    conn::Error::CryptoBufferExceeded
}

pub(in crate::conn) struct Scratch {
    slots: Box<Slots>,
}

impl Scratch {
    pub(in crate::conn) fn try_new() -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: alloc::Global.try_fixed()?,
        })
    }
}

struct State {
    /// Native TLS owns message fragments; this cursor only orders CRYPTO bytes.
    next: u64,
    parts: Option<Fragment>,
}

pub(in crate::conn) struct Spaces([State; 3]);

pub(super) struct Cursor<'a> {
    next: &'a mut u64,
    parts: Option<&'a mut Fragment>,
}

impl Cursor<'_> {
    pub(super) fn read<
        B: Recv,
        I: Copy,
        F: Copy,
        E: events::Sink<I, F>,
        const DOMAIN: u8,
        const TRACKED: usize,
    >(
        &mut self,
        record: &CryptoRecord<'_>,
        protocol: &mut conn::Protocol<DOMAIN>,
        meta: &frames::PacketMeta,
        streams: &mut state::State<'_, B>,
        peer: &mut conn::PeerState<TRACKED>,
        observer: &mut events::Datagram<'_, I, F, E>,
    ) -> Result<(), conn::Error> {
        let msg = match record.step {
            Kind::Ignore => return Ok(()),
            Kind::Direct | Kind::Reset => record.data,
            Kind::Buffered { insert, read } => {
                let parts = self
                    .parts
                    .as_deref_mut()
                    .ok_or(conn::Error::CryptoBufferExceeded)?;
                parts.apply(insert, record.data).map_err(exceeded)?;
                if !read {
                    return Ok(());
                }
                parts.front().ok_or(conn::Error::CryptoBufferExceeded)?
            }
        };
        tls::read(protocol, meta, msg, streams, peer, observer)?;
        *self.next = self
            .next
            .checked_add(msg.len() as u64)
            .ok_or(conn::Error::CryptoBufferExceeded)?;
        if matches!(record.step, Kind::Reset | Kind::Buffered { .. }) {
            self.parts
                .as_deref_mut()
                .ok_or(conn::Error::CryptoBufferExceeded)?
                .consume(*self.next);
        }
        Ok(())
    }
}

pub(super) enum Failure {
    Connection(conn::Error),
    Allocation(alloc::Exhausted),
}

impl<'wire> CryptoRecord<'wire> {
    pub(super) const fn new(offset: varint::VarInt, data: &'wire [u8]) -> Self {
        Self {
            offset,
            data,
            step: Kind::Ignore,
        }
    }

    fn unread(&mut self, next: u64) -> Result<Option<u64>, conn::Error> {
        let offset = self.offset.get();
        let end = State::end(offset, self.data.len())?;
        if self.data.is_empty() || end <= next {
            self.step = Kind::Ignore;
            return Ok(None);
        }
        self.data = self
            .data
            .get(next.saturating_sub(offset) as usize..)
            .ok_or(conn::Error::CryptoBufferExceeded)?;
        Ok(Some(offset.max(next)))
    }

    fn stage(
        &mut self,
        offset: u64,
        next: &mut u64,
        shadow: &mut Shadow<'_>,
    ) -> Result<(), conn::Error> {
        if shadow.is_empty() && offset == *next {
            *next = State::end(*next, self.data.len())?;
            shadow.reset(*next);
            self.step = Kind::Reset;
            return Ok(());
        }
        let insert = shadow.stage(offset, self.data.len()).map_err(exceeded)?;
        let front = shadow.front_len(*next).map_err(exceeded)?;
        if let Some(len) = front {
            *next = next
                .checked_add(len)
                .ok_or(conn::Error::CryptoBufferExceeded)?;
            shadow.consume(*next);
        }
        self.step = Kind::Buffered {
            insert,
            read: front.is_some(),
        };
        Ok(())
    }
}

fn stage_rest<'rows, 'wire: 'rows>(
    next: &mut u64,
    shadow: &mut Shadow<'_>,
    records: impl Iterator<Item = &'rows mut CryptoRecord<'wire>>,
) -> Result<(), conn::Error> {
    for record in records {
        if let Some(offset) = record.unread(*next)? {
            record.stage(offset, next, shadow)?;
        }
    }
    Ok(())
}

impl State {
    const fn new() -> Self {
        Self {
            next: 0,
            parts: None,
        }
    }

    fn prepare<'state, 'rows, 'wire: 'rows>(
        &'state mut self,
        frames: impl IntoIterator<Item = &'rows mut CryptoRecord<'wire>>,
        scratch: &mut Scratch,
    ) -> Result<Cursor<'state>, Failure> {
        let mut frames = frames.into_iter();
        let mut next = self.next;
        if let Some(parts) = self.parts.as_ref() {
            if let Some(first) = frames.next() {
                let mut shadow = parts.shadow(&mut scratch.slots);
                stage_rest(&mut next, &mut shadow, iter::once(first).chain(frames))
                    .map_err(Failure::Connection)?;
            }
        } else {
            while let Some(record) = frames.next() {
                let Some(offset) = record.unread(next).map_err(Failure::Connection)? else {
                    continue;
                };
                if offset == next {
                    record.step = Kind::Direct;
                    next = Self::end(next, record.data.len()).map_err(Failure::Connection)?;
                    continue;
                }
                let mut shadow = Shadow::new(self.next, &mut scratch.slots);
                record
                    .stage(offset, &mut next, &mut shadow)
                    .map_err(Failure::Connection)?;
                stage_rest(&mut next, &mut shadow, frames).map_err(Failure::Connection)?;
                self.parts = Some(Fragment::try_new(self.next).map_err(Failure::Allocation)?);
                break;
            }
        }
        Ok(Cursor {
            next: &mut self.next,
            parts: self.parts.as_mut(),
        })
    }

    fn discard(&mut self) {
        self.next = 0;
        self.parts = None;
    }

    fn end(offset: u64, len: usize) -> Result<u64, conn::Error> {
        if len > MAX_CRYPTO_BYTES {
            return Err(conn::Error::CryptoBufferExceeded);
        }
        offset
            .checked_add(len as u64)
            .ok_or(conn::Error::CryptoBufferExceeded)
    }
}

impl Spaces {
    pub(in crate::conn) const fn new() -> Self {
        Self([const { State::new() }; 3])
    }

    pub(super) fn prepare<'a, 'rows, 'wire: 'rows>(
        &'a mut self,
        epoch: conn::Epoch,
        frames: impl IntoIterator<Item = &'rows mut CryptoRecord<'wire>>,
        scratch: &mut Scratch,
    ) -> Result<Cursor<'a>, Failure> {
        epoch.bind_mut(&mut self.0).prepare(frames, scratch)
    }

    pub(in crate::conn) fn discard(&mut self, epoch: conn::Epoch) {
        epoch.bind_mut(&mut self.0).discard();
    }
}

const _: () = assert!(mem::size_of::<State>() == 2 * mem::size_of::<usize>());
const _: () = assert!(mem::size_of::<Spaces>() == 3 * mem::size_of::<State>());
const _: () = assert!(mem::size_of::<Scratch>() == mem::size_of::<usize>());

const _: () = {
    assert!(mem::size_of::<Insert>() == 3 * mem::size_of::<u64>());
    assert!(
        Fragment::SIZE
            == 2 * mem::size_of::<u64>()
                + mem::size_of::<Slots>()
                + mem::size_of::<usize>()
                + MAX_CRYPTO_BYTES
    );
};
