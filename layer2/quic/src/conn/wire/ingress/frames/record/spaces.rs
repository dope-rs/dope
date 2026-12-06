use std::{iter, mem};

use o3::alloc::{self, VecExt as _};

use super::CryptoRecord;
use crate::conn::wire::crypto::fragment;
use crate::conn::{
    stream::state,
    wire::ingress::{events, frames},
};
use crate::{conn, stream::Recv, wire::ranges};

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Ignore,
    Direct,
    Reset,
    Buffered {
        insert: fragment::Insert,
        drain: Option<fragment::Span>,
        reset: bool,
    },
}

pub(in crate::conn) struct Scratch {
    spans: Vec<fragment::Span>,
}

impl Scratch {
    fn clear(&mut self) {
        self.spans.clear();
    }

    pub(in crate::conn) fn try_new() -> Result<Self, alloc::Error> {
        Ok(Self {
            spans: Vec::try_new(ranges::MAX)?,
        })
    }
}

struct State {
    /// Native TLS owns message fragments; this cursor only orders CRYPTO bytes.
    next: u64,
    parts: Option<fragment::Fragment>,
}

pub(in crate::conn) struct Spaces([State; 3]);

pub(super) struct Cursor<'a> {
    next: &'a mut u64,
    parts: Option<&'a mut fragment::Fragment>,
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
        let (msg, drain, reset) = match record.step {
            Kind::Ignore => return Ok(()),
            Kind::Direct | Kind::Reset => {
                (Some(record.data), None, matches!(record.step, Kind::Reset))
            }
            Kind::Buffered {
                insert,
                drain,
                reset,
            } => {
                let parts = self
                    .parts
                    .as_deref_mut()
                    .ok_or(conn::Error::CryptoBufferExceeded)?;
                parts.apply(insert, record.data)?;
                let msg = match drain {
                    Some(span) => Some(parts.bytes(span).ok_or(conn::Error::CryptoBufferExceeded)?),
                    None => None,
                };
                (msg, drain, reset)
            }
        };
        if let Some(msg) = msg {
            protocol.read_crypto(meta, msg, streams, peer, observer)?;
            *self.next = self
                .next
                .checked_add(msg.len() as u64)
                .ok_or(conn::Error::CryptoBufferExceeded)?;
        }
        if drain.is_some() || reset {
            let parts = self
                .parts
                .as_deref_mut()
                .ok_or(conn::Error::CryptoBufferExceeded)?;
            if let Some(span) = drain {
                parts.consume(span)?;
            }
            if reset {
                parts.reset(*self.next);
            }
        }
        Ok(())
    }
}

pub(super) enum Failure {
    Connection(conn::Error),
    Allocation(alloc::Exhausted),
}

impl CryptoRecord<'_> {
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
        shadow: &mut fragment::Shadow<'_>,
    ) -> Result<(), conn::Error> {
        if shadow.first().is_none() && offset == *next {
            *next = State::end(*next, self.data.len())?;
            shadow.reset(*next)?;
            self.step = Kind::Reset;
            return Ok(());
        }
        let insert = shadow.stage(offset, self.data.len())?;
        let position = shadow.position(*next)?;
        let drain = shadow.first().filter(|span| span.start() == position);
        if let Some(span) = drain {
            *next = next
                .checked_add((span.end() - span.start()) as u64)
                .ok_or(conn::Error::CryptoBufferExceeded)?;
            shadow.consume(span.end())?;
        }
        let reset = shadow.first().is_none();
        if reset {
            shadow.reset(*next)?;
        }
        self.step = Kind::Buffered {
            insert,
            drain,
            reset,
        };
        Ok(())
    }
}

fn stage_rest<'rows, 'wire: 'rows>(
    next: &mut u64,
    shadow: &mut fragment::Shadow<'_>,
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
        scratch.clear();
        let mut frames = frames.into_iter();
        let mut next = self.next;
        if let Some(parts) = self.parts.as_ref() {
            if let Some(first) = frames.next() {
                let mut shadow = parts
                    .shadow(&mut scratch.spans)
                    .ok_or(Failure::Connection(conn::Error::CryptoBufferExceeded))?;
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
                let mut shadow = fragment::Shadow::new(self.next, &mut scratch.spans);
                record
                    .stage(offset, &mut next, &mut shadow)
                    .map_err(Failure::Connection)?;
                stage_rest(&mut next, &mut shadow, frames).map_err(Failure::Connection)?;
                self.parts =
                    Some(fragment::Fragment::try_new(self.next).map_err(Failure::Allocation)?);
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
        if len > fragment::MAX {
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
const _: () = assert!(mem::size_of::<Scratch>() == 3 * mem::size_of::<usize>());
