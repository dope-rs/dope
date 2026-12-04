use std::{iter, mem, ops, time};

use o3::alloc::{self, VecExt as _};

use crate::conn::wire::crypto::fragment;
use crate::conn::{
    output::{self, control},
    stream::state,
    wire::{ingress::events, path, tls},
};
use crate::{conn, stream::Recv, wire::ranges};

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Ignore,
    Direct {
        start: usize,
        len: u32,
    },
    Reset {
        start: usize,
        len: u32,
    },
    Buffered {
        start: usize,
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

struct Input<'a> {
    offset: u64,
    bytes: &'a [u8],
    source: usize,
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
        step: &Kind,
        body: &[u8],
        hs: &mut tls::Handshake<DOMAIN>,
        epoch: conn::Epoch,
        now: time::Instant,
        egress: &mut output::Egress,
        ctrl: &mut control::State,
        path: &mut path::State,
        streams: &mut state::State<'_, B>,
        peer: &mut conn::PeerState<TRACKED>,
        pending: &mut conn::Effects<TRACKED>,
        hooks: &mut E,
        identity: I,
        from: F,
    ) -> Result<(), conn::Error> {
        let (msg, drain, reset) = match *step {
            Kind::Ignore => return Ok(()),
            Kind::Direct { start, len } | Kind::Reset { start, len } => {
                let msg = if len == 0 {
                    None
                } else {
                    let end = start
                        .checked_add(len as usize)
                        .ok_or(conn::Error::CryptoBufferExceeded)?;
                    Some(
                        body.get(start..end)
                            .ok_or(conn::Error::CryptoBufferExceeded)?,
                    )
                };
                (msg, None, matches!(step, Kind::Reset { .. }))
            }
            Kind::Buffered {
                start,
                insert,
                drain,
                reset,
            } => {
                let parts = self
                    .parts
                    .as_deref_mut()
                    .ok_or(conn::Error::CryptoBufferExceeded)?;
                parts.apply(insert, start, body)?;
                let msg = match drain {
                    Some(span) => Some(parts.bytes(span).ok_or(conn::Error::CryptoBufferExceeded)?),
                    None => None,
                };
                (msg, drain, reset)
            }
        };
        if let Some(msg) = msg {
            hs.read(
                epoch,
                msg,
                egress,
                ctrl,
                path,
                streams,
                &mut peer.transport_params,
                peer.local,
                pending,
                hooks,
                now,
                identity,
                from,
            )?;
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

impl<'a> Input<'a> {
    fn new(
        next: u64,
        offset: u64,
        source: ops::Range<usize>,
        body: &'a [u8],
    ) -> Result<Option<Self>, conn::Error> {
        let Some(data) = body.get(source.clone()) else {
            return Err(conn::Error::CryptoBufferExceeded);
        };
        let end = State::end(offset, data.len())?;
        if data.is_empty() || end <= next {
            return Ok(None);
        }
        let skip = next.saturating_sub(offset) as usize;
        let Some(bytes) = data.get(skip..) else {
            return Err(conn::Error::CryptoBufferExceeded);
        };
        Ok(Some(Self {
            offset: offset.max(next),
            bytes,
            source: source
                .start
                .checked_add(skip)
                .ok_or(conn::Error::CryptoBufferExceeded)?,
        }))
    }
}

impl State {
    const fn new() -> Self {
        Self {
            next: 0,
            parts: None,
        }
    }

    fn prepare<'state, 'rows>(
        &'state mut self,
        frames: impl IntoIterator<Item = (u64, ops::Range<usize>, &'rows mut Kind)>,
        body: &[u8],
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
                for (offset, source, step) in iter::once(first).chain(frames) {
                    Self::plan_one(&mut next, &mut shadow, offset, source, body, step)
                        .map_err(Failure::Connection)?;
                }
            }
        } else {
            while let Some((offset, source, step)) = frames.next() {
                let input =
                    Input::new(next, offset, source.clone(), body).map_err(Failure::Connection)?;
                let Some(input) = input else {
                    *step = Kind::Ignore;
                    continue;
                };
                if input.offset == next {
                    let len = input.bytes.len();
                    *step = Kind::Direct {
                        start: input.source,
                        len: len as u32,
                    };
                    next = next
                        .checked_add(len as u64)
                        .ok_or(Failure::Connection(conn::Error::CryptoBufferExceeded))?;
                    continue;
                }

                let mut shadow = fragment::Shadow::new(self.next, &mut scratch.spans);
                Self::plan_one(&mut next, &mut shadow, offset, source, body, step)
                    .map_err(Failure::Connection)?;
                for (offset, source, step) in frames {
                    Self::plan_one(&mut next, &mut shadow, offset, source, body, step)
                        .map_err(Failure::Connection)?;
                }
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

    fn plan_one(
        next: &mut u64,
        shadow: &mut fragment::Shadow<'_>,
        offset: u64,
        source: ops::Range<usize>,
        body: &[u8],
        step: &mut Kind,
    ) -> Result<(), conn::Error> {
        let Some(input) = Input::new(*next, offset, source, body)? else {
            *step = Kind::Ignore;
            return Ok(());
        };
        let start = input.source;
        if shadow.first().is_none() && input.offset == *next {
            let len = input.bytes.len();
            *next = next
                .checked_add(len as u64)
                .ok_or(conn::Error::CryptoBufferExceeded)?;
            shadow.reset(*next)?;
            *step = Kind::Reset {
                start,
                len: len as u32,
            };
            return Ok(());
        }
        let insert = shadow.stage(input.offset, input.bytes.len())?;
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
        *step = Kind::Buffered {
            start,
            insert,
            drain,
            reset,
        };
        Ok(())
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

    pub(super) fn prepare<'a, 'rows>(
        &'a mut self,
        epoch: conn::Epoch,
        frames: impl IntoIterator<Item = (u64, ops::Range<usize>, &'rows mut Kind)>,
        body: &[u8],
        scratch: &mut Scratch,
    ) -> Result<Cursor<'a>, Failure> {
        epoch.bind_mut(&mut self.0).prepare(frames, body, scratch)
    }

    pub(in crate::conn) fn discard(&mut self, epoch: conn::Epoch) {
        epoch.bind_mut(&mut self.0).discard();
    }
}

const _: () = assert!(mem::size_of::<State>() == 2 * mem::size_of::<usize>());
const _: () = assert!(mem::size_of::<Spaces>() == 3 * mem::size_of::<State>());
const _: () = assert!(mem::size_of::<Scratch>() == 3 * mem::size_of::<usize>());
