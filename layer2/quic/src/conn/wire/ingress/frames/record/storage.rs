use o3::{
    alloc,
    depot::{array::init, capacity},
};
use std::{iter, mem};

use crate::conn;
use crate::conn::stream::{
    resident::{self, slot::store::recv::map},
    state::{Access, State, streams},
};
use crate::conn::wire::ingress::frames::record::{FrameRecord, Impact, Kind, Status};
use crate::errors::detail::{self, Final, Receive};
use crate::stream::Recv;
use crate::wire::stream;
use crate::wire::{
    frame,
    ranges::{
        Mask,
        plan::{self, Plan},
    },
};

/// These backing arrays contain no live packet values outside their scopes.
pub(in crate::conn) struct Storage {
    pub(super) frames: Box<
        [mem::MaybeUninit<[usize; mem::size_of::<FrameRecord<'_>>() / mem::size_of::<usize>()]>;
            conn::MAX_FRAMES_PER_PACKET],
    >,
    pub(super) receives: [mem::MaybeUninit<u8>; conn::MAX_FRAMES_PER_PACKET],
    pub(super) sends: [mem::MaybeUninit<u8>; conn::MAX_FRAMES_PER_PACKET],
}

impl Storage {
    pub(in crate::conn) fn try_new() -> Result<Self, alloc::Error> {
        Ok(Self {
            frames: alloc::Global.try_fixed()?,
            receives: [const { mem::MaybeUninit::uninit() }; conn::MAX_FRAMES_PER_PACKET],
            sends: [const { mem::MaybeUninit::uninit() }; conn::MAX_FRAMES_PER_PACKET],
        })
    }
}

struct Span<'a, 'slots> {
    indices: &'a [capacity::Key<'slots, u8>],
    terminal: usize,
}

pub(in crate::conn) struct Group<'a, 'f, 'slots, 'wire> {
    pub(super) id: stream::Id,
    span: Span<'a, 'slots>,
    frames: &'a mut init::Prefix<'f, 'slots, FrameRecord<'wire>, { conn::MAX_FRAMES_PER_PACKET }>,
}

impl<'a, 'f, 'slots, 'wire> Group<'a, 'f, 'slots, 'wire> {
    pub(super) fn take<'o: 'a>(
        order: &mut &'o [capacity::Key<'slots, u8>],
        frames: &'a mut init::Prefix<
            'f,
            'slots,
            FrameRecord<'wire>,
            { conn::MAX_FRAMES_PER_PACKET },
        >,
    ) -> Option<Self> {
        let mut entries = order.iter().map(|index| frames.get(*index));
        let head = entries.next()?;
        let id = head.id;
        let mut first = None;
        let mut len = 0;
        for frame in iter::once(head).chain(entries.take_while(|frame| frame.id == id)) {
            if first.is_none() && matches!(frame.kind, Kind::Reset(_) | Kind::Stop(_)) {
                first = Some(len);
            }
            len += 1;
        }
        let (indices, rest) = order.split_at(len);
        *order = rest;
        Some(Self {
            id,
            span: Span {
                indices,
                terminal: first.unwrap_or(len),
            },
            frames,
        })
    }

    pub(super) fn has_terminal(&self) -> bool {
        self.span.terminal < self.span.indices.len()
    }

    pub(super) fn admit_stops(self, key: Option<resident::Key>) {
        for index in &self.span.indices[self.span.terminal..] {
            if let Kind::Stop(record) = &mut self.frames.get_mut(*index).kind {
                record.action.key = key;
                record.admitted = true;
            }
        }
    }

    pub(super) fn try_plan<const OBSERVE: bool, B: Recv>(
        self,
        end: usize,
        state: &State<'_, B>,
        shadow: Plan<'_>,
        mask: &mut Mask,
    ) -> Result<Impact, Receive> {
        let id = self.id;
        let indices = self.span.indices;
        let start = end - indices.len();
        let last = end - 1;
        let stream = streams::Relative::new(id, state.local());
        if stream.is_local() {
            if !state.can_access(stream, Access::Receive) {
                return Err(Receive::StreamState);
            }
        } else {
            let number = stream.number();
            let dir = stream.direction();
            let limit = *dir.bind(&state.peer_initiated.published);
            if number >= limit.get() {
                return Err(Receive::Peer {
                    number,
                    limit,
                    direction: dir,
                });
            }
        }
        if state.is_recv_done(id) {
            return Ok(Impact::default());
        }
        let recv = &state.receive;
        let resident = state.resident.lookup(id);
        let found = resident.and_then(|row| recv.map.current(row.1.slot::<false>()?));
        let (limit, mut high, mut size, queued, vacant, seen, mut plan) = match found {
            Some(slot) => {
                let current = slot.state();
                if current.is_reset() {
                    return Ok(Impact::default());
                }
                let (seen, plan) = if OBSERVE {
                    (current.delivered_to(), None)
                } else {
                    (0, Some(slot.try_plan(shadow).map_err(Receive::Range)?))
                };
                let base = recv.initial_stream_data.credit(stream);
                (
                    current.credit.limit(base),
                    current.high(),
                    current.final_size(),
                    slot.has_event(),
                    false,
                    seen,
                    plan,
                )
            }
            None => (
                recv.initial_stream_data.credit(stream),
                0,
                None,
                false,
                true,
                0,
                if OBSERVE { None } else { Some(shadow) },
            ),
        };
        let key = resident.map(|row| row.0);
        let prior = high;
        let old_next = plan.as_ref().map_or(0, Plan::next);
        let old_gaps = plan.as_ref().map_or(0, Plan::len);
        let mut peak = old_gaps;
        let mut bytes = 0usize;
        let mut streamed = false;
        let mut notice = None;
        for &index in indices {
            match &mut self.frames.get_mut(index).kind {
                Kind::Stream(rec) => {
                    let offset = rec.offset;
                    let wire = rec.data();
                    let len = wire.len();
                    let boundary = rec.boundary;
                    let Some(payload) = plan::Record::full(len) else {
                        return Err(Receive::Payload(detail::Payload::new(len)));
                    };
                    let end = payload.end(offset);
                    if end > limit.get() {
                        return Err(Receive::Flow { end, limit });
                    }
                    if size.is_some_and(|known| {
                        end > known || matches!(boundary, frame::Boundary::End) && end != known
                    }) || matches!(boundary, frame::Boundary::End) && end < high
                    {
                        return Err(Receive::Final {
                            end,
                            high,
                            known: size,
                            cause: Final::Stream(boundary),
                        });
                    }
                    let (admitted, status) = if let Some(plan) = &mut plan {
                        let record = plan
                            .try_insert(offset, wire.start, payload, mask)
                            .map_err(Receive::Range)?;
                        if !<B::Ready as map::Queue<B>>::SEGMENTED {
                            peak = peak.max(plan.len());
                        }
                        let used = record.bytes();
                        bytes = bytes.checked_add(used).ok_or(Receive::Bytes {
                            current: bytes,
                            additional: used,
                        })?;
                        (record, Status::Stream(None))
                    } else {
                        (payload, Status::Transient)
                    };
                    high = high.max(end);
                    if matches!(boundary, frame::Boundary::End) {
                        size = Some(end);
                        notice = Some(boundary);
                    } else if len != 0 {
                        notice.get_or_insert(boundary);
                    }
                    streamed = true;
                    rec.key = key;
                    rec.payload.record = admitted;
                    rec.admission = status;
                }
                Kind::Reset(rec) => {
                    let reset = rec.end.get();
                    if reset > limit.get() {
                        return Err(Receive::Flow { end: reset, limit });
                    }
                    if reset < high || size.is_some_and(|known| known != reset) {
                        return Err(Receive::Final {
                            end: reset,
                            high,
                            known: size,
                            cause: Final::Reset,
                        });
                    }
                    high = reset;
                    rec.key = key;
                    rec.free = Some(reset - seen);
                    break;
                }
                _ => return Ok(Impact::default()),
            }
        }
        if let (Some(plan), Some(&index)) = (plan, indices.first())
            && let Kind::Stream(row) = &mut self.frames.get_mut(index).kind
        {
            row.admission = Status::Stream(Some(super::Reserve {
                bytes: (plan.next() - old_next) as u32,
                gaps: (peak - old_gaps) as u16,
                notice,
                first: start as u8,
                last: last as u8,
            }));
        }
        Ok(Impact {
            accepted_bytes: bytes,
            flow_control_bytes: high - prior,
            stream: streamed && vacant,
            resident: streamed && resident.is_none(),
            event: (OBSERVE || notice.is_some()) && !queued,
        })
    }
}

const _: () = assert!(mem::size_of::<capacity::Key<'_, u8>>() == 1);
const _: () = assert!(conn::MAX_FRAMES_PER_PACKET <= u8::MAX as usize + 1);

const _: () = assert!((crate::wire::ranges::MAX + 1) * u16::MAX as usize <= u32::MAX as usize);
