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
use crate::conn::wire::ingress::frames::record::{FrameRecord, Impact, Kind, Records, Status};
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
    frames: Box<
        [mem::MaybeUninit<[usize; mem::size_of::<FrameRecord<'_>>() / mem::size_of::<usize>()]>;
            conn::MAX_FRAMES_PER_PACKET],
    >,
    receives: [mem::MaybeUninit<u8>; conn::MAX_FRAMES_PER_PACKET],
    sends: [mem::MaybeUninit<u8>; conn::MAX_FRAMES_PER_PACKET],
}

impl Storage {
    pub(in crate::conn) fn try_new() -> Result<Self, alloc::Error> {
        use o3::alloc::BoxArrayExt as _;
        Ok(Self {
            frames: Box::try_uninit()?,
            receives: [const { mem::MaybeUninit::uninit() }; conn::MAX_FRAMES_PER_PACKET],
            sends: [const { mem::MaybeUninit::uninit() }; conn::MAX_FRAMES_PER_PACKET],
        })
    }

    pub(super) fn with<'wire, R>(
        &mut self,
        body: &'wire [u8],
        run: impl for<'slots, 'recv, 'send> FnOnce(
            Records<'_, '_, 'slots, 'wire, '_, 'recv, '_, 'send>,
        ) -> R,
    ) -> R {
        init::Prefix::<FrameRecord<'wire>, { conn::MAX_FRAMES_PER_PACKET }>::with(
            &mut self.frames,
            |frames| {
                init::Prefix::<capacity::Key<'_, u8>, { conn::MAX_FRAMES_PER_PACKET }>::with(
                    &mut self.receives,
                    |receives| {
                        init::Prefix::<capacity::Key<'_, u8>, { conn::MAX_FRAMES_PER_PACKET }>::with(
                            &mut self.sends,
                            |sends| {
                                run(Records {
                                    body,
                                    payloads: Default::default(),
                                    close: None,
                                    frames,
                                    receives,
                                    sends,
                                })
                            },
                        )
                    },
                )
            },
        )
    }
}

pub(in crate::conn) struct Group<'a, 'f, 'slots, 'wire> {
    pub(super) id: stream::Id,
    pub(super) from_terminal: &'a [capacity::Key<'slots, u8>],
    indices: &'a [capacity::Key<'slots, u8>],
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
            from_terminal: &indices[first.unwrap_or(len)..],
            indices,
            frames,
        })
    }

    pub(super) fn admit_stops(&mut self, key: Option<resident::Key>) {
        for index in self.from_terminal {
            if let Kind::Stop(record) = &mut self.frames.get_mut(*index).kind {
                record.action.key = key;
                record.admitted = true;
            }
        }
    }
    pub(super) fn has_recv(&self, receives: &mut &[capacity::Key<'slots, u8>]) -> bool {
        while let Some((index, rest)) = receives.split_first() {
            let frame = self.frames.get(*index);
            if frame.id.get() >= self.id.get() {
                return frame.id == self.id
                    && matches!(&frame.kind, Kind::Stream(stream) if stream.admission != Status::Drop);
            }
            *receives = rest;
        }
        false
    }

    fn next(&mut self) -> Option<&mut Kind<'wire>> {
        let (&index, rest) = self.indices.split_first()?;
        self.indices = rest;
        Some(&mut self.frames.get_mut(index).kind)
    }

    pub(super) fn plan<B: Recv>(
        mut self,
        state: &State<'_, B>,
        shadow: &mut plan::Shadow,
        mask: &mut Mask,
    ) -> Result<Impact, Receive> {
        let id = self.id;
        let first = self.indices.first().copied();
        let will = !self.from_terminal.is_empty();
        let stream = streams::Relative::new(id, state.local());
        if stream.is_local() {
            if !state.can_access(id, Access::Receive) {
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
        if found.as_ref().is_some_and(|slot| slot.state().is_reset()) {
            return Ok(Impact::default());
        }

        let base = state.receive.initial_stream_data.credit(stream);
        let vacant = found.is_none();
        let seen = found.as_ref().map_or(0, |slot| slot.state().delivered_to());
        let (limit, mut high, mut size, queued, mut plan) = match found {
            Some(slot) => (
                slot.state().credit.limit(base),
                slot.state().high(),
                slot.state().final_size(),
                slot.has_event(),
                (!will)
                    .then(|| slot.try_plan(shadow))
                    .transpose()
                    .map_err(Receive::Range)?,
            ),
            None => (base, 0, None, false, (!will).then(|| Plan::empty(shadow))),
        };
        let key = resident.map(|row| row.0);
        let prior = high;
        let old_next = plan.as_ref().map_or(0, Plan::next);
        let old_gaps = plan.as_ref().map_or(0, Plan::len);
        let mut peak = old_gaps;
        let mut bytes = 0usize;
        let mut streamed = false;
        let mut readable = false;
        while let Some(entry) = self.next() {
            match entry {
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
                        if !<B::Ready as map::raw::Queue<B>>::SEGMENTED {
                            peak = peak.max(plan.len());
                        }
                        let used = record.bytes();
                        bytes = bytes.checked_add(used).ok_or(Receive::Bytes {
                            current: bytes,
                            additional: used,
                        })?;
                        (record, Status::Stream)
                    } else {
                        (payload, Status::Transient)
                    };
                    high = high.max(end);
                    if matches!(boundary, frame::Boundary::End) {
                        size = Some(end);
                    }
                    streamed = true;
                    readable |= len != 0 || matches!(boundary, frame::Boundary::End);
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
                    readable = true;
                    rec.key = key;
                    rec.free = Some(reset - seen);
                    break;
                }
                _ => return Ok(Impact::default()),
            }
        }
        if let (Some(plan), Some(index)) = (plan, first)
            && let Kind::Stream(row) = &mut self.frames.get_mut(index).kind
        {
            row.reserve = super::Reserve {
                bytes: (plan.next() - old_next) as u32,
                gaps: (peak - old_gaps) as u16,
            };
        }
        Ok(Impact {
            accepted_bytes: bytes,
            flow_control_bytes: high - prior,
            stream: streamed && vacant,
            resident: streamed && resident.is_none(),
            event: readable && !queued,
        })
    }
}

const _: () = assert!(mem::size_of::<capacity::Key<'_, u8>>() == 1);
const _: () = assert!(conn::MAX_FRAMES_PER_PACKET <= u8::MAX as usize + 1);

const _: () = assert!((crate::wire::ranges::MAX + 1) * u16::MAX as usize <= u32::MAX as usize);
