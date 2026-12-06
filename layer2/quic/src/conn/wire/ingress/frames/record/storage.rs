use o3::{
    alloc,
    depot::{array::init, capacity},
};
use std::{mem, ops};

use crate::conn;
use crate::conn::stream::{
    resident,
    state::{Access, State, streams},
};
use crate::conn::wire::ingress::frames::record::spaces;
use crate::errors::detail::{self, Final, Receive};
use crate::stream::Recv;
use crate::wire::stream;
use crate::wire::{
    frame,
    ranges::{inserts, plan},
};
use o3::buffer::write;
use o3::mem::slice::Ext as _;

use crate::conn::wire::ingress::frames::record::{FrameRecord, Impact, Kind, Spaces, Status};

/// These backing arrays contain no live packet values outside their scopes.
pub(in crate::conn) struct Storage {
    frames: Box<
        [mem::MaybeUninit<[usize; mem::size_of::<FrameRecord<'_>>() / mem::size_of::<usize>()]>;
            conn::MAX_FRAMES_PER_PACKET],
    >,
    receives: [mem::MaybeUninit<u8>; conn::MAX_FRAMES_PER_PACKET],
    sends: [mem::MaybeUninit<u8>; conn::MAX_FRAMES_PER_PACKET],
}

pub(in crate::conn) struct Records<'a, 'f, 'slots, 'wire, 'r, 'recv, 's, 'send> {
    body: &'wire [u8],
    pub(super) payloads: super::build::Payloads,
    pub(super) close: Option<capacity::Key<'slots, u8>>,
    pub(super) frames:
        &'a mut init::Prefix<'f, 'slots, FrameRecord<'wire>, { conn::MAX_FRAMES_PER_PACKET }>,
    pub(super) receives:
        &'a mut init::Prefix<'r, 'recv, capacity::Key<'slots, u8>, { conn::MAX_FRAMES_PER_PACKET }>,
    pub(super) sends:
        &'a mut init::Prefix<'s, 'send, capacity::Key<'slots, u8>, { conn::MAX_FRAMES_PER_PACKET }>,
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
    pub(super) indices: &'a [capacity::Key<'slots, u8>],
    pub(super) frames:
        &'a mut init::Prefix<'f, 'slots, FrameRecord<'wire>, { conn::MAX_FRAMES_PER_PACKET }>,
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
        let id = frames.get(*order.first()?).id;
        let (indices, rest) = (*order).split_while(|index| frames.get(*index).id == id);
        *order = rest;
        Some(Self {
            id,
            indices,
            frames,
        })
    }

    pub(in crate::conn) fn id(&self) -> stream::Id {
        self.id
    }
    pub(in crate::conn) fn has_reset(&self) -> bool {
        self.indices
            .iter()
            .any(|index| matches!(self.frames.get(*index).kind, Kind::Reset(_)))
    }
    pub(in crate::conn) fn has_stream(&self) -> bool {
        self.indices
            .iter()
            .any(|index| self.frames.get(*index).stream().is_some())
    }
    pub(super) fn has_stop(&self) -> bool {
        self.indices
            .iter()
            .any(|index| matches!(self.frames.get(*index).kind, Kind::Stop(_)))
    }
    pub(super) fn admit_stops(&mut self, key: Option<resident::Key>) {
        for index in self.indices {
            if let Kind::Stop(record) = &mut self.frames.get_mut(*index).kind {
                record.action.key = key;
                record.admitted = true;
            }
        }
    }
    pub(super) fn has_recv(&self, receives: &mut &[capacity::Key<'slots, u8>]) -> bool {
        while let Some((index, rest)) = receives.split_first() {
            if self.frames.get(*index).id.get() >= self.id.get() {
                break;
            }
            *receives = rest;
        }
        receives
            .iter()
            .map(|index| self.frames.get(*index))
            .take_while(|record| record.id == self.id)
            .any(|record| {
                matches!(&record.kind, Kind::Stream(stream) if stream.admission != Status::Drop)
            })
    }

    pub(super) fn next(&mut self) -> Option<(capacity::Key<'slots, u8>, &mut Kind<'wire>)> {
        let (&index, rest) = self.indices.split_first()?;
        self.indices = rest;
        Some((index, &mut self.frames.get_mut(index).kind))
    }

    pub(super) fn plan<B: Recv>(
        mut self,
        state: &State<'_, B>,
        segs: &mut Vec<ops::Range<u64>>,
        parts: &mut Vec<inserts::Part>,
    ) -> Result<Impact, Receive> {
        let id = self.id();
        let will = self.has_reset();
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
            return Ok(Impact::none());
        }
        let recv = &state.receive;
        let found = state.resident.key(id).and_then(|key| {
            state
                .resident
                .slot::<false>(key)
                .and_then(|slot| recv.map.current(slot))
                .map(|stream| (key, stream))
        });
        if found
            .as_ref()
            .is_some_and(|entry| entry.1.state().is_reset())
        {
            return Ok(Impact::none());
        }

        let base = state.receive.initial_stream_data.credit(stream);
        let seen = found
            .as_ref()
            .map_or(0, |entry| entry.1.state().delivered_to());
        let (key, limit, mut high, mut size, mut queued, mut exists, mut plan) = match found {
            Some((key, slot)) => (
                Some(key),
                slot.state().credit.limit(base),
                slot.state().high(),
                slot.state().final_size(),
                slot.has_event(),
                true,
                (!will)
                    .then(|| slot.try_plan(segs, parts))
                    .transpose()
                    .map_err(Receive::Range)?,
            ),
            None => (
                None,
                base,
                0,
                None,
                false,
                false,
                (!will).then(|| plan::Plan::empty(segs, parts)),
            ),
        };
        let prior = high;
        let mut bytes = 0usize;
        let mut slots = 0;
        let mut events = 0;
        while let Some((_, entry)) = self.next() {
            match entry {
                Kind::Stream(rec) => {
                    let offset = rec.offset;
                    let len = rec.data.len();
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
                    let added = match &mut plan {
                        Some(plan) => {
                            let add = plan.try_insert(offset, payload).map_err(Receive::Range)?;
                            Some(add)
                        }
                        None => None,
                    };
                    let used = added.as_ref().map_or(0, |add| add.bytes());
                    bytes = bytes.checked_add(used).ok_or(Receive::Bytes {
                        current: bytes,
                        additional: used,
                    })?;
                    high = high.max(end);
                    if matches!(boundary, frame::Boundary::End) {
                        size = Some(end);
                    }
                    if !exists {
                        exists = true;
                        slots = 1;
                    }
                    if (len != 0 || matches!(boundary, frame::Boundary::End)) && !queued {
                        queued = true;
                        events = 1;
                    }
                    if let Some(added) = added.as_ref() {
                        rec.key = key;
                        rec.payload.set_record(added.record());
                        rec.admission = Status::Stream;
                    } else {
                        rec.key = key;
                        rec.payload.set_record(payload);
                        rec.admission = Status::Transient;
                    }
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
                    if !queued {
                        events = 1;
                    }
                    rec.key = key;
                    rec.free = Some(reset - seen);
                    break;
                }
                _ => return Ok(Impact::none()),
            }
        }
        Ok(Impact {
            accepted_bytes: bytes,
            stream_slots: slots,
            event_slots: events,
            flow_control_bytes: high - prior,
        })
    }

    pub(super) fn copy<B: Recv>(
        mut self,
        state: &State<'_, B>,
        segs: &mut Vec<ops::Range<u64>>,
        parts: &mut Vec<inserts::Part>,
        body: &'wire [u8],
        out: &mut write::raw::Spare<'_>,
    ) -> Result<(), detail::Copying> {
        let id = self.id();
        if !self.has_stream() {
            return Ok(());
        }
        let recv = &state.receive;
        let mut plan = match state
            .resident
            .find::<false>(id)
            .and_then(|(_, slot)| recv.map.current(slot))
        {
            Some(slot) => slot
                .try_plan(segs, parts)
                .map_err(|error| detail::Copying::Range(error.into()))?,
            None => plan::Plan::empty(segs, parts),
        };

        while let Some((_, entry)) = self.next() {
            let Kind::Stream(rec) = entry else {
                continue;
            };
            if rec.admission != Status::Stream {
                continue;
            }
            let offset = rec.offset;
            let data = rec.data.clone();
            let record = rec.payload.record();
            let base = out.len();
            rec.payload.set_start(base);
            record.try_copy(&mut plan, offset, body, &data, out)?;
        }
        Ok(())
    }
}

impl<'a, 'f, 'slots, 'wire, 'r, 'recv, 's, 'send>
    Records<'a, 'f, 'slots, 'wire, 'r, 'recv, 's, 'send>
{
    pub(in crate::conn::wire::ingress::frames) fn sort(&mut self) {
        sort(self.receives, self.frames);
        sort(self.sends, self.frames);
    }

    pub(super) fn as_slice(&self) -> &[FrameRecord<'wire>] {
        self.frames.as_slice()
    }
    pub(in crate::conn) fn get(&self, index: capacity::Key<'slots, u8>) -> &FrameRecord<'wire> {
        self.frames.get(index)
    }
    pub(in crate::conn) fn order(&self) -> &[capacity::Key<'slots, u8>] {
        self.receives.as_slice()
    }
    pub(in crate::conn) fn receive_id(&self, index: capacity::Key<'slots, u8>) -> stream::Id {
        self.frames.get(index).id
    }
    pub(in crate::conn) fn source(
        &self,
    ) -> &init::Prefix<'r, 'recv, capacity::Key<'slots, u8>, { conn::MAX_FRAMES_PER_PACKET }> {
        self.receives
    }

    pub(in crate::conn) fn body(&self) -> &'wire [u8] {
        self.body
    }

    pub(super) fn try_crypto<'crypto>(
        &mut self,
        spaces: &'crypto mut Spaces,
        epoch: conn::Epoch,
        scratch: &mut spaces::Scratch,
    ) -> Result<spaces::Cursor<'crypto>, spaces::Failure> {
        spaces.prepare(
            epoch,
            self.frames
                .as_mut_slice()
                .iter_mut()
                .filter_map(|record| match &mut record.kind {
                    Kind::Crypto(record) => Some(record),
                    _ => None,
                }),
            scratch,
        )
    }
}

fn sort<'slots, 'wire>(
    indices: &mut init::Prefix<'_, '_, capacity::Key<'slots, u8>, { conn::MAX_FRAMES_PER_PACKET }>,
    frames: &init::Prefix<'_, 'slots, FrameRecord<'wire>, { conn::MAX_FRAMES_PER_PACKET }>,
) {
    let extent = indices.extent();
    let values = indices.as_mut_slice();
    let [first, _, ..] = &*values else {
        return;
    };
    let first = *first;
    if values.is_sorted_by_key(|value| frames.get(*value).id.get()) {
        return;
    }
    let mut scratch = [first; conn::MAX_FRAMES_PER_PACKET];
    let scratch = extent.prefix_mut(&mut scratch);
    for pass in 0..8 {
        let shift = pass * 8;
        let (source, target): (&[_], &mut [_]) = if pass & 1 == 0 {
            (&*values, &mut *scratch)
        } else {
            (&*scratch, &mut *values)
        };
        let mut slots = [0_u16; 256];
        for &value in source {
            let bucket = ((frames.get(value).id.get() >> shift) & 0xff) as usize;
            slots[bucket] += 1;
        }
        let mut start = 0_u16;
        for slot in &mut slots {
            let count = *slot;
            *slot = start;
            start += count;
        }
        for &value in source {
            let bucket = ((frames.get(value).id.get() >> shift) & 0xff) as usize;
            let slot = slots[bucket] as usize;
            // SAFETY: this immutable row prefix supplies both passes' same
            // identities. Prefix sums partition source.len() destinations;
            // each bucket advances once per counted member. The target has
            // the same admitted extent, at most MAX_FRAMES_PER_PACKET.
            *unsafe { target.get_unchecked_mut(slot) } = value;
            slots[bucket] += 1;
        }
    }
}

const _: () = assert!(mem::size_of::<capacity::Key<'_, u8>>() == 1);
const _: () = assert!(conn::MAX_FRAMES_PER_PACKET <= u8::MAX as usize + 1);
