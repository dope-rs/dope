use crate::errors::detail;
use crate::errors::detail::{Final, Receive};
use std::ops;

use o3::buffer::write;

use super as record;
use super::{Kind, Status};
use crate::conn::stream::{Access, State, resident::slot::store::recv, state::streams};
use crate::stream;
use crate::wire::frame;
use crate::wire::ranges::{inserts, plan};
use recv::map;

pub(super) struct Impact {
    pub(super) accepted_bytes: usize,
    pub(super) stream_slots: usize,
    pub(super) event_slots: usize,
    pub(super) flow_control_bytes: u64,
}

impl Impact {
    const fn none() -> Self {
        Self {
            accepted_bytes: 0,
            stream_slots: 0,
            event_slots: 0,
            flow_control_bytes: 0,
        }
    }
}

impl<'d, B: stream::Recv> State<'d, B> {
    pub(super) fn plan_receive(
        &self,
        mut frames: record::Group<'_, '_, '_, '_>,
        segs: &mut Vec<ops::Range<u64>>,
        parts: &mut Vec<inserts::Part>,
    ) -> Result<Impact, Receive> {
        let id = frames.id();
        let will = frames.has_reset();
        let stream = streams::Relative::new(id, self.local());
        if stream.is_local() {
            self.validate(id, Access::Receive)
                .map_err(Receive::Access)?;
        } else {
            let number = stream.number();
            let dir = stream.direction();
            let limit = *dir.bind(&self.peer_initiated.published);
            if number >= limit.get() {
                return Err(Receive::Peer {
                    number,
                    limit,
                    direction: dir,
                });
            }
        }
        if self.is_recv_done(id) {
            return Ok(Impact::none());
        }
        let recv = &self.receive;
        let found = self.resident.key(id).and_then(|key| {
            recv.map
                .find_key(key, &self.resident)
                .map(|stream| (key, stream))
        });
        if found
            .as_ref()
            .is_some_and(|entry| entry.1.state().is_reset())
        {
            return Ok(Impact::none());
        }

        let base = self.receive.initial_stream_data.credit(stream);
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
        while let Some((_, entry)) = frames.next() {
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

    pub(super) fn copy_receive<'wire>(
        &self,
        mut frames: record::Group<'_, '_, '_, 'wire>,
        segs: &mut Vec<ops::Range<u64>>,
        parts: &mut Vec<inserts::Part>,
        body: &'wire [u8],
        out: &mut write::raw::Spare<'_>,
    ) -> Result<(), detail::Copying> {
        let id = frames.id();
        if !frames.has_stored_stream() {
            return Ok(());
        }
        let recv = &self.receive;
        let mut plan = match recv.map.find(map::Id::new(id), &self.resident) {
            Some(slot) => slot
                .try_plan(segs, parts)
                .map_err(|error| detail::Copying::Range(error.into()))?,
            None => plan::Plan::empty(segs, parts),
        };

        while let Some((_, entry)) = frames.next() {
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

const _: () = assert!(usize::BITS <= u64::BITS);
