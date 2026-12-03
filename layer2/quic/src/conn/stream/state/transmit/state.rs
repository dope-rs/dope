use crate::conn::output::delivery;
use crate::conn::stream::state::transmit::{log, peer, queue};
use crate::conn::{
    self,
    machine::storage::capacity,
    output::{
        control::{self, encode},
        journals, transmit,
    },
    stream::{
        Local,
        state::{resident::Table, streams},
    },
    wire::path,
};
use crate::proto::param;
use crate::wire::{
    frame,
    stream::{Direction, Id, Initiator},
    varint::VarInt,
};
use log::journal;
use o3::depot::array;
use std::num::NonZero;

pub(in crate::conn) struct State<'d> {
    pub(in crate::conn) scratch_pending: Vec<queue::Handle>,
    pub(in crate::conn) scratch_start: u8,
    pub(in crate::conn) scratch_consumed: bool,
    schedule_phase: u8,
    schedule_remaining: u32,
    pub(in crate::conn) deliveries: journal::Journal,
    pub(in crate::conn) map: queue::Map<'d>,
    pub(in crate::conn) peer: peer::Peer,
}

impl<'d> State<'d> {
    pub(in crate::conn) fn new(
        mut scratch: Vec<queue::Handle>,
        map: queue::Map<'d>,
        journal: capacity::Capacity<capacity::Stream>,
    ) -> Self {
        scratch.clear();
        Self {
            scratch_pending: scratch,
            scratch_start: 0,
            scratch_consumed: false,
            schedule_phase: 0,
            schedule_remaining: 0,
            deliveries: journal::Journal::new(journal),
            map,
            peer: peer::Peer::new(queue::Credit::new(VarInt::ZERO)),
        }
    }

    pub(in crate::conn) unsafe fn write<
        const EARLY: bool,
        W: encode::Transaction,
        const C: usize,
        const S: usize,
    >(
        &mut self,
        control: &mut control::Pending,
        path: &path::State,
        unbound: bool,
        controls: &mut array::Vec<encode::Written, C>,
        streams: &mut array::Vec<journal::Entry, S>,
        capacity: journals::Demand,
        frames: &mut W,
        limit: usize,
        elicit: &mut bool,
    ) -> Result<(), transmit::Admission> {
        use crate::stream::send;

        let len = self.scratch_pending.len();
        let mut next = 0;
        let mut count = 0;
        let mut fresh = 0;
        loop {
            if next == len {
                if count == 0 {
                    self.scratch_consumed = true;
                }
                break;
            }
            if streams.len() >= usize::from(capacity.streams.get()) {
                break;
            }
            let Some(vacancy) = streams.vacancy() else {
                break;
            };
            if !self.deliveries.has_room(count + 1) {
                break;
            }
            let index = usize::from(self.scratch_start) + next;
            let index = if index >= len { index - len } else { index };
            // SAFETY: the same frozen snapshot has start < len and next < len.
            let handle = unsafe { *self.scratch_pending.get_unchecked(index) };
            next += 1;
            let Some(mut occupied) = self.map.occupied(handle) else {
                continue;
            };
            let (credit, boundary) = {
                let entry = occupied.state();
                (
                    entry
                        .credit()
                        .limit()
                        .get()
                        .saturating_sub(entry.pending.start().get()),
                    entry.boundary(0),
                )
            };
            let budget = if EARLY && unbound {
                u64::MAX
            } else {
                self.peer.budget(fresh)
            };
            let flow = credit.min(budget);
            if flow == 0 && matches!(boundary, send::Boundary::More) {
                if !EARLY {
                    let pending = occupied.state().has_pending();
                    if budget == 0
                        && controls.len() < usize::from(capacity.controls.get())
                        && let Some(slot) = controls.vacancy()
                        && !slot
                            .as_slice()
                            .iter()
                            .any(|item| item.kind() == frame::TYPE_DATA_BLOCKED)
                    {
                        let record = delivery::Control::DataBlocked(self.peer.data_credit.limit());
                        if encode::blocked(
                            control,
                            &mut self.peer.data_credit,
                            record,
                            path,
                            frames,
                            limit,
                            slot,
                        )? {
                            *elicit = true;
                        }
                    }
                    if credit == 0
                        && pending
                        && controls.len() < usize::from(capacity.controls.get())
                        && let Some(slot) = controls.vacancy()
                    {
                        let id = occupied.id();
                        let credit = occupied.credit_mut();
                        let record = delivery::Control::StreamDataBlocked(id, credit.limit());
                        if encode::blocked(control, credit, record, path, frames, limit, slot)? {
                            *elicit = true;
                        }
                    }
                }
                continue;
            }
            let room = limit.saturating_sub(
                frames
                    .as_ref()
                    .len()
                    .saturating_add(conn::STREAM_FRAME_OVERHEAD),
            );
            let take = flow.min(room as u64) as usize;
            if take == 0 && matches!(boundary, send::Boundary::More) {
                break;
            }
            let entry = occupied.state();
            if !matches!(entry.phase(), queue::Phase::Open | queue::Phase::Marked) {
                continue;
            }
            if !entry.has_pending() {
                continue;
            }
            // SAFETY: take leaves the maximum STREAM header in this same
            // admitted packet; the original occupied entry issues the source.
            let Some((owner, written)) =
                unsafe { occupied.write(take, frames, limit) }.map_err(|error| {
                    transmit::Admission::Payload {
                        error: error.into(),
                        requested: limit,
                    }
                })?
            else {
                break;
            };
            fresh += u64::from(written.len());
            vacancy.insert(journal::Entry::Fresh { owner, written });
            count += 1;
            *elicit = true;
            if EARLY && limit.saturating_sub(frames.as_ref().len()) <= conn::STREAM_FRAME_OVERHEAD {
                break;
            }
        }
        Ok(())
    }

    pub(in crate::conn) fn has_snapshot(&self) -> bool {
        !self.scratch_pending.is_empty()
    }

    /// A retained window owns one bounded cleanup turn after its last packet.
    pub(in crate::conn) fn has_work(&self, control: &control::Pending, permit: bool) -> bool {
        self.schedule_remaining != 0
            || !self.scratch_pending.is_empty()
            || self.map.has_work(control, permit)
    }

    pub(in crate::conn) fn wake_data(&mut self) {
        self.map.wake(queue::DATA);
    }

    pub(in crate::conn) fn retry_data(&mut self) {
        self.map.wake(queue::DATA | queue::ADVISORY);
    }

    pub(in crate::conn) fn wake_streams(&mut self, dir: Direction) {
        self.map.wake(queue::mask(dir));
    }

    pub(in crate::conn) fn wake_stream(&mut self, id: Id, registry: &Table) {
        if let Some((_, mut occupied)) = self.map.bind(id, registry) {
            occupied.refresh(true);
        }
    }

    pub(in crate::conn) fn snapshot(
        &mut self,
        control: &mut control::Pending,
        work: usize,
        permit: bool,
        admit: &Local,
    ) -> Result<(), control::Admission> {
        const {
            assert!(conn::STREAM_SCHEDULE_WORK_LIMIT <= u8::MAX as usize + 1);
        }
        if !self.scratch_consumed && !self.scratch_pending.is_empty() {
            return Ok(());
        }
        self.map
            .retain(&self.scratch_pending, &self.peer, control, permit);
        self.scratch_consumed = false;
        self.scratch_start = 0;
        let result = self.map.snapshot(
            &mut self.scratch_pending,
            &mut self.schedule_remaining,
            control,
            &self.peer,
            work,
            permit,
            admit,
        );
        if let Some(len) = NonZero::new(self.scratch_pending.len()) {
            self.scratch_start = (usize::from(self.schedule_phase) % len.get()) as u8;
        }
        if self.schedule_remaining == 0 {
            self.schedule_phase = if self.map.core.length() != 0 {
                self.schedule_phase.wrapping_add(1)
            } else {
                0
            };
        }
        result
    }

    pub(in crate::conn) fn set_credit(
        &mut self,
        peer: &param::Set,
        local: Initiator,
        early: bool,
        control: &mut control::Pending,
    ) {
        self.scratch_pending.clear();
        for index in (0..self.map.core.slot_count()).rev() {
            let Some(entry) = self.map.core.bind_at(index) else {
                continue;
            };
            let mut occupied = queue::Occupied {
                entry,
                data: &mut self.map.data,
            };
            let relative = streams::Relative::new(occupied.id(), local);
            let limit = queue::Entry::limit(Some(peer), relative);
            let credit = occupied.credit_mut();
            if early {
                credit.raise(limit, control);
            } else {
                credit.replace(limit, control);
            }
            occupied.refresh(true);
        }
    }

    pub(in crate::conn) fn reject_early(
        &mut self,
        control: &mut control::Pending,
    ) -> Result<(), conn::Error> {
        for index in (0..self.map.core.slot_count()).rev() {
            let Some(entry) = self.map.core.bind_at(index) else {
                continue;
            };
            let mut occupied = queue::Occupied {
                entry,
                data: &mut self.map.data,
            };
            occupied.reject_early(&mut self.deliveries, control)?;
            occupied.refresh(true);
        }
        self.peer.reject_early();
        Ok(())
    }
}
