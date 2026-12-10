use crate::conn::stream::state::transmit::{self, log, peer, queue};
use crate::conn::{
    self,
    life::options::capacity,
    output::{
        control::{self, encode},
        journals,
        transmit::{Admission, packet::records::Frames},
    },
    stream::state::{Local, resident::table::Table, streams},
};
use crate::proto::param;
use crate::wire::{
    stream::{Direction, Id, Initiator},
    varint::VarInt,
};
use log::journal;

pub(in crate::conn) struct State<'d> {
    pub(in crate::conn) scratch_pending: Vec<queue::Handle>,
    pub(in crate::conn) deliveries: journal::Journal,
    pub(in crate::conn) map: queue::Map<'d>,
    pub(in crate::conn) peer: peer::Peer,
}

/// One loan of the cleared packet scratch covers every frame admitted in this turn.
pub(super) struct Selection<'a, 'scratch, const C: usize, const S: usize> {
    packet: &'a mut Frames<'scratch, C, S>,
    slots: usize,
}

impl<'a, 'scratch, const C: usize, const S: usize> Selection<'a, 'scratch, C, S> {
    pub(super) fn into_parts(self) -> (&'a mut Frames<'scratch, C, S>, usize) {
        (self.packet, self.slots)
    }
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
            deliveries: journal::Journal::new(journal),
            map,
            peer: peer::Peer::new(queue::Credit::new(VarInt::ZERO)),
        }
    }

    /// # Safety
    /// The cleared BASE_PMTU scratch admits all selections in this packet turn.
    pub(in crate::conn) unsafe fn write<
        const EARLY: bool,
        W: encode::raw::Transaction,
        const C: usize,
        const S: usize,
    >(
        &mut self,
        control: &mut control::State,
        unbound: bool,
        packet: &mut Frames<'_, C, S>,
        extras: usize,
        capacity: journals::Demand,
        frames: &mut W,
    ) -> Result<u64, Admission> {
        let slots = conn::MAX_FRAMES_PER_PACKET - packet.streams.len() - extras;
        let batch = Selection { packet, slots };
        transmit::raw::select::<EARLY, _, C, S>(self, control, unbound, batch, capacity, frames)
    }

    pub(in crate::conn) fn has_snapshot(&self) -> bool {
        !self.scratch_pending.is_empty()
    }

    /// A retained window owns one bounded cleanup turn after its last packet.
    pub(in crate::conn) fn has_work(&self, control: &control::State, permit: bool) -> bool {
        self.map.data.schedule.has_work(
            &self.map.core,
            !self.scratch_pending.is_empty(),
            control,
            permit,
        )
    }

    pub(in crate::conn) fn wake_data(&mut self) {
        self.map.data.schedule.wake(queue::DATA);
    }

    pub(in crate::conn) fn retry_data(&mut self) {
        self.map.data.schedule.wake(queue::DATA | queue::ADVISORY);
    }

    pub(in crate::conn) fn wake_streams(&mut self, dir: Direction) {
        self.map.data.schedule.wake(queue::mask(dir));
    }

    pub(in crate::conn) fn wake_stream(&mut self, id: Id, registry: &Table) {
        if let Some((_, slot)) = registry.find::<true>(id)
            && let Some(mut occupied) = self.map.bind(slot, id)
        {
            occupied.refresh();
        }
    }

    pub(in crate::conn) fn snapshot(
        &mut self,
        control: &mut control::State,
        work: usize,
        permit: bool,
        admit: &Local,
    ) -> Result<(), control::Admission> {
        self.map.data.schedule.snapshot(
            &mut self.map.core,
            &mut self.scratch_pending,
            &self.peer,
            control,
            (work, permit),
            admit,
        )
    }

    pub(in crate::conn) fn set_credit(
        &mut self,
        peer: &param::Set,
        local: Initiator,
        early: bool,
        control: &mut control::State,
    ) {
        self.scratch_pending.clear();
        for index in (0..self.map.core.slot_count()).rev() {
            let Some(mut occupied) = self.map.at(index) else {
                continue;
            };
            let relative = streams::Relative::new(occupied.id(), local);
            let limit = queue::Entry::limit(Some(peer), relative);
            let credit = occupied.credit_mut();
            if early {
                credit.raise(limit, control);
            } else {
                credit.replace(limit, control);
            }
            occupied.refresh();
        }
    }

    pub(in crate::conn) fn reject_early(
        &mut self,
        control: &mut control::State,
    ) -> Result<(), conn::Error> {
        for index in (0..self.map.core.slot_count()).rev() {
            let Some(mut occupied) = self.map.at(index) else {
                continue;
            };
            occupied.reject_early(&mut self.deliveries, control)?;
            occupied.refresh();
        }
        self.peer.reject_early();
        Ok(())
    }
}

const _: () = {
    assert!(conn::STREAM_SCHEDULE_CAPACITY <= u8::MAX as usize + 1);
    assert!(conn::STREAM_FRAME_OVERHEAD < 1 << 6);
    assert!(conn::MAX_FRAMES_PER_PACKET * 4 <= crate::proto::recovery::pmtud::BASE_PMTU as usize);
};
