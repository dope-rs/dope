use crate::conn::stream::resident::slot::store::recv::map;
use o3::base::num::bounded;

use crate::{
    conn::{
        self,
        output::{
            control,
            control::journal::{self, records},
            delivery,
        },
        stream,
        stream::{
            event::queue,
            state::{receive::input, streams, streams::closed},
        },
        wire::ingress::frames::CommitPermit,
    },
    stream::release,
    wire::{
        frame,
        stream::{Direction, Id},
    },
};

impl<'d, B: crate::stream::Recv> stream::State<'d, B> {
    fn is_send_finished(&self, id: Id, stream: streams::Relative) -> bool {
        if stream.is_local() {
            let opened = stream.number() < *stream.direction().bind(&self.local_initiated.opened);
            opened && self.transmit.map().find(id, &self.resident).is_none()
        } else {
            self.is_send_done(id)
        }
    }

    fn release_peer(&mut self, dir: Direction, ctrl: &mut control::Pending) {
        let closed = *dir.bind(&self.peer_initiated.closed) + 1;
        let gate = (dir.bind(&self.peer_initiated.initial_max).bounded().get() / 2).max(1);
        if closed < gate {
            *dir.bind_mut(&mut self.peer_initiated.closed) = closed;
            return;
        }
        let current = *dir.bind(&self.peer_initiated.max);
        let next = current.get() + u64::from(closed);
        let next = bounded::U64::clamp(next);
        *dir.bind_mut(&mut self.peer_initiated.closed) = 0;
        if next > current {
            *dir.bind_mut(&mut self.peer_initiated.max) = next;
            let owner = dir.bind_mut(&mut self.peer_initiated.max_streams);
            match records::Records::new(ctrl).set_streams(owner, dir, next) {
                Ok(()) => self.receive.map.clear_stream(dir),
                Err(journal::Error::Vacant | journal::Error::Revision(_)) => {
                    self.receive.map.mark_streams(dir);
                }
            }
        }
    }

    pub(in crate::conn) fn close_recv(&mut self, id: Id, ctrl: &mut control::Pending) {
        let stream = streams::Relative::new(id, self.local());
        let dir = stream.direction();
        let local = stream.is_local()
            && matches!(dir, Direction::Bidi)
            && self.is_send_finished(id, stream);
        let count = if local {
            let Some(count) = self.local_initiated.active[0].checked_sub(1) else {
                return;
            };
            Some(count)
        } else {
            None
        };
        let Some(half) = closed::Half::try_receive(id, self.local()) else {
            return;
        };
        if self.closed.insert(half) != closed::Insertion::Inserted {
            return;
        }
        if !stream.is_local()
            && (matches!(dir, Direction::Uni) || self.is_send_finished(id, stream))
        {
            self.release_peer(dir, ctrl);
        } else if let Some(count) = count {
            self.local_initiated.active[0] = count;
        }
    }

    pub(in crate::conn) fn commit_seen(
        &mut self,
        permit: &CommitPermit<'_>,
        frame: input::Input,
        events: &mut queue::Permit<'_>,
    ) {
        let input::Input {
            key,
            id,
            offset,
            plan,
            boundary,
        } = frame;
        if self.is_recv_done(id) {
            return;
        }
        let stream::State {
            resident: table,
            receive: recv,
            ..
        } = self;
        let mut slots = recv.map.parts();
        let Some(mut slot) = slots.prepared(map::Id::new(id), key, table).insert(table) else {
            return;
        };
        slot.observe(*permit, offset, plan, boundary);
        if plan.len() != 0 || matches!(boundary, frame::Boundary::End) {
            slot.push_read(events, table);
        }
    }

    pub(in crate::conn) fn commit_reset(
        &mut self,
        reset: input::Reset,
        ctrl: &mut control::Pending,
        events: &mut queue::Permit<'_>,
    ) {
        let input::Reset {
            key,
            id,
            code,
            end,
            free,
        } = reset;
        if self.is_recv_done(id) {
            return;
        }
        let stream::State {
            resident: table,
            receive: recv,
            ..
        } = self;
        let mut slots = recv.map.parts();
        let retire = match slots.prepared(map::Id::new(id), key, table) {
            map::Slot::Occupied(mut slot) => {
                slot.reset(end);
                slot.push_reset(events, table, code);
                match slot.try_reclaim() {
                    Ok(reclaim) => {
                        reclaim.remove(table, ctrl);
                        true
                    }
                    Err(slot) => {
                        slot.retain(ctrl);
                        false
                    }
                }
            }
            map::Slot::Vacant(_) => {
                events.reset_orphan(id, code);
                true
            }
            map::Slot::Unavailable => return,
        };
        self.receive.connection_window.release(free);
        if retire {
            self.close_recv(id, ctrl);
        }
    }

    pub(in crate::conn) fn acknowledge<E: release::Sink>(
        &mut self,
        events: &mut queue::Pending,
        handle: delivery::StreamKey,
        ctrl: &mut control::Pending,
        evidence: &mut E,
    ) {
        let stream::State {
            resident, transmit, ..
        } = self;
        if let Some(id) = transmit.map.acknowledge(
            &mut transmit.deliveries, handle, resident, ctrl, events, evidence,
        ) {
            self.retire_send(events, id, ctrl);
        }
    }

    pub(in crate::conn) fn retire_reset<E: release::Sink>(
        &mut self,
        events: &mut queue::Pending,
        id: Id,
        ctrl: &mut control::Pending,
        evidence: &mut E,
    ) -> Result<(), conn::Error> {
        let stream::State {
            resident, transmit, ..
        } = self;
        if let Some(id) = transmit.map.retire_reset(&mut transmit.deliveries, id, resident, ctrl)? {
            self.retire_send(events, id, ctrl);
            evidence.release(
                Default::default(),
                crate::stream::send::admit::Source::new(id),
                release::Cause::ResetAcked,
            );
        }
        Ok(())
    }

    fn retire_send(&mut self, events: &mut queue::Pending, id: Id, ctrl: &mut control::Pending) {
        let local = self.local();
        let stream = streams::Relative::new(id, local);
        let dir = stream.direction();
        if stream.is_local() {
            if matches!(dir, Direction::Uni)
                || closed::Half::try_receive(id, local)
                    .is_some_and(|half| self.closed.contains(half))
            {
                let active = dir.bind_mut(&mut self.local_initiated.active);
                let Some(count) = active.checked_sub(1) else {
                    return;
                };
                *active = count;
                return;
            }
        } else if matches!(dir, Direction::Bidi) {
            let closed = self.is_recv_done(id);
            let half = closed::Half::peer_send(id);
            if self.closed.insert(half) == closed::Insertion::Inserted && closed {
                self.release_peer(Direction::Bidi, ctrl);
            }
            if closed {
                return;
            }
        }
        let stream::State {
            resident: table,
            receive: recv,
            ..
        } = self;
        let mut slots = recv.map.parts();
        let map::Slot::Occupied(slot) = slots.entry(map::Id::new(id), table) else {
            return;
        };
        if !slot.state().is_eof() || slot.state().is_reset() {
            return;
        }
        match slot.try_reclaim() {
            Ok(mut reclaim) => {
                reclaim.cancel_read(events, table);
                reclaim.remove(table, ctrl);
            }
            Err(slot) => {
                slot.retain(ctrl);
                return;
            }
        }
        self.close_recv(id, ctrl);
    }
}
