use crate::{conn, stream};
use conn::output::transmit::permit;
use conn::{
    scope::Access,
    stream::{BoundEvent, event::queue::Popped},
};
use o3::buffer;
use std::time;

#[repr(transparent)]
pub(crate) struct Events<'access, const DOMAIN: u8, B: stream::Recv, D: buffer::raw::Segment> {
    machine: &'access mut conn::Machine<DOMAIN, B, D>,
}

pub(crate) struct Selected<'scope, const DOMAIN: u8, B: stream::Recv, D: buffer::raw::Segment> {
    connection: Access<'scope, DOMAIN, B, true, D>,
    event: Popped,
}

impl<const DOMAIN: u8, B: stream::Recv, const TRACKED: bool, D: buffer::raw::Segment>
    Access<'_, DOMAIN, B, TRACKED, D>
{
    pub(crate) fn select_stream(&mut self) -> Option<Selected<'_, DOMAIN, B, D>> {
        let event = self.machine.streams.events.poll_mux()?;
        Some(Selected {
            connection: self.reborrow(),
            event,
        })
    }
}

impl<const DOMAIN: u8, B: stream::Recv, D: buffer::raw::Segment> Selected<'_, DOMAIN, B, D> {
    pub(crate) fn lend(&mut self) -> (Access<'_, DOMAIN, B, true, D>, BoundEvent<'_>) {
        let connection = self.connection.reborrow();
        let event = BoundEvent::new(
            connection.brand(),
            self.event.event(),
            self.event.stream_key(),
        );
        (connection, event)
    }

    pub(crate) fn finish(self, accept: bool) {
        self.connection.machine.streams.finish_mux(accept);
    }
}

impl<const DOMAIN: u8, B: stream::Recv, D: buffer::raw::Segment> Events<'_, DOMAIN, B, D> {
    pub(super) fn new(machine: &mut conn::Machine<DOMAIN, B, D>) -> Events<'_, DOMAIN, B, D> {
        Events { machine }
    }

    pub(crate) fn retry(&mut self, now: time::Instant) -> Option<time::Instant> {
        permit::reconcile(self.machine, now)
    }

    pub(crate) fn mark(&mut self, bits: u8) {
        self.machine.peer.reconcile.insert(bits);
    }

    pub(crate) fn merge(&mut self, effects: conn::Effects) {
        self.machine.peer.reconcile.merge(effects);
    }

    pub(crate) fn take(&mut self) -> conn::Effects {
        self.machine.peer.reconcile.take()
    }

    pub(crate) fn early(&mut self) -> conn::Early {
        let effects = &mut self.machine.peer.reconcile;
        if effects.contains(conn::Effects::EARLY_DATA_REJECTED) {
            effects.remove(conn::Effects::EARLY_DATA_REJECTED);
            conn::Early::Rejected
        } else {
            conn::Early::None
        }
    }

    pub(crate) fn has_stream(&self) -> bool {
        !self.machine.streams.events.is_empty()
    }

    pub(crate) fn has_datagram(&self) -> bool {
        !self.machine.receive.datagrams.is_empty()
    }
}
