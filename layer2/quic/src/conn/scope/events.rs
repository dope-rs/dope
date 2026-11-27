use crate::{conn, stream};
use conn::output::transmit::permit;
use conn::{
    scope::Access,
    stream::{BoundEvent, event::queue::Popped},
};
use std::time;

#[repr(transparent)]
pub(crate) struct Events<'access, 'd, const DOMAIN: u8, B: stream::Recv> {
    machine: &'access mut conn::Machine<'d, DOMAIN, B>,
}

pub(crate) struct Selected<'scope, 'd, const DOMAIN: u8, B: stream::Recv> {
    connection: Access<'scope, 'd, DOMAIN, B, true>,
    event: Popped,
}

impl<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: bool>
    Access<'_, 'd, DOMAIN, B, TRACKED>
{
    pub(crate) fn select_stream(&mut self) -> Option<Selected<'_, 'd, DOMAIN, B>> {
        let event = self.machine.streams.events.poll_mux()?;
        Some(Selected {
            connection: self.reborrow(),
            event,
        })
    }
}

impl<'d, const DOMAIN: u8, B: stream::Recv> Selected<'_, 'd, DOMAIN, B> {
    pub(crate) fn lend(&mut self) -> (Access<'_, 'd, DOMAIN, B, true>, BoundEvent<'_>) {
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

impl<'d, const DOMAIN: u8, B: stream::Recv> Events<'_, 'd, DOMAIN, B> {
    pub(super) fn new<'access>(
        machine: &'access mut conn::Machine<'d, DOMAIN, B>,
    ) -> Events<'access, 'd, DOMAIN, B> {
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
