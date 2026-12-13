mod receiver;
mod registry;
mod sender;

pub use receiver::Receiver;
pub use registry::Registry;
pub use sender::Sender;

use dope::core::driver::schedule::clock;
use o3::{
    base::cell::region::{self, Identity},
    mem::rc,
};
use std::{mem, time};

use crate::{
    conn, errors,
    security::crypto,
    stream::{Recv, send::Limit},
    wire::packet::cid,
};
use conn::life::{self, status, status::phase::Close};

#[repr(C)]
pub struct Access<'conn, 'd, const DOMAIN: u8, B: Recv, const TRACKED: usize = 1, Z = ()> {
    pub(in crate::conn) machine: &'conn mut conn::Machine<'d, DOMAIN, B, TRACKED>,
    brand: Identity<'conn, 0, Z>,
}

impl<'conn, 'd, const DOMAIN: u8, B: Recv, const TRACKED: usize, Z>
    Access<'conn, 'd, DOMAIN, B, TRACKED, Z>
{
    pub(crate) fn new<N>(
        machine: &'conn mut conn::Machine<'d, DOMAIN, B, TRACKED>,
        seed: region::Seed<'conn, Z, N>,
    ) -> Self {
        Self {
            machine,
            brand: seed.token().proof(),
        }
    }

    pub(crate) const fn brand(&self) -> Identity<'conn, 0, Z> {
        self.brand
    }

    pub fn view(&self) -> status::View<'_, 'd, DOMAIN, B, TRACKED> {
        status::View { conn: self.machine }
    }

    pub fn send_limit(&self) -> &Limit {
        self.machine.streams.send_limit()
    }

    pub fn sender(&mut self) -> Sender<'_, 'conn, 'd, B, TRACKED, Z> {
        Sender {
            ready: sender::can_send(self.machine),
            streams: &mut self.machine.streams,
            control: &mut self.machine.protocol.control,
            peer: &mut self.machine.peer,
            brand: self.brand,
        }
    }

    pub fn receiver(&mut self) -> Receiver<'_, 'conn, 'd, B, TRACKED, Z> {
        Receiver {
            closing: self.machine.protocol.egress.lifecycle.state.is_closing(),
            streams: &mut self.machine.streams,
            control: &mut self.machine.protocol.control,
            effects: &mut self.machine.peer.reconcile,
            brand: self.brand,
        }
    }

    pub fn registry(&self) -> Registry<'_, 'conn, 'd, B, Z> {
        Registry {
            streams: &self.machine.streams,
            brand: self.brand,
        }
    }

    pub fn packets(&mut self) -> conn::Packets<'_, 'd, DOMAIN, B, TRACKED> {
        conn::Packets::new(self.machine)
    }

    pub fn try_loss(&mut self, now: time::Instant) -> Result<(), conn::Timing> {
        self.machine.mark(conn::Effects::RECOVERY);
        self.machine.try_loss(now)
    }

    pub fn set_ready(&mut self, ready: bool) {
        let ready = ready && !self.machine.protocol.egress.lifecycle.state.is_closing();
        self.machine.peer.reconcile.set_ready(ready);
    }

    pub fn set_deadline<'clock>(&mut self, due: Option<clock::Deadline<'clock>>) -> conn::Mutation {
        let due = match due {
            Some(due) if !self.machine.protocol.egress.lifecycle.state.is_closing() => {
                Some(due.into_raw())
            }
            _ => None,
        };
        let peer = &mut self.machine.peer;
        if peer.application_deadline == due && !peer.application_timeout {
            return conn::Mutation::Unchanged;
        }
        peer.application_deadline = due;
        peer.application_timeout = false;
        peer.reconcile.insert(conn::Effects::DEADLINE_EXACT);
        if due.is_some() {
            conn::Mutation::Replaced
        } else {
            conn::Mutation::Cleared
        }
    }

    pub fn close(&mut self, code: errors::Code, reason: Vec<u8>) {
        if self
            .machine
            .queue_close(Close::LocalApplication {
                error_code: code,
                reason,
            })
            .is_break()
        {
            self.machine.mark(conn::Effects::LIFECYCLE);
        }
    }

    pub fn try_saved(&mut self) -> Result<Option<life::Reconnect>, rc::Error> {
        let Some(route) = self.saved_route() else {
            return Ok(None);
        };
        let protocol = &mut self.machine.protocol;
        protocol
            .handshake
            .peer
            .try_saved(route, &protocol.path.origin)
    }

    pub(crate) fn take_final(&mut self) -> Option<life::Reconnect> {
        let route = self.saved_route()?;
        let protocol = &mut self.machine.protocol;
        protocol
            .handshake
            .peer
            .take_final(route, &mut protocol.path.origin)
    }

    fn saved_route(&self) -> Option<cid::Id> {
        self.machine
            .peer
            .transport_params
            .as_ref()?
            .identity()
            .initial()
            .copied()
    }

    pub fn update_keys(&mut self, now: clock::Moment<'d>) -> Result<(), conn::Error> {
        let now = now.into_raw();
        if self.machine.protocol.egress.lifecycle.state.is_closing() {
            return Err(conn::Error::KeyUpdate);
        }
        let (_, pto) = self.machine.try_pto()?;
        let ready = self.machine.protocol.egress.lifecycle.handshake_confirmed;
        if let Err(error) = self.machine.protocol.handshake.keys.update(ready, now, pto) {
            if matches!(
                error,
                conn::Error::Timing(_)
                    | conn::Error::Crypto(crypto::error::Error::KeyDimensions { .. })
                    | conn::Error::AeadLimitReached
            ) {
                self.machine.reject(&error);
            }
            return Err(error);
        }
        self.machine.mark(conn::Effects::TRANSMIT);
        Ok(())
    }
}

const _: () = {
    assert!(
        mem::size_of::<Access<'_, '_, 0, Vec<u8>>>()
            == mem::size_of::<&mut conn::Machine<'_, 0, Vec<u8>>>()
    );
    assert!(
        mem::align_of::<Access<'_, '_, 0, Vec<u8>>>()
            == mem::align_of::<&mut conn::Machine<'_, 0, Vec<u8>>>()
    );
    assert!(!mem::needs_drop::<Access<'_, '_, 0, Vec<u8>>>());
};
