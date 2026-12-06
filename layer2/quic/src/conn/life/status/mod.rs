use crate::conn::output::control;
pub mod journal;
pub mod phase;

use std::{mem, time};

use crate::conn::output::{self, transmit::permit::fit};
use crate::conn::stream::{
    Error,
    state::{Access, transmit::queue},
};
use crate::conn::wire::{path, tls};
use crate::proto::datagram;
use crate::wire::stream::Id;
use crate::{conn, errors, stream};

pub struct View<'conn, 'd, const DOMAIN: u8, B: stream::Recv = Vec<u8>, const TRACKED: usize = 1> {
    pub(in crate::conn) conn: &'conn conn::Machine<'d, DOMAIN, B, TRACKED>,
}

impl<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize> Copy
    for View<'_, '_, DOMAIN, B, TRACKED>
{
}

impl<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize> Clone
    for View<'_, '_, DOMAIN, B, TRACKED>
{
    fn clone(&self) -> Self {
        *self
    }
}

impl<'conn, 'd, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>
    View<'conn, 'd, DOMAIN, B, TRACKED>
{
    pub fn payload_max(&self) -> Option<usize> {
        let peer = self
            .conn
            .peer
            .transport_params
            .as_ref()
            .and_then(|params| params.flow().datagram())?;
        if peer == 0 {
            return None;
        }
        let by_peer = usize::try_from(peer).ok()?.saturating_sub(1);
        let bytes = usize::try_from(self.conn.protocol.egress.cc.metrics().current_mtu())
            .ok()?
            .min(usize::from(
                self.conn.protocol.path.address.max_payload().get(),
            ));
        let by_pmtu = datagram::Arena::payload_max(bytes, self.conn.protocol.path.peer.id().len())?;
        Some(by_peer.min(by_pmtu))
    }

    pub fn try_eof(&self, id: Id) -> Result<bool, Error> {
        Access::Receive.check(id, self.conn.peer.local)?;
        Ok(self.conn.streams.is_recv_eof(id))
    }

    pub fn try_fin(&self, id: Id) -> Result<bool, Error> {
        Access::Receive.check(id, self.conn.peer.local)?;
        let streams = &self.conn.streams;
        Ok(streams
            .resident
            .find::<false>(id)
            .and_then(|(_, slot)| streams.receive.map.current(slot))
            .and_then(|entry| entry.state().final_size())
            .is_some()
            || streams.is_recv_done(id))
    }

    pub fn try_open(&self, id: Id) -> Result<bool, Error> {
        Access::Send.check(id, self.conn.peer.local)?;
        let streams = &self.conn.streams;
        if !streams.can_access(id, Access::Send) {
            return Ok(false);
        }
        Ok(streams
            .transmit
            .map
            .find(id, &streams.resident)
            .map_or_else(
                || id.initiator() != self.conn.peer.local && !streams.is_send_done(id),
                |entry| matches!(entry.phase(), queue::Phase::Open),
            ))
    }

    pub fn try_done(&self, id: Id) -> Result<bool, Error> {
        Access::Send.check(id, self.conn.peer.local)?;
        let streams = &self.conn.streams;
        if streams.is_send_done(id) {
            return Ok(true);
        }
        Ok(match streams.transmit.map.find(id, &streams.resident) {
            Some(entry) => matches!(entry.phase(), queue::Phase::Acked),
            None => {
                id.initiator() == streams.local()
                    && id.number() < *id.direction().bind(&streams.local_initiated.opened)
            }
        })
    }

    pub fn try_stopped(&self, id: Id) -> Result<Option<errors::Code>, Error> {
        Access::Send.check(id, self.conn.peer.local)?;
        Ok(self
            .conn
            .streams
            .transmit
            .map
            .find(id, &self.conn.streams.resident)
            .and_then(|entry| entry.stop_error()))
    }

    pub fn try_buffered(&self, id: Id) -> Result<usize, Error> {
        Access::Send.check(id, self.conn.peer.local)?;
        let streams = &self.conn.streams;
        Ok(streams
            .transmit
            .map
            .find(id, &streams.resident)
            .map_or(0, |entry| entry.buffered_len()))
    }

    pub fn has_events(&self) -> bool {
        !self.conn.streams.events.is_empty()
    }

    pub fn send(&self) -> &'conn queue::Map<'d> {
        &self.conn.streams.transmit.map
    }

    pub fn output(&self) -> &'conn output::Egress {
        &self.conn.protocol.egress
    }

    pub fn path(&self) -> &'conn path::State {
        &self.conn.protocol.path
    }

    pub fn tls(&self) -> &'conn tls::Handshake<DOMAIN> {
        &self.conn.protocol.handshake
    }

    pub fn peer(&self) -> &'conn conn::PeerState<TRACKED> {
        &self.conn.peer
    }

    pub fn control(&self) -> &'conn control::State {
        &self.conn.protocol.control
    }

    pub fn next_timer(&self) -> Option<time::Instant> {
        fit::timer_deadline(self.conn)
    }

    pub fn send_at(&self, ready_at: time::Instant) -> time::Instant {
        match self.conn.protocol.egress.cc.release().or(self
            .conn
            .protocol
            .egress
            .activity
            .last_activity)
        {
            Some(at) => at.max(ready_at),
            None => ready_at,
        }
    }
}

const _: () = assert!(mem::size_of::<View<'_, '_, 0>>() == mem::size_of::<usize>());
