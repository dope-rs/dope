pub mod journal;
pub mod phase;
pub(crate) mod schedule;

use std::{mem, net, time};

use dope::core::driver::schedule::clock;

use crate::conn::Epoch;
use crate::conn::output::transmit::permit::fit;
use crate::conn::stream::{Access, resident::slot::store::recv::map, state::transmit::queue};
use crate::wire::stream::Id;
use crate::wire::{stream::Initiator, varint};
use crate::{conn, proto::param, stream};
use phase::Close;

#[derive(Clone, Copy)]
pub struct RawTime(());

impl RawTime {
    pub(crate) fn new() -> Self {
        Self(())
    }
}

pub struct View<
    'conn,
    'd,
    const DOMAIN: u8,
    B: stream::Recv = Vec<u8>,
    T = (),
    const TRACKED: usize = 1,
> {
    connection: &'conn conn::Machine<'d, DOMAIN, B, TRACKED>,
    time: T,
}

impl<const DOMAIN: u8, B: stream::Recv, T: Copy, const TRACKED: usize> Copy
    for View<'_, '_, DOMAIN, B, T, TRACKED>
{
}

impl<const DOMAIN: u8, B: stream::Recv, T: Copy, const TRACKED: usize> Clone
    for View<'_, '_, DOMAIN, B, T, TRACKED>
{
    fn clone(&self) -> Self {
        *self
    }
}

impl<'conn, 'd, const DOMAIN: u8, B: stream::Recv, T, const TRACKED: usize>
    View<'conn, 'd, DOMAIN, B, T, TRACKED>
{
    pub(in crate::conn) fn new(
        connection: &'conn conn::Machine<'d, DOMAIN, B, TRACKED>,
        time: T,
    ) -> Self {
        Self { connection, time }
    }

    pub(crate) fn untimed(self) -> View<'conn, 'd, DOMAIN, B, (), TRACKED> {
        View {
            connection: self.connection,
            time: (),
        }
    }

    pub fn is_recv_eof(&self, id: Id) -> Result<bool, conn::stream::Error> {
        Access::Receive.check(id, self.connection.peer.local)?;
        Ok(self.connection.streams.is_recv_eof(id))
    }

    pub fn has_recv_fin(&self, id: Id) -> Result<bool, conn::stream::Error> {
        Access::Receive.check(id, self.connection.peer.local)?;
        let streams = &self.connection.streams;
        Ok(streams
            .receive
            .map
            .find(map::Id::new(id), &streams.resident)
            .and_then(|resolved| resolved.state().final_size())
            .is_some()
            || streams.is_recv_done(id))
    }

    pub fn is_send_open(&self, id: Id) -> Result<bool, conn::stream::Error> {
        Access::Send.check(id, self.connection.peer.local)?;
        let streams = &self.connection.streams;
        if !streams.can_access(id, Access::Send) {
            return Ok(false);
        }
        Ok(streams
            .transmit
            .map
            .find(id, &streams.resident)
            .map_or_else(
                || id.initiator() != self.connection.peer.local && !streams.is_send_done(id),
                |entry| matches!(entry.phase(), queue::Phase::Open),
            ))
    }

    pub fn is_send_complete(&self, id: Id) -> Result<bool, conn::stream::Error> {
        Access::Send.check(id, self.connection.peer.local)?;
        let streams = &self.connection.streams;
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

    pub fn stopped(&self, id: Id) -> Result<Option<crate::errors::Code>, conn::stream::Error> {
        Access::Send.check(id, self.connection.peer.local)?;
        Ok(self
            .connection
            .streams
            .transmit
            .map
            .find(id, &self.connection.streams.resident)
            .and_then(|entry| entry.stop_error()))
    }

    pub fn has_events(&self) -> bool {
        !self.connection.streams.events.is_empty()
    }

    pub fn buffered(&self, id: Id) -> Result<usize, conn::stream::Error> {
        Access::Send.check(id, self.connection.peer.local)?;
        let streams = &self.connection.streams;
        Ok(streams
            .transmit
            .map
            .find(id, &streams.resident)
            .map_or(0, |entry| entry.buffered_len()))
    }

    pub fn stream_wire_bytes(&self) -> usize {
        self.connection.streams.transmit.map.wire_bytes()
    }

    pub fn stream_resident(&self) -> usize {
        self.connection.streams.transmit.map.resident()
    }

    pub fn stream_active(&self) -> usize {
        self.connection.streams.transmit.map.active_bytes()
    }

    pub fn stream_cached(&self) -> usize {
        self.connection.streams.transmit.map.cached()
    }

    pub fn stream_segments(&self) -> usize {
        self.connection.streams.transmit.map.segments()
    }

    pub fn state(&self) -> conn::State {
        self.connection.egress.lifecycle.state
    }

    pub fn is_opening(&self) -> bool {
        self.state() == conn::State::Handshaking
    }

    pub fn is_ready(&self) -> bool {
        self.state() == conn::State::Established
    }

    pub fn is_closed(&self) -> bool {
        self.state() == conn::State::Closed
    }

    pub fn is_closing(&self) -> bool {
        self.connection.is_closing()
    }

    pub fn is_confirmed(&self) -> bool {
        self.connection.egress.lifecycle.handshake_confirmed
    }

    pub fn close_reason(&self) -> Option<&'conn Close> {
        self.connection.egress.lifecycle.pending_close.as_ref()
    }

    pub fn peer_certificates(&self) -> Option<&'conn [rustls::pki_types::CertificateDer<'static>]> {
        self.connection.handshake.peer_certificates()
    }

    pub fn is_early(&self) -> bool {
        self.connection.handshake.peer.is_early()
    }

    pub fn window(&self) -> u64 {
        self.connection.egress.cc.metrics().window()
    }

    pub fn in_flight(&self) -> u64 {
        self.connection.egress.recovery.packet_journals.flight()
    }

    pub fn slow_limit(&self) -> u64 {
        self.connection.egress.cc.metrics().slow_limit()
    }

    pub fn unacked(&self, space: Epoch) -> usize {
        self.connection.egress.recovery.packet_journals.count(space)
    }

    pub fn smoothed_rtt(&self) -> Option<time::Duration> {
        self.connection.egress.recovery.rtt.smoothed_rtt
    }

    pub fn min_rtt(&self) -> Option<time::Duration> {
        self.connection.egress.recovery.rtt.min_rtt
    }

    pub(crate) fn gso(&self) -> Option<std::num::NonZero<u64>> {
        self.connection.path.gso
    }

    pub fn is_reset(&self) -> bool {
        self.connection.control.is_reset()
    }

    pub fn mtu(&self) -> u64 {
        self.connection.egress.cc.metrics().current_mtu()
    }

    pub fn peer_address(&self) -> Option<net::SocketAddr> {
        self.peer_route().map(crate::proto::path::Peer::addr)
    }

    pub fn peer_route(&self) -> Option<crate::proto::path::Peer> {
        self.connection.path.ingress().peer()
    }

    pub(crate) fn max_overhead(&self) -> usize {
        self.connection.path.output_max_overhead()
    }

    pub fn is_valid(&self) -> bool {
        self.connection.egress.activity.peer_address_validated
    }

    pub fn received(&self) -> u64 {
        self.connection.egress.activity.amplification_received
    }

    pub(crate) fn has_output(&self) -> bool {
        self.connection.control.has_probe_output()
    }

    pub fn local(&self) -> Initiator {
        self.connection.peer.local
    }

    pub fn params(&self) -> Option<&'conn param::Set> {
        self.connection.peer.transport_params.as_ref()
    }

    pub fn local_cid_entries(
        &self,
    ) -> impl Iterator<Item = (varint::VarInt, &'conn [u8])> + use<'conn, 'd, DOMAIN, B, T, TRACKED>
    {
        let connection: &'conn conn::Machine<'d, DOMAIN, B, TRACKED> = self.connection;
        connection.path.local.cids()
    }

    pub fn local_cids(
        &self,
    ) -> impl Iterator<Item = &'conn [u8]> + use<'conn, 'd, DOMAIN, B, T, TRACKED> {
        self.local_cid_entries().map(|(_, bytes)| bytes)
    }

    pub fn tx_queued(&self) -> usize {
        self.connection.egress.datagrams.pending_datagrams.len()
    }

    pub fn journal(&self) -> journal::Backing {
        journal::Backing::new(self.connection)
    }
}

impl<'conn, 'd, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>
    View<'conn, 'd, DOMAIN, B, RawTime, TRACKED>
{
    pub fn next_timer(&self) -> Option<time::Instant> {
        fit::timer_deadline(self.connection)
    }

    pub fn send_at(&self, ready_at: time::Instant) -> time::Instant {
        match self
            .connection
            .egress
            .cc
            .release()
            .or(self.connection.egress.activity.last_activity)
        {
            Some(at) => at.max(ready_at),
            None => ready_at,
        }
    }

    pub(crate) fn is_retry_due(&self, now: time::Instant) -> bool {
        self.connection.path.output_is_retry_due(now)
    }
}

impl<'conn, 'clock, 'd, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>
    View<'conn, 'd, DOMAIN, B, clock::Moment<'clock>, TRACKED>
{
    pub fn deadline(&self) -> Option<clock::Deadline<'clock>> {
        schedule::deadline(self.connection, self.time.into_raw(), true)
            .map(|at| self.time.deadline_at(at))
    }
}

const _: () = {
    assert!(mem::size_of::<View<'static, 'static, 0>>() == mem::size_of::<usize>());
    assert!(
        mem::size_of::<View<'static, 'static, 0, Vec<u8>, RawTime>>() == mem::size_of::<usize>()
    );
    assert!(
        mem::size_of::<View<'static, 'static, 0, Vec<u8>, clock::Moment<'static>>>()
            == mem::size_of::<(&conn::Machine<'static, 0, Vec<u8>>, time::Instant)>()
    );
};
