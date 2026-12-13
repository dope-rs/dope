use crate::{
    conn::{
        self, Effects, Machine, id,
        output::transmit::{self, Admission, batch},
        wire::{
            ingress::{self, events},
            packet,
            path::probe,
        },
    },
    errors,
    proto::recovery::pmtud,
    runtime::{mux::auth::Owned, routing::Plain},
    stream,
    wire::packet::long::Datagram,
};
use o3::{alloc::Global, buffer::bytes::bounded::Suffix};
use std::{ops, time};

pub struct Packets<'a, 'd, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    &'a mut Machine<'d, DOMAIN, B, TRACKED>,
);

impl<'a, 'd, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>
    Packets<'a, 'd, DOMAIN, B, TRACKED>
{
    pub fn new(machine: &'a mut Machine<'d, DOMAIN, B, TRACKED>) -> Self {
        Self(machine)
    }

    pub(crate) fn queue(&mut self, data: Vec<u8>) -> Result<(), errors::SendFailure<Vec<u8>>> {
        let Some(max) = self.0.view().payload_max() else {
            return Err(errors::SendFailure::Unsupported(data));
        };
        if data.len() > max {
            return Err(errors::SendFailure::TooLarge(data));
        }
        self.0.protocol.egress.datagrams.try_push(data)?;
        self.0.mark(Effects::TRANSMIT);
        Ok(())
    }

    pub fn try_datagram(&mut self, data: Vec<u8>) -> Result<(), errors::SendFailure<Vec<u8>>> {
        if self.0.protocol.egress.lifecycle.state.is_closing() {
            return Err(errors::SendFailure::Closed(data));
        }
        self.queue(data)
    }

    pub fn pop_datagram(&mut self) -> Option<B> {
        if self.0.protocol.egress.lifecycle.state.is_closing() {
            return None;
        }
        let result = self.0.receive.datagrams.pop_front();
        if result.is_some() {
            self.0.mark(Effects::NOTIFY);
        }
        result
    }

    pub fn try_probe(&mut self, data: [u8; 8]) -> Result<(), probe::Error> {
        let state = self.0.protocol.egress.lifecycle.state;
        if state != conn::State::Established {
            return Err(probe::Error::State { state, data });
        }
        self.0.protocol.control.probe.try_probe(data, None)?;
        self.0.mark(conn::Effects::TRANSMIT);
        Ok(())
    }

    pub fn cancel_probe(&mut self, data: [u8; 8]) {
        self.0
            .protocol
            .control
            .cancel(data, &mut self.0.peer.reconcile);
    }

    pub(crate) fn has_datagram(&self) -> bool {
        !self.0.receive.datagrams.is_empty()
    }
}

impl<'d, const DOMAIN: u8, B: stream::Recv> Packets<'_, 'd, DOMAIN, B, 0> {
    pub fn recv(
        &mut self,
        work: &mut conn::Workspace,
        wire: &mut [u8],
        now: time::Instant,
    ) -> Result<(), conn::Error> {
        let len = wire.len();
        ingress::receive::<Owned<Plain, id::Static>, DOMAIN, B, 0, _, _, _, _, _>(
            self.0,
            work,
            (None, ()),
            Datagram::protected(wire),
            (),
            now,
            events::Datagram::new(&mut (), (), (), len),
        )
        .0
    }

    pub fn send(&mut self, now: time::Instant) -> (Vec<Suffix>, Result<(), transmit::Error>) {
        let packets = if self.0.protocol.control.has_output() {
            1
        } else {
            conn::MAX_BATCH_PACKETS
        };
        let capacity = self
            .0
            .protocol
            .egress
            .datagrams
            .pending_datagrams
            .len()
            .min(packets);
        let mut out = match Global.try_vec(capacity) {
            Ok(out) => out,
            Err(error) => {
                return (
                    Vec::new(),
                    Err(Admission::Packets {
                        error,
                        requested: capacity,
                    }
                    .into()),
                );
            }
        };
        let limits = transmit::Limits::new(self.0, pmtud::MAX_PMTU as usize);
        let result =
            batch::fill::<DOMAIN, B, 0, _, 1>(self.0, &mut out, &(), now, packets, limits, ());
        (out, result)
    }

    pub fn send_into<'a>(
        &mut self,
        bytes: &'a mut Vec<u8>,
        ranges: &'a mut Vec<ops::Range<u16>>,
        now: time::Instant,
        packets: usize,
        maximum: usize,
    ) -> (
        impl ExactSizeIterator<Item = &'a mut [u8]> + use<'a, 'd, DOMAIN, B>,
        Result<(), transmit::Error>,
    ) {
        let maximum = maximum.min(self.0.protocol.egress.cc.metrics().current_mtu() as usize);
        let packets =
            packets
                .min(conn::MAX_BATCH_PACKETS)
                .min(if self.0.protocol.control.has_output() {
                    1
                } else {
                    conn::MAX_BATCH_PACKETS
                });
        packet::fill(self.0, bytes, ranges, now, packets, maximum)
    }
}
