use crate::proto::path::Peer;
use dope::core::io::datagram::GsoBatch;
use o3::{
    alloc,
    depot::capacity::{self, Reason},
};

use std::{collections, num::NonZero, time};

use crate::conn::output::{Count, control};
use crate::conn::wire::packet::{Allocation, Batch, Fresh, Sink};
use crate::security::crypto;
use crate::stream;
use crate::wire::frame::decode::error;
use crate::wire::packet::{encode, header};
use crate::{
    conn, errors,
    proto::{datagram, recovery::pmtud},
};

mod batch;

pub(in crate::conn) mod builder;
mod effects;
mod failure;
pub use failure::Failure;
mod packet;
pub(crate) mod permit;
mod stage;

pub use effects::Effects;

#[derive(Clone, Debug, PartialEq)]
pub enum Admission<P = crypto::Error> {
    Amplification {
        bytes: NonZero<usize>,
    },
    OuterAmplification {
        bytes: NonZero<usize>,
        overhead: usize,
    },
    Crypto {
        needed: usize,
        reason: Reason,
    },
    Encoding {
        epoch: conn::Epoch,
        error: error::Fault,
    },
    Header {
        epoch: conn::Epoch,
        error: encode::Error,
    },
    Protection(P),
    Timing(conn::Timing),
    Datagram(datagram::Error),
    Datagrams(collections::TryReserveError),
    Control {
        records: capacity::Count,
        reason: Reason,
    },
    Packet {
        space: conn::Epoch,

        number: header::Number,

        controls: Count,

        streams: Count,
        reason: Reason,
    },
    Stream {
        records: usize,
        reason: Reason,
    },
    StreamCredit {
        sent: u64,
        additional: u64,
    },
    Segments {
        error: alloc::Error,
        requested: usize,
    },
    Packets {
        error: alloc::Error,
        requested: usize,
    },
    Payload {
        error: alloc::Error,
        requested: usize,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum Error {
    Admission(Admission),
    Timing(conn::Timing),
    Path(capacity::Reason),
    Finalize {
        admission: Admission,
        timing: conn::Timing,
    },
}

impl From<Admission> for Error {
    fn from(error: Admission) -> Self {
        Self::Admission(error)
    }
}

impl<P> From<(alloc::Error, usize)> for Admission<P> {
    fn from((error, requested): (alloc::Error, usize)) -> Self {
        Self::Payload { error, requested }
    }
}

impl<P> From<std::convert::Infallible> for Admission<P> {
    fn from(value: std::convert::Infallible) -> Self {
        match value {}
    }
}

impl<P> From<conn::Timing> for Admission<P> {
    fn from(error: conn::Timing) -> Self {
        Self::Timing(error)
    }
}

impl<P> From<control::Admission> for Admission<P> {
    fn from(error: control::Admission) -> Self {
        let control::Admission { records, reason } = error;
        Self::Control { records, reason }
    }
}

impl<P> From<Allocation> for Admission<P> {
    fn from(error: Allocation) -> Self {
        match error {
            Allocation::Segments {
                error,
                requested: need,
            } => Self::Segments {
                error,
                requested: need,
            },
            Allocation::Packets {
                error,
                requested: need,
            } => Self::Packets {
                error,
                requested: need,
            },
            Allocation::Payload {
                error,
                requested: need,
            } => Self::Payload {
                error,
                requested: need,
            },
        }
    }
}

impl Admission<crypto::Dimensions> {
    pub fn into_error(self) -> Admission {
        match self {
            Self::Amplification { bytes } => Admission::Amplification { bytes },
            Self::OuterAmplification { bytes, overhead } => {
                Admission::OuterAmplification { bytes, overhead }
            }
            Self::Crypto { needed, reason } => Admission::Crypto { needed, reason },
            Self::Encoding { epoch, error } => Admission::Encoding { epoch, error },
            Self::Header { epoch, error } => Admission::Header { epoch, error },
            Self::Protection(error) => Admission::Protection(error.into()),
            Self::Timing(error) => Admission::Timing(error),
            Self::Datagram(error) => Admission::Datagram(error),
            Self::Datagrams(error) => Admission::Datagrams(error),
            Self::Control { records, reason } => Admission::Control { records, reason },
            Self::Packet {
                space,
                number,
                controls,
                streams,
                reason,
            } => Admission::Packet {
                space,
                number,
                controls,
                streams,
                reason,
            },
            Self::Stream { records, reason } => Admission::Stream { records, reason },
            Self::StreamCredit { sent, additional } => Admission::StreamCredit { sent, additional },
            Self::Segments { error, requested } => Admission::Segments { error, requested },
            Self::Packets { error, requested } => Admission::Packets { error, requested },
            Self::Payload { error, requested } => Admission::Payload { error, requested },
        }
    }
}

#[repr(transparent)]
pub struct Emission<
    'a,
    'd,
    const DOMAIN: u8,
    B: stream::Recv = Vec<u8>,
    const RECONCILE: bool = false,
> {
    connection: &'a mut conn::Machine<'d, DOMAIN, B>,
}

#[derive(Clone, Copy)]
pub(crate) enum Destination {
    Direct,
    Network(Peer),
}

#[derive(Clone, Copy)]
pub(super) enum Policy {
    Direct,
    Fallback(Peer),
}

impl Destination {
    pub(crate) fn overhead(self) -> usize {
        self.network().map_or(0, Peer::overhead)
    }

    fn max_payload(self) -> u16 {
        self.network()
            .map_or(u16::MAX, |peer| peer.max_payload().get())
    }

    fn prefix(&self) -> &[u8] {
        match self {
            Self::Network(peer) => match peer.ticket() {
                Some(ticket) => ticket.as_bytes(),
                None => &[],
            },
            Self::Direct => &[],
        }
    }

    pub(crate) fn network(self) -> Option<Peer> {
        match self {
            Self::Direct => None,
            Self::Network(address) => Some(address),
        }
    }
}

impl Policy {
    fn resolve(self, routed: Option<Peer>) -> Option<Destination> {
        match self {
            Self::Direct => Some(match routed {
                Some(address) => Destination::Network(address),
                None => Destination::Direct,
            }),
            Self::Fallback(fallback) => Some(Destination::Network(match routed {
                Some(routed) => routed,
                None => fallback,
            })),
        }
    }
}

impl<'a, 'd, const DOMAIN: u8, B: stream::Recv, const RECONCILE: bool>
    Emission<'a, 'd, DOMAIN, B, RECONCILE>
{
    pub(in crate::conn) fn new(conn: &'a mut conn::Machine<'d, DOMAIN, B>) -> Self {
        Self { connection: conn }
    }

    /// Protects and commits one arena-owned DATAGRAM, retaining its arena loan.
    pub fn try_packet<'pool>(
        &mut self,
        packet: datagram::Packet<'pool>,
        now: time::Instant,
        max: usize,
    ) -> Result<datagram::Sealed<'pool>, errors::SendFailure<datagram::Packet<'pool>>> {
        self.try_packet_with(packet, now, max, Destination::Direct)
    }

    pub(crate) fn try_packet_to<'pool>(
        &mut self,
        packet: datagram::Packet<'pool>,
        now: time::Instant,
        max: usize,
        peer: Peer,
    ) -> Result<datagram::Sealed<'pool>, errors::SendFailure<datagram::Packet<'pool>>> {
        self.try_packet_with(
            packet,
            now,
            max.min(usize::from(peer.max_payload().get())),
            Destination::Network(peer),
        )
    }

    /// Returns every committed packet, including those emitted before an error.
    pub fn send(&mut self, now: time::Instant) -> (Vec<Vec<u8>>, Result<(), Error>) {
        let limit = if self
            .connection
            .path
            .output()
            .has_output(&self.connection.control)
        {
            1
        } else {
            conn::MAX_BATCH_PACKETS
        };
        let capacity = self
            .connection
            .egress
            .datagrams
            .pending_datagrams
            .len()
            .min(limit);
        let mut out = match alloc::VecExt::try_new(capacity) {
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
        let result = batch::Batch::new(&mut *self.connection, Policy::Direct, [], []).fill(
            &mut out,
            now,
            limit,
            pmtud::MAX_PMTU as usize,
        );
        match result {
            Ok(()) => (out, Ok(())),
            Err(error) => (out, Err(error)),
        }
    }

    pub fn send_batch(
        &mut self,
        batch: &mut Batch,
        now: time::Instant,
        packets: usize,
        bytes: usize,
    ) -> Result<(), Error> {
        let (slots, ceiling) = self.prepare(batch, packets, bytes);
        batch::Batch::new(&mut *self.connection, Policy::Direct, [], [])
            .fill(batch, now, slots, ceiling)
    }

    /// Fills `batch` and reports the effects successfully committed.
    /// Observation is compiled out of [`Self::send_batch`].
    pub fn send_effects(
        &mut self,
        batch: &mut Batch,
        now: time::Instant,
        packets: usize,
        bytes: usize,
    ) -> Result<Effects, Failure> {
        let (slots, ceiling) = self.prepare(batch, packets, bytes);
        let mut effects = Effects::EMPTY;
        let result = batch::Batch::new(&mut *self.connection, Policy::Direct, [], [&mut effects])
            .fill(batch, now, slots, ceiling);
        match result {
            Ok(()) => Ok(effects),
            Err(error) => Err(Failure { effects, error }),
        }
    }

    pub(crate) fn send_gso(
        &mut self,
        batch: &mut GsoBatch<'_>,
        now: time::Instant,
        packets: usize,
        bytes: usize,
        active: Peer,
    ) -> (Option<Destination>, Result<(), Error>) {
        let mut destination = None;
        let result = batch::Batch::new(
            &mut *self.connection,
            Policy::Fallback(active),
            [&mut destination],
            [],
        )
        .fill(batch, now, packets, bytes);
        (destination, result)
    }

    fn prepare(&mut self, batch: &mut impl Fresh, packets: usize, bytes: usize) -> (usize, usize) {
        let packet = bytes.min(self.connection.egress.cc.metrics().current_mtu() as usize);
        let slots = packets.min(conn::MAX_BATCH_PACKETS).min(
            if self
                .connection
                .path
                .output()
                .has_output(&self.connection.control)
            {
                1
            } else {
                conn::MAX_BATCH_PACKETS
            },
        );
        batch.prepare();
        (slots, packet)
    }

    pub(crate) fn send_into(
        &mut self,
        sink: &mut impl Sink,
        now: time::Instant,
        packets: usize,
        bytes: usize,
        active: Peer,
    ) -> Result<(), Error> {
        batch::Batch::new(&mut *self.connection, Policy::Fallback(active), [], [])
            .fill(sink, now, packets, bytes)
    }
}
