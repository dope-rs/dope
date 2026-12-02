use o3::{
    alloc,
    depot::capacity::{self, Reason},
};

use std::{collections, num::NonZero};

use crate::conn::output::{Count, control};
use crate::security::crypto;
use crate::wire::packet::header;
use crate::{conn, proto::datagram};

mod batch;

pub(in crate::conn) mod builder;
mod effects;
pub(crate) mod packet;
pub(crate) mod permit;
mod stage;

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
    Packets {
        error: alloc::Error,
        requested: usize,
    },
    Segments {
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

impl Admission<crypto::Dimensions> {
    pub fn into_error(self) -> Admission {
        match self {
            Self::Amplification { bytes } => Admission::Amplification { bytes },
            Self::OuterAmplification { bytes, overhead } => {
                Admission::OuterAmplification { bytes, overhead }
            }
            Self::Crypto { needed, reason } => Admission::Crypto { needed, reason },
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
            Self::Packets { error, requested } => Admission::Packets { error, requested },
            Self::Segments { error, requested } => Admission::Segments { error, requested },
            Self::Payload { error, requested } => Admission::Payload { error, requested },
        }
    }
}

impl<'d, const DOMAIN: u8, B: crate::stream::Recv> conn::Machine<'d, DOMAIN, B, 0> {
    pub fn send(
        &mut self,
        now: std::time::Instant,
    ) -> (
        Vec<crate::wire::packet::long::retry::Suffix>,
        Result<(), Error>,
    ) {
        let packets = if self.control.has_probe_output() {
            1
        } else {
            conn::MAX_BATCH_PACKETS
        };
        let capacity = self.egress.datagrams.pending_datagrams.len().min(packets);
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
        let result = self.fill_output::<_, 0, 1>(
            &mut out,
            &(),
            now,
            packets,
            crate::proto::recovery::pmtud::MAX_PMTU as usize,
            &mut [],
        );
        (out, result)
    }
}

impl<'d, const DOMAIN: u8, B: crate::stream::Recv> conn::Machine<'d, DOMAIN, B, 0> {
    pub fn send_into<'a>(
        &mut self,
        bytes: &'a mut Vec<u8>,
        ranges: &'a mut Vec<std::ops::Range<u16>>,
        now: std::time::Instant,
        packets: usize,
        maximum: usize,
    ) -> (
        impl ExactSizeIterator<Item = &'a mut [u8]> + use<'a, 'd, DOMAIN, B>,
        Result<(), Error>,
    ) {
        let maximum = maximum.min(self.egress.cc.metrics().current_mtu() as usize);
        let packets =
            packets
                .min(conn::MAX_BATCH_PACKETS)
                .min(if self.control.has_probe_output() {
                    1
                } else {
                    conn::MAX_BATCH_PACKETS
                });
        bytes.clear();
        ranges.clear();
        let result = self.fill_output::<_, 0, 1>(
            &mut (&mut *bytes, &mut *ranges),
            &(),
            now,
            packets,
            maximum,
            &mut [],
        );
        // SAFETY: only successful publication appended to these cleared, exclusively held owners.
        let packets = unsafe {
            crate::conn::wire::packet::raw::packets(bytes.as_mut_slice(), ranges.as_slice())
        };
        (packets, result)
    }
}
