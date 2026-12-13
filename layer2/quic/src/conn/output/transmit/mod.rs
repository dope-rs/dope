use crate::security::crypto::error;
use dope::runtime::civil;
use o3::{
    alloc,
    base::{Zero, time},
    depot::capacity::{self, Reason},
};

use std::{collections, convert::Infallible, num::NonZero};

use crate::conn::output::{Count, control};
use crate::wire::packet::header;
use crate::{conn, proto::datagram, stream};

pub(crate) mod batch;

pub(in crate::conn) mod builder;
pub(crate) mod packet;
pub(crate) mod permit;
mod stage;

#[derive(Clone, Copy)]
pub(crate) struct Limits {
    mtu: usize,
    maximum: usize,
}

impl Limits {
    pub(crate) fn new<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        conn: &conn::Machine<'_, DOMAIN, B, TRACKED>,
        maximum: usize,
    ) -> Self {
        Self {
            mtu: maximum.min(conn.protocol.egress.cc.metrics().mtu().get()),
            maximum,
        }
    }

    pub(crate) fn bounded<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        conn: &conn::Machine<'_, DOMAIN, B, TRACKED>,
        maximum: NonZero<usize>,
    ) -> (Self, NonZero<usize>) {
        let mtu = maximum.min(conn.protocol.egress.cc.metrics().mtu());
        let limits = Self {
            mtu: mtu.get(),
            maximum: maximum.get(),
        };
        (limits, mtu)
    }

    pub(in crate::conn) const fn fixed(maximum: usize) -> Self {
        Self {
            mtu: maximum,
            maximum,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Admission<P = error::Error> {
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
    EmptyPacket(Zero),
    Contributor(crate::Contributor),
    Civil(civil::Error),
    Expiry(time::Shift),
    ConnectionIdLimit,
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
    fn from((error, needed): (alloc::Error, usize)) -> Self {
        Self::Payload {
            error,
            requested: needed,
        }
    }
}

impl<P> From<Infallible> for Admission<P> {
    fn from(value: Infallible) -> Self {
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

impl Admission<error::Dimensions> {
    pub fn into_error(self) -> Admission {
        match self {
            Self::Amplification { bytes } => Admission::Amplification { bytes },
            Self::OuterAmplification { bytes, overhead } => {
                Admission::OuterAmplification { bytes, overhead }
            }
            Self::Crypto { needed, reason } => Admission::Crypto { needed, reason },
            Self::Protection(error) => Admission::Protection(error.into()),
            Self::EmptyPacket(error) => Admission::EmptyPacket(error),
            Self::Contributor(record) => Admission::Contributor(record),
            Self::Civil(error) => Admission::Civil(error),
            Self::Expiry(error) => Admission::Expiry(error),
            Self::ConnectionIdLimit => Admission::ConnectionIdLimit,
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
            Self::StreamCredit {
                sent,
                additional: added,
            } => Admission::StreamCredit {
                sent,
                additional: added,
            },
            Self::Packets {
                error,
                requested: needed,
            } => Admission::Packets {
                error,
                requested: needed,
            },
            Self::Segments {
                error,
                requested: needed,
            } => Admission::Segments {
                error,
                requested: needed,
            },
            Self::Payload {
                error,
                requested: needed,
            } => Admission::Payload {
                error,
                requested: needed,
            },
        }
    }
}
