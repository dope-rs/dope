use crate::security::crypto::error;
use o3::{
    alloc,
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
    pub(crate) mtu: usize,
    maximum: usize,
}

impl Limits {
    pub(crate) fn new<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        conn: &conn::Machine<'_, DOMAIN, B, TRACKED>,
        maximum: usize,
    ) -> Self {
        Self {
            mtu: maximum.min(conn.protocol.egress.cc.metrics().current_mtu() as usize),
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
