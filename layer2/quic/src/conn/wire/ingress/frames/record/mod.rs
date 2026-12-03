use crate::errors::{self, detail};
use std::ops;

use self::crypto as chunks;
use crate::conn::stream::resident;
use crate::wire::ranges::plan;
use crate::{
    proto::recovery::pmtud,
    wire::{frame, packet::cid, stream, varint},
};
use frame::{ack::ranges, close, decode};
use plan::Record;

mod check;
pub(super) mod commit;
mod crypto;
pub(in crate::conn) mod sources;
mod storage;
pub(in crate::conn) use crypto::{Scratch, Spaces};

pub(in crate::conn) use storage::Records;
use storage::SendGroup;
pub(in crate::conn) use storage::{Group, Index, Storage};

#[derive(Clone, Copy, Default)]
#[repr(transparent)]
pub(in crate::conn) struct PayloadPlan(u64);

impl PayloadPlan {
    pub(in crate::conn) const fn record(self) -> Record {
        Record::from_bits(self.0 as u32)
    }

    const fn start(self) -> usize {
        (self.0 >> u32::BITS) as u16 as usize
    }

    pub(in crate::conn) fn range(self) -> ops::Range<usize> {
        let start = self.start();
        start..start + self.record().bytes()
    }

    fn set_record(&mut self, record: Record) {
        self.0 = u64::from(record.bits());
    }

    fn set_start(&mut self, start: usize) {
        self.0 = u64::from(self.0 as u32) | u64::from(start as u16) << u32::BITS;
    }
}

/// A row's kind, immutable identity, and kind-specific admission remain together.
pub(in crate::conn) struct FrameRecord<'wire> {
    id: stream::Id,
    kind: Kind<'wire>,
}

enum Kind<'wire> {
    Ping,
    Ack {
        delay: varint::VarInt,
        ranges: ranges::Validated<'wire>,
    },
    NewToken {
        token: ops::Range<usize>,
    },
    HandshakeDone,
    ConnectionClose {
        code: close::Code,
        reason: ops::Range<usize>,
    },
    NewConnectionId {
        notice: decode::Notice<cid::Ref<'wire>>,
        retire: decode::Retire,
    },
    RetireConnectionId {
        sequence_number: varint::VarInt,
    },
    PathChallenge {
        data: [u8; 8],
    },
    PathResponse {
        data: [u8; 8],
    },
    MaxData {
        maximum_data: varint::VarInt,
    },
    MaxStreamData {
        maximum_stream_data: varint::VarInt,
    },
    StreamDataBlocked,
    MaxStreams {
        direction: stream::Direction,
        max_streams: varint::VarInt,
    },
    Datagram(Datagram),
    Stream(StreamRecord),
    Reset(ResetRecord),
    Stop(StopRecord),
    Crypto(CryptoRecord),
}

struct Datagram {
    data: ops::Range<usize>,
    payload: Option<PayloadPlan>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Status {
    Drop,
    Stream,
    Transient,
}

pub(in crate::conn) struct StreamRecord {
    pub(in crate::conn) offset: varint::VarInt,
    pub(in crate::conn) data: ops::Range<usize>,
    pub(in crate::conn) boundary: frame::Boundary,
    pub(in crate::conn) key: Option<resident::Key>,
    pub(in crate::conn) payload: PayloadPlan,
    admission: Status,
}

struct ResetRecord {
    code: errors::Code,
    end: varint::VarInt,
    key: Option<resident::Key>,
    free: Option<u64>,
}

struct StopRecord {
    code: errors::Code,
    key: Option<resident::Key>,
    admitted: bool,
}

struct CryptoRecord {
    offset: varint::VarInt,
    data: ops::Range<usize>,
    step: chunks::Kind,
}

pub(super) struct Impact {
    pub(super) accepted_bytes: usize,
    pub(super) stream_slots: usize,
    pub(super) event_slots: usize,
    pub(super) flow_control_bytes: u64,
}

impl Impact {
    const fn none() -> Self {
        Self {
            accepted_bytes: 0,
            stream_slots: 0,
            event_slots: 0,
            flow_control_bytes: 0,
        }
    }
}

/// Parsing accounts for payloads while the initialized record owner admits rows.
pub(super) struct Build<'slots> {
    pub(super) bytes: usize,
    dgrams: usize,
    max: Option<u64>,
    pub(super) close: Option<Index<'slots>>,
}

impl<'slots> Build<'slots> {
    pub(super) fn try_bytes(current: usize, add: usize) -> Result<usize, detail::Plan> {
        let limit = u16::MAX as usize;
        let Some(total) = current.checked_add(add) else {
            return Err(detail::Plan::Bytes {
                current,
                additional: add,
                limit,
            });
        };
        if total > limit {
            return Err(detail::Plan::Bytes {
                current,
                additional: add,
                limit,
            });
        }
        Ok(total)
    }

    pub(super) fn new(dgrams: usize, max: Option<u64>) -> Self {
        Self {
            bytes: 0,
            dgrams,
            max,
            close: None,
        }
    }
}

impl<'wire> FrameRecord<'wire> {
    pub(in crate::conn) fn id(&self) -> stream::Id {
        self.id
    }

    pub(super) fn datagram(&self) -> Option<(&ops::Range<usize>, PayloadPlan)> {
        let Kind::Datagram(record) = &self.kind else {
            return None;
        };
        Some((&record.data, record.payload?))
    }

    pub(in crate::conn) fn stored_stream(&self) -> Option<&StreamRecord> {
        match &self.kind {
            Kind::Stream(stream) if stream.admission == Status::Stream => Some(stream),
            _ => None,
        }
    }

    fn is_receive_stream(&self) -> bool {
        matches!(&self.kind, Kind::Stream(record) if record.admission != Status::Drop)
    }

    pub(super) fn stored_dgram(&mut self) -> Option<(&ops::Range<usize>, &mut PayloadPlan)> {
        let Kind::Datagram(record) = &mut self.kind else {
            return None;
        };
        Some((&record.data, record.payload.as_mut()?))
    }
}

const _: () = assert!(pmtud::MAX_PMTU <= u16::MAX as u64);
