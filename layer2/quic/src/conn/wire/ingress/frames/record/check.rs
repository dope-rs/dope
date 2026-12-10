use crate::conn::wire::ingress::frames::record::{FrameRecord, Kind};
use crate::{conn, stream};
use conn::stream::state::{Access, State};
use conn::wire::ingress::frames;

pub(super) struct Path {
    pub ordinary: bool,
    pub reply: bool,
    pub response: Option<usize>,
}

pub(super) fn validate<'d, B: stream::Recv>(
    state: &State<'d, B>,
    records: &[FrameRecord<'_>],
    next: u64,
    cid: Option<&frames::PacketCid<'_>>,
) -> Result<Path, conn::Error> {
    let mut result = Path {
        ordinary: false,
        reply: false,
        response: None,
    };
    for (index, record) in records.iter().enumerate() {
        match &record.kind {
            Kind::Ack(ack) if ack.ranges.largest() >= next => {
                return Err(conn::Error::ProtocolViolation);
            }
            Kind::RetireConnectionId { .. } if cid.is_none() => {
                return Err(conn::Error::ProtocolViolation);
            }
            Kind::StreamDataBlocked => {
                state.try_peer(record.id, Access::Receive)?;
                result.ordinary = true;
            }
            Kind::PathChallenge { .. } => result.reply = true,
            Kind::PathResponse { .. } => {
                result.response.get_or_insert(index);
            }
            Kind::NewConnectionId { .. } => {}
            _ => result.ordinary = true,
        }
    }
    Ok(result)
}
