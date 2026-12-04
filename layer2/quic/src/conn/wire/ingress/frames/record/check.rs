use crate::conn::wire::ingress::frames::record::{FrameRecord, Kind};
use crate::{conn, stream};
use conn::stream::state::{Access, State};
use conn::wire::ingress::frames;

pub(super) fn validate<'d, B: stream::Recv>(
    state: &State<'d, B>,
    records: &[FrameRecord<'_>],
    next: u64,
    cid: Option<&frames::PacketCid<'_>>,
) -> Result<(), conn::Error> {
    for record in records {
        match &record.kind {
            Kind::Ack { ranges, .. } if ranges.largest() >= next => {
                return Err(conn::Error::ProtocolViolation);
            }
            Kind::RetireConnectionId { .. } if cid.is_none() => {
                return Err(conn::Error::ProtocolViolation);
            }
            Kind::StreamDataBlocked => state.try_peer(record.id, Access::Receive)?,
            _ => {}
        }
    }
    Ok(())
}
