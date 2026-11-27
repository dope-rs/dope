use crate::{conn, stream, wire::frame};
use conn::stream::{Access, State};
use conn::wire::ingress::frames;
use frames::record;
pub(super) fn validate<'d, B: stream::Recv>(
    state: &State<'d, B>,
    records: &[record::FrameRecord<'_>],
    next: u64,
    cid: Option<&frames::PacketCid<'_>>,
) -> Result<(), conn::Error> {
    for wire in records.iter().filter_map(record::FrameRecord::control) {
        match wire {
            frame::View::Ack { largest: last, .. } if last.get() >= next => {
                return Err(conn::Error::ProtocolViolation);
            }
            frame::View::RetireConnectionId { .. } if cid.is_none() => {
                return Err(conn::Error::ProtocolViolation);
            }
            frame::View::StreamDataBlocked { stream_id: id, .. } => {
                state.try_peer(*id, Access::Receive)?;
            }
            _ => {}
        }
    }
    Ok(())
}
