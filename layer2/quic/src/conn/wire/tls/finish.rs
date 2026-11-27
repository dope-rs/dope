use crate::{
    conn::{self, wire::path},
    proto::param,
    wire::stream::Initiator,
};

pub(super) fn try_check_peer(
    peer: &param::Set,
    path: &path::State,
    saved: Option<&param::Set>,
    local: Initiator,
    early: bool,
) -> Result<(), conn::Error> {
    let id = peer.identity();
    let want = path
        .origin
        .peer_first_scid
        .as_ref()
        .ok_or(conn::Error::TransportParameterMismatch)?;
    let got = id
        .initial()
        .ok_or(conn::Error::TransportParameterMismatch)?;
    if got != want {
        return Err(conn::Error::TransportParameterMismatch);
    }
    match local {
        Initiator::Client => {
            if id.original() != Some(&path.origin.original_dcid) {
                return Err(conn::Error::TransportParameterMismatch);
            }
            if id.retry() != path.origin.retry_source_cid.as_ref() {
                return Err(conn::Error::TransportParameterMismatch);
            }
            if id.has_address() && got.is_empty() {
                return Err(conn::Error::TransportParameterMismatch);
            }
            if early && let Some(saved) = saved {
                try_early(peer, saved)?;
            }
        }
        Initiator::Server => {
            if id.original().is_some()
                || id.retry().is_some()
                || id.reset().is_some()
                || id.has_address()
            {
                return Err(conn::Error::TransportParameterMismatch);
            }
        }
    }
    Ok(())
}

fn try_early(new: &param::Set, saved: &param::Set) -> Result<(), conn::Error> {
    let new_id = new.identity();
    let old_id = saved.identity();
    let new = new.flow();
    let old = saved.flow();
    if new_id.cid_limit() < old_id.cid_limit()
        || new.initial_data() < old.initial_data()
        || new.local_bidi() < old.local_bidi()
        || new.remote_bidi() < old.remote_bidi()
        || new.stream_uni() < old.stream_uni()
        || new.bidi_count() < old.bidi_count()
        || new.uni_count() < old.uni_count()
    {
        return Err(conn::Error::TransportParameterMismatch);
    }
    if let Some(old) = old.datagram()
        && new.datagram().unwrap_or(0) < old
    {
        return Err(conn::Error::ProtocolViolation);
    }
    Ok(())
}
