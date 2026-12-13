use rustls::Side;
use std::mem;

use crate::{
    conn,
    runtime::mux::auth::Boundary,
    security::qkdf,
    stream,
    wire::{packet::long::retry, stream::Initiator},
};
use conn::{
    output::{recovery::epochs, transmit::builder},
    wire::path::reset,
};

pub(super) enum Outcome {
    Ignored,
    Accepted,
}

pub(super) fn receive<'d, A: Boundary, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    input: &mut conn::Machine<'d, DOMAIN, B, TRACKED>,
    wire: &[u8],
    keys: A::Peer,
    token: &mut Option<reset::Token>,
) -> Result<Outcome, conn::Error> {
    let protocol = &mut input.protocol;
    let path = &mut protocol.path;
    if !matches!(input.peer.local, Initiator::Client)
        || protocol.control.probe.retried
        || !protocol.handshake.keys.long.can_retry()
        || path.origin.peer_first_scid.is_some()
    {
        return Ok(Outcome::Ignored);
    }
    let retry = retry::Ref::decode(wire).map_err(conn::Error::Long)?;
    let local = path.local.cid();
    let buf = &mut input.scratch.header;
    let Some(valid) = retry
        .verify_into(path.origin.original_dcid.as_ref_id(), local, buf)
        .map_err(conn::Error::Retry)?
    else {
        return Ok(Outcome::Ignored);
    };
    *token = None;
    let peer = valid.scid().into_owned();
    let update = path
        .peer
        .replacement::<A, true>(&path.origin, &peer, keys)?;
    let egress = &mut protocol.egress;
    let metrics = egress.cc.metrics();
    let limit = metrics.ceiling().min(metrics.current_mtu() as usize);
    let Some(number) = conn::Epoch::Initial.bind(&egress.recovery.spaces).next() else {
        input.close_now();
        input.mark(conn::Effects::LIFECYCLE);
        return Ok(Outcome::Ignored);
    };
    let plain = builder::initial_for(
        peer.len(),
        local.len(),
        valid.token().len(),
        limit,
        number.encoded_len(),
    );
    let hs = &mut protocol.handshake;
    if limit < conn::MIN_INITIAL_LEN || hs.crypto.bytes.is_empty(conn::Epoch::Initial) || plain <= 3
    {
        input.close_now();
        input.mark(conn::Effects::LIFECYCLE);
        return Err(conn::Error::PacketCeiling);
    }
    let keys = qkdf::Pair::try_new(peer.as_slice(), Side::Client)?;
    update.commit();
    *buf = path.origin.retry(mem::take(buf));
    path.origin.retry_source_cid = Some(peer);
    epochs::restart::<true, DOMAIN, B>(
        egress,
        &mut protocol.control,
        hs,
        &mut input.streams.state,
        path.ingress().peer(),
    );
    hs.crypto.retry();
    input.receive.packet_numbers.discard(conn::Epoch::Initial);
    input.receive.crypto.discard(conn::Epoch::Initial);
    hs.keys.long.replace(keys.peer, keys.local);
    protocol.control.probe.retried = true;
    input.mark(conn::Effects::SCHEDULER);
    Ok(Outcome::Accepted)
}

const _: () = assert!(usize::BITS >= u64::BITS);
