use std::{net, time};

use dope::core::driver::schedule::clock;
use o3::base::cell::region;

use crate::{
    lookup::error,
    storage::queries::{Queries, StreamStatus, ledger::waiting::Reply, state},
    wire::packet::Packet,
};

/// Applies authenticated replies independently of server cookie cache generations.
pub(crate) fn udp<'d, const LANES: usize, const N: usize>(
    queries: &Queries<'_, 'd, LANES, N>,
    token: &mut region::Token<region::Identity<'d, 1>>,
    source: net::SocketAddr,
    packet: &[u8],
    now: time::Instant,
) {
    let Ok((id, msg)) = Packet::parse(packet) else {
        return;
    };
    let inner = queries.get_mut(token);
    let Some(branch) = inner.reg.ids.udp_owner(id) else {
        return;
    };
    let lane = branch.lane();
    if queries.is_cancelled(lane) {
        return;
    }
    let retry = state::Retry::from_config(queries.config);
    inner.settle(
        branch,
        now,
        retry,
        Reply {
            id,
            server: source,
            msg,
        },
    );
}

pub(crate) fn try_stream<'d, const LANES: usize, const N: usize>(
    queries: &Queries<'_, 'd, LANES, N>,
    token: &mut region::Token<region::Identity<'d, 1>>,
    server: crate::ServerIndex,
    packet: &[u8],
    now: clock::Moment<'d>,
) -> Result<StreamStatus, error::Packet> {
    let (id, msg) = Packet::parse(packet)?;
    let now = now.into_raw();
    let inner = queries.get_mut(token);
    if let Some(branch) = inner.reg.ids.stream_owner(id)
        && !queries.is_cancelled(branch.lane())
    {
        let retry = state::Retry::from_config(queries.config);
        inner.settle(branch, now, retry, Reply { id, server, msg });
    }
    Ok(StreamStatus::read(queries, token, server))
}
