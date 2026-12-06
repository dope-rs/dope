use std::{net, time};

use dope::core::driver::schedule::clock;
use o3::base::cell::region;

use crate::{
    lookup::error,
    storage::queries::{Queries, StreamStatus, index, ledger, state, tx},
    wire::response,
};

/// Applies authenticated replies independently of server cookie cache generations.
pub(crate) fn udp<'d, const LANES: usize, const N: usize>(
    queries: &Queries<'_, 'd, LANES, N>,
    token: &mut region::Token<region::Identity<'d, 1>>,
    source: net::SocketAddr,
    packet: &[u8],
    now: time::Instant,
) {
    let Ok(msg) = response::Decoder::try_new(packet) else {
        return;
    };
    let id = msg.transaction();
    let retry = state::Retry::from_config(queries.config);
    let inner = queries.get_mut(token);
    let Some(branch) = inner.reg.ids.udp_owner(id) else {
        return;
    };
    let lane = branch.lane();
    if queries.is_cancelled(lane) {
        return;
    }
    let family = branch.family();
    let Some(wait) = inner.claim(lane, family, ledger::Filter::Live { id, now }) else {
        return;
    };
    let tx::Lease::Udp { cookie, .. } = wait.transaction() else {
        return;
    };
    let cookie = *cookie;
    let req = wait.request();
    if req.stream().is_some() || source != req.address() {
        return;
    }
    let Ok(data) = msg.udp::<N>(req.name(), family, cookie.client()) else {
        return;
    };
    let server = req.server();
    wait.udp(data, cookie, server, retry, now);
    inner.complete(lane, now);
}

pub(crate) fn try_stream<'d, const LANES: usize, const N: usize>(
    queries: &Queries<'_, 'd, LANES, N>,
    token: &mut region::Token<region::Identity<'d, 1>>,
    server: index::Server,
    packet: &[u8],
    now: clock::Moment<'d>,
) -> Result<StreamStatus, error::Packet> {
    let msg = response::Decoder::try_new(packet)?;
    let now = now.into_raw();
    let id = msg.transaction();
    let retry = state::Retry::from_config(queries.config);
    let inner = queries.get_mut(token);
    if let Some(branch) = inner.reg.ids.stream_owner(id) {
        let lane = branch.lane();
        if queries.is_cancelled(lane) {
            return Ok(StreamStatus::read(queries, token, server));
        }
        let family = branch.family();
        let applied = match inner.claim(lane, family, ledger::Filter::Live { id, now }) {
            Some(wait) => {
                let req = wait.request();
                if !matches!(wait.transaction(), tx::Lease::Tcp { .. })
                    || req.stream() != Some(server)
                {
                    false
                } else {
                    let decoded = msg.decode::<N>(req.name(), family);
                    match decoded {
                        Ok(reply) => wait.apply(reply, retry, now),
                        Err(error) => wait.failed(retry, now, error::Kind::Malformed(error)),
                    }
                    true
                }
            }
            None => false,
        };
        if applied {
            inner.complete(lane, now);
        }
    }
    Ok(StreamStatus::read(queries, token, server))
}
