use std::{net, time};

use dope::core::driver::schedule::clock;
use o3::base::cell::region;

use crate::{
    lookup::error,
    query::family,
    storage::queries::{Index, Queries, StreamStatus, index, ledger, state, tx},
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
    match branch.family() {
        family::Version::Four => {
            datagram::<net::Ipv4Addr, _, _>(inner, lane, msg, source, retry, now)
        }
        family::Version::Six => {
            datagram::<net::Ipv6Addr, _, _>(inner, lane, msg, source, retry, now)
        }
    }
}

fn datagram<F: state::Select, const LANES: usize, const N: usize>(
    inner: &mut ledger::Ledger<'_, LANES, N>,
    lane: Index,
    msg: response::Decoder<'_>,
    source: net::SocketAddr,
    retry: state::Retry,
    now: time::Instant,
) {
    let id = msg.transaction();
    let Some(wait) = inner.claim::<F>(lane, ledger::Filter::Live { id, now }) else {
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
    let Ok(data) = msg.udp::<F, N>(req.name(), cookie.client()) else {
        return;
    };
    let server = req.server();
    wait.udp(data, cookie, server, retry, now);
    inner.complete(lane, now);
}

fn stream<F: state::Select, const LANES: usize, const N: usize>(
    inner: &mut ledger::Ledger<'_, LANES, N>,
    lane: Index,
    msg: response::Decoder<'_>,
    server: index::Server,
    retry: state::Retry,
    now: time::Instant,
) {
    let id = msg.transaction();
    let Some(wait) = inner.claim::<F>(lane, ledger::Filter::Live { id, now }) else {
        return;
    };
    let req = wait.request();
    if !matches!(wait.transaction(), tx::Lease::Tcp { .. }) || req.stream() != Some(server) {
        return;
    }
    match msg.decode::<F, N>(req.name()) {
        Ok(reply) => wait.apply(reply, retry, now),
        Err(error) => wait.failed(retry, now, error::Kind::Malformed(error)),
    }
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
        match branch.family() {
            family::Version::Four => {
                stream::<net::Ipv4Addr, _, _>(inner, lane, msg, server, retry, now);
            }
            family::Version::Six => {
                stream::<net::Ipv6Addr, _, _>(inner, lane, msg, server, retry, now);
            }
        }
    }
    Ok(StreamStatus::read(queries, token, server))
}
