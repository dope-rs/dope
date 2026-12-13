use std::{net, time};

use dope::core::driver::schedule::clock;
use o3::base::cell::region;

use crate::{
    lookup::error,
    query::family,
    storage::queries::{Index, Queries, StreamStatus, ledger, ledger::slot, state, tx},
    wire::{Id, packet::Packet, response},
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
    match branch.family() {
        family::Version::Four => {
            datagram::<net::Ipv4Addr, _, _>(inner, lane, id, msg, source, retry, now)
        }
        family::Version::Six => {
            datagram::<net::Ipv6Addr, _, _>(inner, lane, id, msg, source, retry, now)
        }
    }
}

fn datagram<F: state::Select, const LANES: usize, const N: usize>(
    inner: &mut ledger::Ledger<'_, LANES, N>,
    lane: Index,
    id: Id,
    msg: Packet<'_>,
    source: net::SocketAddr,
    retry: state::Retry,
    now: time::Instant,
) {
    let result = inner.claim::<F>(lane, ledger::Filter::Live { id, now }, |wait| {
        let tx::Lease::Udp { cookie, .. } = wait.transaction() else {
            return None;
        };
        let cookie = *cookie;
        let req = wait.request();
        if req.stream().is_some() || source != req.address() {
            return None;
        }
        let data = response::udp::<F, N>(msg, req.name(), cookie.client()).ok()?;
        let server = req.server();
        Some(wait.udp(data, cookie, server, retry, now))
    });
    if let Some(slot) = result {
        slot::complete(slot, now);
    }
}

fn stream<F: state::Select, const LANES: usize, const N: usize>(
    inner: &mut ledger::Ledger<'_, LANES, N>,
    lane: Index,
    id: Id,
    msg: Packet<'_>,
    server: crate::ServerIndex,
    retry: state::Retry,
    now: time::Instant,
) {
    let result = inner.claim::<F>(lane, ledger::Filter::Live { id, now }, |wait| {
        let req = wait.request();
        if !matches!(wait.transaction(), tx::Lease::Tcp { .. }) || req.stream() != Some(server) {
            return None;
        }
        Some(match response::decode::<F, N>(msg, req.name()) {
            Ok(reply) => wait.apply(reply, retry, now),
            Err(error) => wait.failed(retry, now, error::Kind::Malformed(error)),
        })
    });
    if let Some(slot) = result {
        slot::complete(slot, now);
    }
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
    if let Some(branch) = inner.reg.ids.stream_owner(id) {
        let lane = branch.lane();
        if queries.is_cancelled(lane) {
            return Ok(StreamStatus::read(queries, token, server));
        }
        let retry = state::Retry::from_config(queries.config);
        match branch.family() {
            family::Version::Four => {
                stream::<net::Ipv4Addr, _, _>(inner, lane, id, msg, server, retry, now);
            }
            family::Version::Six => {
                stream::<net::Ipv6Addr, _, _>(inner, lane, id, msg, server, retry, now);
            }
        }
    }
    Ok(StreamStatus::read(queries, token, server))
}
