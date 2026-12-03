use dope_core::driver::{route::Identity, schedule::ready};
use dope_net::link::egress::{Charge, data, load};
use o3::{base::cell::region, buffer::resident::bound, mem};

use crate::network::{
    conn::{
        egress::{self, credit, exec, reserve::exact},
        pool,
        slot::types,
    },
    listener::{
        Queue,
        conn::write::{self, direct, error},
        writer::{flow, memory, state},
    },
    wire,
};

pub enum Failure {
    Payload(load::Error),
    Capacity(write::Reject),
    Mismatch(error::Cause),
    Reserve(exact::Failure),
    Bound { charge: Charge, maximum: usize },
}

pub fn prepare<'d, B, G>(value: B) -> Result<egress::NonEmpty<B, G>, mem::Rejected<B, Failure>>
where
    B: data::raw::Payload<'d>,
    G: bound::Bound,
{
    let charge = Charge::of(&value);
    if let bound::Limit::AtMost(maximum, _) = G::LIMIT
        && charge.resident().get() > maximum
    {
        return Err(mem::Rejected::new(
            value,
            Failure::Bound { charge, maximum },
        ));
    }
    match charge.try_geometry() {
        Ok(geometry) => Ok(egress::NonEmpty::new(
            value,
            geometry.wire(),
            geometry.resident(),
        )),
        Err(cause) => Err(mem::Rejected::new(
            value,
            Failure::Mismatch(error::Cause::Payload(cause)),
        )),
    }
}

pub(in crate::network::listener::conn) fn claim_direct<'w, 'd: 'w, ID: Identity, W, B, K, M>(
    source: &types::Control<'w, 'd, ID, W>,
    send: &state::Send<'d, B, K>,
    writes: &memory::Arena<'d, ID, B, K>,
    queue: Queue<'_, 'd, B, K, M>,
    queued: egress::Pending,
    physical: pool::Physical<'d, ID>,
    target: ready::Target<'d>,
    token: &mut region::Token<region::Identity<'d>>,
) -> Result<memory::raw::DirectSlot<'d, B, K>, direct::Deferred>
where
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
{
    let sending = source.send_status();
    if !matches!(flow::current(&sending, send, queued), flow::Flow::Clear,) {
        return Err(direct::Deferred::Busy);
    }
    let home = if let Some(home) = send.home() {
        writes.cancel_header(physical, target);
        memory::raw::DirectSlot { home }
    } else {
        let memory::Supply::Shared(gate) = &writes.direct else {
            return Err(direct::Deferred::Absent);
        };
        let Some(member) = gate.member(physical) else {
            return Err(direct::Deferred::Absent);
        };
        writes.cancel_header(physical, target);
        match unsafe { gate.claim(member, target) } {
            memory::Claim::Acquired(lease) => memory::raw::DirectSlot {
                home: lease
                    .entry
                    .cast::<memory::raw::Home<memory::Frame<'d, B, K>>>(),
            },
            memory::Claim::Waiting => return Err(direct::Deferred::Capacity),
        }
    };
    credit::Lane::new(queue).cancel(token);
    Ok(home)
}

pub enum Error {
    Deferred(write::Deferred),
    Closed,
    Unavailable(exact::Failure),
    Rejected(write::Reject),
}
