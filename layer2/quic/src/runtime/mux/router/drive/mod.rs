use std::{num::NonZero, time};

use dope::core::io::datagram;

use crate::{
    conn, errors,
    proto::datagram::Size,
    runtime::{brand, mux, routing::registry},
    stream,
};
use conn::id;
use conn::output::transmit;
use issuer::Source as _;
use mux::{auth, handler, output, router};
use registry::Scope;
use router::routing;
use routing::issuer;
use routing::state::timers;

mod groups;

const MIN_GSO_PACKETS: usize = 4;

type Observation<I> = <I as id::Temporal>::Observation;

fn slot_max_packet_bytes(first: bool, max: Size) -> NonZero<usize> {
    let size = if first { Size::MIN } else { max };
    NonZero::<u16>::from(size).into()
}

/// Fair packet work for one connection while preserving large kernel batches
/// when only a few connections are runnable.
fn flush_packet_quantum(gso: Option<datagram::GsoLimits>, peers: usize) -> usize {
    let Some(limits) = gso else {
        return mux::FLUSH_PACKET_QUANTUM;
    };
    let flows = peers.saturating_add(1);
    let max = limits.capacity().count();
    max.div_ceil(flows)
        .max(mux::FLUSH_PACKET_QUANTUM.min(max))
        .min(max)
}

fn flush_slot_round<'d, I: Copy, C, const DOMAIN: u8, B: stream::Recv, T>(
    mut slot: registry::Access<'_, 'd, C, DOMAIN, B, T, false>,
    handle: id::Handle<I, DOMAIN>,
    output: &mut output::Storage,
    peers: usize,
    now: time::Instant,
) -> Result<router::Flush, transmit::Error> {
    let max = slot_max_packet_bytes(*slot.first_flush, *slot.max_packet_bytes);
    let size = max.get();
    let path = slot.conn.view().path();
    let overhead = if path.has_output() {
        slot.peer_addr.overhead().max(path.max_overhead())
    } else {
        slot.peer_addr.overhead()
    };
    let outer = max.saturating_add(overhead);
    let mut gso = output.cache.gso.and_then(|limits| {
        path.gso()
            .filter(|_| {
                slot.conn
                    .view()
                    .permit()
                    .is_gso_ready(size, MIN_GSO_PACKETS)
            })
            .map(|path| (limits, path))
    });
    let quota = flush_packet_quantum(gso.map(|(limits, _)| limits), peers);
    let room = output
        .pending
        .capacity()
        .saturating_sub(output.pending.len())
        .min(quota);
    if room == 0 {
        return Ok(router::Flush::Backpressure);
    }
    let space = output.bytes_capacity.saturating_sub(output.pending.bytes());
    let chunk = match gso {
        Some((limits, _)) => mux::FLUSH_BYTE_QUANTUM.min(limits.max_bytes().into_raw()),
        None => mux::FLUSH_BYTE_QUANTUM,
    };
    let bytes = space.min(chunk.max(outer.get()));
    let mut count = room.min(bytes / outer).min(conn::MAX_BATCH_PACKETS);
    if count == 0 {
        return Ok(router::Flush::Backpressure);
    }
    if let Some((limits, _)) = gso {
        count = if slot.conn.view().path().has_output() {
            1
        } else {
            count.min(limits.capacity().count())
        };
        count = crate::runtime::Gso::capacity::<false>(limits, output.bytes_capacity, outer, count);
        if count < 2 {
            gso = None;
            count = 1;
        }
    }

    let (sent, result) = if let Some((_, path)) = gso {
        let fallback = *slot.peer_addr;
        let mut buffer = Vec::new();
        match output.gso(&mut buffer, count, bytes, outer.get(), 1)? {
            None => (0, Ok(())),
            Some(mut flight) => {
                let (target, result) =
                    flight.append(handle, path, slot.conn.output(), now, count, size, fallback);
                let addr = target
                    .and_then(transmit::Destination::network)
                    .unwrap_or(fallback);
                (flight.finish(addr), result)
            }
        }
    } else {
        let before = output.pending.len();
        let result = slot
            .conn
            .output()
            .send_into(output, now, count, size, *slot.peer_addr);
        (output.pending.len() - before, result)
    };
    if sent != 0 {
        *slot.first_flush = false;
    }
    result?;
    let more = slot.conn.view().permit().has_pending();
    if more && sent != 0 {
        Ok(router::Flush::More)
    } else if more {
        Ok(router::Flush::Waiting)
    } else {
        Ok(router::Flush::Idle)
    }
}

#[derive(Clone, Copy, Eq, PartialEq, dope::WorkGraph)]
#[repr(u8)]
pub(super) enum Phase {
    Notify,
    Deadline,
    Reap,
    Flush,
}

#[derive(Default)]
pub(super) struct State {
    pub(super) phase: PhaseGraph,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::runtime) enum Step {
    Driven,
    Idle,
}

impl Step {
    pub(in crate::runtime::mux) const fn is_driven(self) -> bool {
        matches!(self, Self::Driven)
    }
}

fn flush_slot<
    'storage,
    'id,
    'd,
    A: auth::Mode<'d, DOMAIN>,
    C,
    const DOMAIN: u8,
    B: stream::Recv,
>(
    scope: brand::Token<'_>,
    mut slots: registry::Scope<'storage, 'id, 'd, C, DOMAIN, B, A::Session>,
    key: registry::Key<'id>,
    binding: &mut router::Binding<'d, A, DOMAIN>,
    outgoing: &mut output::Storage,
    now: time::Instant,
    blocked: usize,
) -> Result<(), errors::Transmit<A::Identity, DOMAIN>> {
    let peers = slots.len_in::<{ mux::FLUSH_QUEUE }>();
    let handle = slots.handle(binding.domain, key);
    let round = {
        let mut slot = slots.access::<false>(key, scope.reborrow());
        slot.conn.events().mark(conn::Effects::TRANSMIT);
        flush_slot_round(slot, handle, outgoing, peers, now)
    };
    let ready = match &round {
        Ok(router::Flush::More | router::Flush::Backpressure) | Err(_) => true,
        Ok(router::Flush::Idle | router::Flush::Waiting) => false,
    };
    router::State::<A, C, DOMAIN, B>::reconcile(scope, &mut slots, key, binding, now, Some(ready));
    let round = round.map_err(|cause| errors::Transmit::new(handle, cause))?;
    if matches!(round, router::Flush::Backpressure)
        && slots.entry(key).is_linked::<{ mux::FLUSH_QUEUE }>()
    {
        slots.block_flush(outgoing.pending.bytes(), blocked + 1);
    }
    Ok(())
}

fn flush_one<
    'd,
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    const DOMAIN: u8,
    B: stream::Recv,
>(
    turn: &mut router::Turn<'_, 'd, A, H, DOMAIN, B>,
    now: time::Instant,
) -> Result<Step, errors::Transmit<A::Identity, DOMAIN>> {
    if turn.outgoing.pending.len() >= turn.outgoing.pending.capacity()
        || turn.outgoing.pending.bytes() >= turn.outgoing.bytes_capacity
        || !turn.registry.can_flush(turn.outgoing.pending.bytes())
    {
        return Ok(Step::Idle);
    }
    brand::Token::with_mut(turn, |scope, turn| {
        let state = &mut *turn.state;
        let binding = &mut state.binding;
        let outgoing = &mut state.outgoing;
        Scope::with(&mut state.registry, |mut slots| {
            let blocked = slots.blocked_flush(outgoing.pending.bytes());
            let Some(key) = slots.pop_front::<{ mux::FLUSH_QUEUE }>() else {
                return Ok(Step::Idle);
            };
            if groups::flush_group(scope.reborrow(), &mut slots, key, binding, outgoing, now)?
                .is_driven()
            {
                return Ok(Step::Driven);
            }
            flush_slot(scope, slots, key, binding, outgoing, now, blocked)?;
            Ok(Step::Driven)
        })
    })
}

pub(in crate::runtime::mux) fn drive_one<
    'd,
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    const DOMAIN: u8,
    B: stream::Recv,
>(
    turn: &mut router::Turn<'_, 'd, A, H, DOMAIN, B>,
    at: Observation<A::Identity>,
) -> Result<Step, errors::Transmit<A::Identity, DOMAIN>> {
    let now = Into::<time::Instant>::into(at);
    let mut seen = 0;
    while seen != PhaseGraph::SLOTS {
        seen += 1;
        let phase = turn.drive.phase.take();
        let driven = match phase {
            Phase::Notify => timers::notify(turn, at),
            Phase::Deadline => turn.registry.promote(now),
            Phase::Reap => reap_one(turn, now)?,
            Phase::Flush if seen <= 2 && turn.registry.promote(now).is_driven() => Step::Driven,
            Phase::Flush if seen == 1 && reap_one(turn, now)?.is_driven() => Step::Driven,
            Phase::Flush => flush_one(turn, now)?,
        };
        if driven.is_driven() {
            return Ok(Step::Driven);
        }
    }
    Ok(Step::Idle)
}

fn reap_one<
    'd,
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    const DOMAIN: u8,
    B: stream::Recv,
>(
    turn: &mut router::Turn<'_, 'd, A, H, DOMAIN, B>,
    now: time::Instant,
) -> Result<Step, errors::Transmit<A::Identity, DOMAIN>> {
    brand::Token::with_mut(turn, |scope, turn| {
        let state = &mut *turn.state;
        let binding = &mut state.binding;
        let sink = turn.handler.as_mut();
        Scope::with(&mut state.registry, |mut slots| {
            let Some(key) = slots.pop_front::<{ mux::REAP_QUEUE }>() else {
                return Ok(Step::Idle);
            };
            let handle = slots.handle(binding.domain, key);
            let retry = slots.get(key).conn.view().path().is_retry_due(now);
            let token = if retry {
                binding.issuer.challenge()
            } else {
                None
            };
            let (closed, result) =
                router::State::<A, H::Connection, DOMAIN, B>::trusted_in::<_, true>(
                    scope.reborrow(),
                    &mut slots,
                    key,
                    binding,
                    now,
                    |mut slot| {
                        slot.conn.events().mark(conn::Effects::SCHEDULER);
                        slot.conn.lifecycle().expire(now);
                        let result = slot.conn.routing().try_validate(now, token).and_then(|()| {
                            slot.conn
                                .recovery()
                                .try_loss(now)
                                .map_err(transmit::Error::Timing)
                        });
                        (slot.conn.view().lifecycle().is_closed(), result)
                    },
                );
            if closed {
                slots.close(key, binding.domain, sink, scope, now);
            }
            result.map_err(|cause| errors::Transmit::new(handle, cause))?;
            Ok(Step::Driven)
        })
    })
}
