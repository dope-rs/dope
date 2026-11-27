use std::{num::NonZero, time};

use o3::depot::array::copy;

use crate::{
    conn, errors,
    runtime::{brand, mux, routing::registry},
    stream,
};
use drive::{MIN_GSO_PACKETS, Step};
use mux::{auth, output, router};
use router::drive;

#[derive(Clone, Copy, PartialEq, Eq)]
struct Class {
    max_packet_bytes: NonZero<usize>,
    encoded_packet_bytes: usize,
}

pub(super) fn flush_group<
    'storage,
    'id,
    'd,
    A: auth::Mode<'d, DOMAIN>,
    C,
    const DOMAIN: u8,
    B: stream::Recv,
>(
    scope: brand::Token<'_>,
    slots: &mut registry::Scope<'storage, 'id, 'd, C, DOMAIN, B, A::Session>,
    anchor: registry::Key<'id>,
    binding: &mut router::Binding<'d, A, DOMAIN>,
    outgoing: &mut output::Storage,
    now: time::Instant,
) -> Result<Step, errors::Transmit<A::Identity, DOMAIN>> {
    let queued = slots.len_in::<{ mux::FLUSH_QUEUE }>();
    if queued < MIN_GSO_PACKETS - 1 || outgoing.cache.gso.is_none() {
        return Ok(Step::Idle);
    }
    let classify = |slot: &registry::Slot<'d, C, DOMAIN, B, A::Session>| {
        let path = slot.conn.view().path().gso()?;
        if slot.is_first() {
            return None;
        }
        let limit = drive::slot_max_packet_bytes(slot.is_first(), slot.max_packet_bytes);
        let bytes = slot.conn.view().permit().gso_len(now, limit.get())?;
        Some((
            Class {
                max_packet_bytes: limit,
                encoded_packet_bytes: bytes,
            },
            path,
        ))
    };
    let slot = slots.get(anchor);
    let Some((class, path)) = classify(slot) else {
        return Ok(Step::Idle);
    };
    let destination = slot.peer_addr;
    let domain = binding.domain;
    let room = outgoing.gso_room(
        class
            .max_packet_bytes
            .saturating_add(destination.overhead()),
    );
    if room < MIN_GSO_PACKETS {
        return Ok(Step::Idle);
    }
    let take = room.min(conn::MAX_BATCH_PACKETS);
    let mut picks =
        copy::Vec::<(registry::Key<'id>, NonZero<u64>), { conn::MAX_BATCH_PACKETS }>::from_one((
            anchor, path,
        ));
    for (key, slot) in slots
        .iter::<{ mux::FLUSH_QUEUE }>()
        .take(conn::MAX_BATCH_PACKETS * 2 - 1)
    {
        let Some((candidate, path)) = classify(slot) else {
            continue;
        };
        if slot.peer_addr != destination || candidate != class {
            continue;
        }
        let Some(pick) = picks.vacancy() else {
            break;
        };
        pick.insert((key, path));
        if picks.len() == take {
            break;
        }
    }
    let picks = picks.as_slice();
    let len = picks.len();
    if len < MIN_GSO_PACKETS {
        return Ok(Step::Idle);
    }
    let bytes = outgoing
        .bytes_capacity
        .saturating_sub(outgoing.pending.bytes());
    for &(key, _) in picks {
        let mut entry = slots.entry(key);
        entry.unlink::<{ mux::FLUSH_QUEUE }>();
        entry
            .access::<false>(scope.reborrow())
            .conn
            .events()
            .mark(conn::Effects::TRANSMIT);
    }
    let result = {
        let mut buffer = Vec::new();
        match outgoing.gso(
            &mut buffer,
            len,
            bytes,
            class.max_packet_bytes.get() + destination.overhead(),
            len,
        ) {
            Err(error) => Err((anchor, error.into())),
            Ok(None) => Ok(()),
            Ok(Some(mut flight)) => {
                let result = 'emit: {
                    for &(key, path) in picks {
                        let handle = slots.handle(domain, key);
                        let mut entry = slots.entry(key);
                        let mut slot = entry.access::<false>(scope.reborrow());
                        let (_, result) = flight.append(
                            handle,
                            path,
                            slot.conn.output(),
                            now,
                            1,
                            class.max_packet_bytes.get(),
                            *slot.peer_addr,
                        );
                        if let Err(error) = result {
                            break 'emit Err((key, error));
                        }
                    }
                    Ok(())
                };
                flight.finish(destination);
                result
            }
        }
    };
    for &(key, _) in picks {
        router::State::<A, C, DOMAIN, B>::reconcile(
            scope.reborrow(),
            slots,
            key,
            binding,
            now,
            None,
        );
    }
    match result {
        Ok(()) => Ok(Step::Driven),
        Err((key, cause)) => Err(errors::Transmit::new(
            slots.handle(binding.domain, key),
            cause,
        )),
    }
}
