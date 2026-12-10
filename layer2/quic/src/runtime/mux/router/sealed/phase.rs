use crate::{
    conn::{
        self, id,
        output::transmit::{Limits, batch, permit},
        wire::packet::Destination as _,
        wire::path::local::routes,
    },
    errors,
    runtime::mux::{
        self, auth, handler,
        output::Flush,
        router::{State, Step},
    },
    stream::{self, release},
};
use o3::depot::{self, array::copy, queue::links};
use std::{num::NonZero, pin, time};

#[derive(Clone, Copy, Eq, PartialEq, dope::WorkGraph)]
#[repr(u8)]
pub(in crate::runtime::mux::router) enum Phase {
    Notify,
    Deadline,
    Reap,
    Flush,
}

impl Phase {
    fn segment<C, const DOMAIN: u8, B: stream::Recv, T>(
        slot: &routes::Slot<'_, C, DOMAIN, B, T>,
        now: time::Instant,
    ) -> Option<(NonZero<u64>, NonZero<usize>, usize)> {
        let path = slot.conn.view().path().gso?;
        if slot.flags.first_flush {
            return None;
        }
        let limit = NonZero::from(NonZero::<u16>::from(slot.max_packet_bytes));
        Some((path, limit, permit::gso_len(&slot.conn, now, limit.get())?))
    }

    pub(in crate::runtime::mux::router) fn drive<
        'd,
        A: auth::Mode<'d, DOMAIN>,
        C,
        const DOMAIN: u8,
        B: stream::Recv,
        H,
    >(
        root: &mut State<'d, A, C, DOMAIN, B>,
        mut handler: pin::Pin<&mut H>,
        at: <A::Identity as id::Temporal>::Observation,
    ) -> Result<Option<Phase>, errors::Transmit<A::Identity, DOMAIN>>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<A::Identity, DOMAIN>>,
    {
        let now = Into::<time::Instant>::into(at);
        let State {
            table,
            binding,
            outgoing,
            phase: cursor,
            backlog,
            ..
        } = root;
        for seen in 1..=PhaseGraph::SLOTS {
            let phase = cursor.take();
            let driven = match phase {
                Phase::Notify => table.notify(binding, handler.as_mut(), at),
                Phase::Deadline => table.registry.promote(now),
                Phase::Reap => table.reap_one(binding, handler.as_mut(), now)?,
                Phase::Flush if seen <= 2 && table.registry.promote(now).is_driven() => {
                    Step::Driven
                }
                Phase::Flush
                    if seen == 1 && table.reap_one(binding, handler.as_mut(), now)?.is_driven() =>
                {
                    Step::Driven
                }
                Phase::Flush => 'flush: {
                    if !outgoing.can_flush(table, *backlog) {
                        break 'flush Step::Idle;
                    }
                    let blocked = if *backlog == outgoing.pending.bytes() {
                        table.flush_blocked
                    } else {
                        0
                    };
                    let queue = &table.registry.entries.state()[mux::FLUSH_QUEUE];
                    let Some(index) = queue.first() else {
                        break 'flush Step::Idle;
                    };
                    'group: {
                        if queue.len() < 4 || outgoing.cache.gso.is_none() {
                            break 'group;
                        }
                        let (limit, bytes, path, peer, mut next) = {
                            let first =
                                unsafe { table.registry.entries.get_unchecked(index.get()) };
                            let slot = unsafe { first.value.project() };
                            let Some((path, limit, bytes)) = Self::segment(slot, now) else {
                                break 'group;
                            };
                            (
                                limit,
                                bytes,
                                path,
                                slot.peer_addr,
                                first.hooks[mux::FLUSH_QUEUE].next_index(),
                            )
                        };
                        let room = outgoing.gso_room(limit.saturating_add(peer.overhead()));
                        if room < 4 {
                            break 'group;
                        }
                        let mut picks = copy::Vec::<
                            (links::Index, NonZero<u64>),
                            { conn::MAX_BATCH_PACKETS },
                        >::from_one((index, path));
                        for _ in 0..conn::MAX_BATCH_PACKETS * 2 - 1 {
                            let Some(index) = next else { break };
                            let node = unsafe { table.registry.entries.get_unchecked(index.get()) };
                            next = node.hooks[mux::FLUSH_QUEUE].next_index();
                            let slot = unsafe { node.value.project() };
                            if slot.peer_addr == peer
                                && let Some((path, maximum, encoded)) = Self::segment(slot, now)
                                && maximum == limit
                                && encoded == bytes
                            {
                                let Some(pick) = picks.vacancy() else { break };
                                pick.insert((index, path));
                                if picks.len() == room {
                                    break;
                                }
                            }
                        }
                        let picks = &*picks;
                        let len = picks.len();
                        if len < 4 {
                            break 'group;
                        }
                        let wire = len * (limit.get() + peer.overhead());
                        for &(index, _) in picks {
                            // SAFETY: this bounded scan picked distinct members of this queue.
                            // No hook mutation occurs between selection and these detachments.
                            let queue = &table.registry.entries.state()[mux::FLUSH_QUEUE];
                            let hook =
                                &unsafe { table.registry.entries.get_unchecked(index.get()) }.hooks
                                    [mux::FLUSH_QUEUE];
                            unsafe {
                                queue.detach_hook::<false, { mux::FLUSH_QUEUE }, _>(
                                    &table.registry,
                                    index,
                                    hook,
                                )
                            }
                            .0
                            .idle();
                            let storage = &mut unsafe {
                                table.registry.entries.get_unchecked_mut(index.get())
                            }
                            .value;
                            let slot = unsafe { storage.project_mut() };
                            slot.conn.mark(conn::Effects::TRANSMIT);
                        }
                        let result = {
                            let entries = &mut table.registry.entries;
                            let mut buffer = Vec::new();
                            match outgoing.gso(&mut buffer, len, wire, len) {
                                Err(error) => {
                                    let storage =
                                        &unsafe { entries.get_unchecked(index.get()) }.value;
                                    let handle = binding
                                        .domain
                                        .handle(index.position(), storage.metadata().get());
                                    Err((handle, error.into()))
                                }
                                Ok(None) => Ok(()),
                                Ok(Some(mut flight)) => {
                                    let result = 'emit: {
                                        for &(index, path) in picks {
                                            let storage = &mut unsafe {
                                                entries.get_unchecked_mut(index.get())
                                            }
                                            .value;
                                            let handle = binding
                                                .domain
                                                .handle(index.position(), storage.metadata().get());
                                            let slot = unsafe { storage.project_mut() };
                                            let before = flight.batch.packets();
                                            let sizing = Limits::new(&slot.conn, limit.get());
                                            let result = batch::fill(
                                                &mut slot.conn,
                                                &mut flight.batch,
                                                &slot.peer_addr,
                                                now,
                                                1,
                                                sizing,
                                            );
                                            flight.committed(handle, path, before);
                                            if let Err(error) = result {
                                                break 'emit Err((handle, error));
                                            }
                                        }
                                        Ok(())
                                    };
                                    flight.finish(peer.addr());
                                    result
                                }
                            }
                        };
                        for &(index, _) in picks {
                            table.settle(binding, index, now, None);
                        }
                        if let Err((handle, cause)) = result {
                            return Err(errors::Transmit::new(handle, cause));
                        }
                        break 'flush Step::Driven;
                    }
                    // SAFETY: The unchanged queue retains this exact admitted front.
                    unsafe {
                        depot::raw::Hooks::<{ mux::FLUSH_QUEUE }>::chain_pop(
                            &table.registry,
                            queue,
                            index,
                        )
                        .idle();
                    }
                    let (handle, round) = {
                        let entries = &mut table.registry.entries;
                        let storage = &mut unsafe { entries.get_unchecked_mut(index.get()) }.value;
                        let handle = binding
                            .domain
                            .handle(index.position(), storage.metadata().get());
                        let slot = unsafe { storage.project_mut() };
                        slot.conn.mark(conn::Effects::TRANSMIT);
                        (handle, outgoing.flush(slot, handle, now))
                    };
                    let ready = matches!(&round, Ok(Flush::More | Flush::Backpressure) | Err(_));
                    table.settle(binding, index, now, Some(ready));
                    let round = round.map_err(|cause| errors::Transmit::new(handle, cause))?;
                    if matches!(round, Flush::Backpressure) {
                        let node = unsafe { table.registry.entries.get_unchecked(index.get()) };
                        if index.is_linked(&node.hooks[mux::FLUSH_QUEUE]) {
                            *backlog = outgoing.pending.bytes();
                            table.flush_blocked = blocked + 1;
                        }
                    }
                    Step::Driven
                }
            };
            if driven.is_driven() {
                return Ok(Some(phase));
            }
        }
        Ok(None)
    }
}
