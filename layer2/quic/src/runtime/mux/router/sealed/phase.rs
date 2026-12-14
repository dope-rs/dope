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
use o3::depot::array::copy;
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
        server: Option<&A::Server>,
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
                Phase::Deadline => table.promote(now),
                Phase::Reap => table.reap_one(binding, handler.as_mut(), now)?,
                Phase::Flush if seen <= 2 && table.promote(now).is_driven() => Step::Driven,
                Phase::Flush
                    if seen == 1 && table.reap_one(binding, handler.as_mut(), now)?.is_driven() =>
                {
                    Step::Driven
                }
                Phase::Flush => 'flush: {
                    let Some((count, blocked)) = outgoing.flushable(table, *backlog) else {
                        break 'flush Step::Idle;
                    };
                    let entries = &mut table.entries;
                    let Some(head) = entries.head::<{ mux::FLUSH_QUEUE }>() else {
                        break 'flush Step::Idle;
                    };
                    let head = 'group: {
                        if count < 4 {
                            break 'group head;
                        }
                        let Some(limits) = outgoing.cache.gso else {
                            break 'group head;
                        };
                        let first = head.get();
                        let Some((path, limit, bytes)) = Self::segment(first, now) else {
                            break 'group head;
                        };
                        let peer = first.peer_addr;
                        let width = limit.saturating_add(peer.overhead());
                        let room = outgoing.gso_room(limits, width);
                        if room < 4 {
                            break 'group head;
                        }
                        let mut picks = copy::Vec::<_, { conn::MAX_BATCH_PACKETS }>::new();
                        let mut scan = head.batch(&mut picks, path);
                        for _ in 0..conn::MAX_BATCH_PACKETS * 2 - 1 {
                            let Some(item) = scan.candidate() else { break };
                            let slot = item.get();
                            if slot.peer_addr == peer
                                && let Some((path, maximum, encoded)) = Self::segment(slot, now)
                                && maximum == limit
                                && encoded == bytes
                                && item.pick(path).is_none_or(|len| len == room)
                            {
                                break;
                            }
                        }
                        let len = scan.count();
                        if len < 4 {
                            break 'group scan.cancel();
                        }
                        let wire = len * width.get();
                        let mut selected = scan.select();
                        while let Some(slot) = selected.detach() {
                            slot.conn.mark(conn::Effects::TRANSMIT);
                        }
                        let result = {
                            let mut buffer = Vec::new();
                            match outgoing.gso(limits, &mut buffer, len, wire, len) {
                                Err(error) => {
                                    let (index, epoch) = selected.first();
                                    let handle = binding.domain.handle(index.position(), epoch);
                                    Err((handle, error.into()))
                                }
                                Ok(None) => Ok(()),
                                Ok(Some(mut flight)) => {
                                    let mut rows = selected.into_rows();
                                    let result = 'emit: {
                                        while let Some((index, epoch, path, slot)) = rows.take() {
                                            let handle =
                                                binding.domain.handle(index.position(), epoch);
                                            let sizing = Limits::new(&slot.conn, limit.get());
                                            let result = batch::fill(
                                                &mut slot.conn,
                                                &mut flight.sink(handle, path),
                                                &slot.peer_addr,
                                                now,
                                                1,
                                                sizing,
                                                (),
                                            );
                                            if let Err(error) = result {
                                                break 'emit Err((handle, error));
                                            }
                                        }
                                        Ok(())
                                    };
                                    flight.finish(peer.addr(), None);
                                    result
                                }
                            }
                        };
                        for &(index, _) in &*picks {
                            let Some(mut row) = entries.resident(index) else {
                                unreachable!("row")
                            };
                            table.registry.settle(binding, &mut row, now, None);
                        }
                        if let Err((handle, cause)) = result {
                            return Err(errors::Transmit::new(handle, cause));
                        }
                        break 'flush Step::Driven;
                    };
                    let mut row = head.pop_resident();
                    let index = row.index();
                    let handle = binding.domain.handle(index.position(), row.epoch());
                    let slot = row.get_mut();
                    slot.conn.mark(conn::Effects::TRANSMIT);
                    let mint = (
                        server.map(|server| A::config(server).0),
                        &mut binding.issuer,
                    );
                    let round = outgoing.flush(slot, handle, now, mint);
                    let ready = matches!(&round, Ok(Flush::More | Flush::Backpressure) | Err(_));
                    table.registry.settle(binding, &mut row, now, Some(ready));
                    let round = round.map_err(|cause| errors::Transmit::new(handle, cause))?;
                    if matches!(round, Flush::Backpressure)
                        && entries.state()[mux::FLUSH_QUEUE].last() == Some(index)
                    {
                        *backlog = outgoing.pending.bytes();
                        table.registry.flush_blocked = blocked + 1;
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
