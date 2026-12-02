#![allow(unsafe_code)]

use crate::runtime::routing::LocalRoute as _;
use o3::base::cell::region::Identity;
use o3::buffer::Residency as _;

use std::{net, num::NonZero, ops, pin, time};

use crate::proto::recovery::pmtud;
use crate::{
    conn::{
        self, id,
        life::{initial, options, tls::clients},
        output::transmit,
        scope,
        wire::ingress,
    },
    errors,
    proto::{datagram::Size, path::Peer},
    runtime::{mux, routing},
    security::{qkdf, relay::Ticket, secrets},
    stream,
    wire::packet::{self, cid, long, version},
};
use conn::life::accept;
use conn::wire::path::reset;
use dope_sys::io::socket::route::selector;
use issuer::Source as _;
use long::{retry, sequence::Sequence};
use mux::{auth, handler, output, router};
use o3::buffer::{
    bytes::bounded::{self, Value},
    storage,
    write::{Append, Sink as _},
};
use o3::depot::queue::links;
use router::{
    Selected, Set, drive,
    routing::{issuer, packets},
};

enum Flush {
    Idle,
    More,
    Backpressure,
    Waiting,
}

enum AddressProof {
    Unvalidated,
    Retry { odcid: cid::Id },
    NewToken,
}

impl<'d, A, C, const DOMAIN: u8, B> router::State<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    pub const fn domain(&self) -> id::Domain<A::Identity, DOMAIN> {
        self.binding.domain
    }

    pub(in crate::runtime) fn len(&self) -> usize {
        self.active as usize
    }

    pub(in crate::runtime) fn capacity(&self) -> usize {
        self.records.capacity().root().get()
    }

    pub(in crate::runtime) fn admission(&self) -> router::Admission {
        if !self.queues[mux::FREE_QUEUE].is_empty() {
            router::Admission::Available
        } else if self.retained != 0 {
            router::Admission::Retained
        } else {
            router::Admission::Full
        }
    }

    pub(in crate::runtime) fn can_flush(&self, bytes: usize) -> bool {
        let blocked = if self.flush_bytes == bytes {
            self.flush_blocked
        } else {
            0
        };
        blocked < self.queues[mux::FLUSH_QUEUE].len()
    }

    pub(in crate::runtime) fn deadline(&self) -> Option<time::Instant> {
        if o3::depot::heap::raw::Source::len(&self.priority) == 0 {
            return None;
        }
        Some(unsafe { self.priority.as_ref().get_unchecked(0).assume_init_ref() }.1)
    }

    pub(in crate::runtime) fn promote(&mut self, now: time::Instant) -> drive::Step {
        if o3::depot::heap::raw::Source::len(&self.priority) == 0 {
            return drive::Step::Idle;
        }
        let (index, deadline) =
            *unsafe { self.priority.as_ref().get_unchecked(0).assume_init_ref() };
        if deadline > now {
            return drive::Step::Idle;
        }
        // The deadline prefix contains only initialized rows; retirement removes it before clear.
        unsafe { o3::depot::heap::raw::Source::remove(&mut self.priority, 0) };
        self.sync_queue::<{ mux::REAP_QUEUE }>(index, Some(true));
        drive::Step::Driven
    }

    pub(in crate::runtime) fn sole(&self) -> Option<id::Handle<A::Identity, DOMAIN>> {
        if self.active != 1 {
            return None;
        }
        for (raw, node) in self.entries.iter().enumerate() {
            if node.value.get().is_some() {
                let index =
                    unsafe { <links::Index as o3::depot::raw::Compact>::from_raw(raw as u32) };
                return Some(
                    self.binding
                        .domain
                        .handle(index.position(), node.value.metadata().get()),
                );
            }
        }
        None
    }

    pub(crate) fn sync_queue<const PLANE: usize>(&self, index: links::Index, next: Option<bool>) {
        const { assert!(PLANE < mux::QUEUE_PLANES) };
        let Some(next) = next else { return };
        // The private operation retains this physical row and this plane.
        let hook = &unsafe { self.entries.get_unchecked(index.get()) }.hooks[PLANE];
        let linked = index.is_linked(hook);
        if next && !linked {
            unsafe {
                <Self as o3::depot::raw::Hooks<PLANE>>::chain_push(self, &self.queues[PLANE], index)
            };
        } else if !next && linked {
            unsafe {
                <Self as o3::depot::raw::Hooks<PLANE>>::chain_unlink(
                    self,
                    &self.queues[PLANE],
                    index,
                )
            }
            .idle();
        }
    }

    pub(crate) fn refresh(
        &mut self,
        index: links::Index,
        now: time::Instant,
        update: conn::DeadlineMode,
        retry: Option<time::Instant>,
    ) {
        let closed = {
            let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
            let slot: &router::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project(storage) };
            let retain = slot.conn.view().is_closing()
                && slot.flags.notification != router::Notification::Retained;
            let closed = slot.conn.view().is_closed();
            if retain && storage.metadata().next().is_some() {
                let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                    unsafe { o3::mem::raw::Storage::project_mut(storage) };
                slot.flags.notification = router::Notification::Retained;
                self.retained += 1;
            }
            closed
        };
        self.sync_queue::<{ mux::REAP_QUEUE }>(index, Some(false));
        if closed {
            self.sync_queue::<{ mux::REAP_QUEUE }>(index, Some(true));
            let position = {
                let (_, _, positions) = self.priority.parts_mut();
                unsafe { *positions.get_unchecked(index.get()) }
            };
            if position != u32::MAX {
                unsafe {
                    o3::depot::heap::raw::Source::remove(&mut self.priority, position as usize)
                };
            }
            return;
        }
        let due = {
            let node = unsafe { self.entries.get_unchecked(index.get()) };
            let flush = index.is_linked(&node.hooks[mux::FLUSH_QUEUE]);
            let slot: &router::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project(&node.value) };
            conn::life::status::schedule::deadline_with_retry(&slot.conn, now, !flush, retry)
        };
        let position = {
            let (_, _, positions) = self.priority.parts_mut();
            unsafe { *positions.get_unchecked(index.get()) }
        };
        if position == u32::MAX {
            if let Some(due) = due {
                // An admitted absent row retains its spare heap and reverse-map position.
                unsafe { o3::depot::heap::raw::Source::append(&mut self.priority, (index, due)) };
            }
            return;
        }
        match (due, update) {
            (Some(due), update) => {
                let previous = unsafe {
                    self.priority
                        .as_ref()
                        .get_unchecked(position as usize)
                        .assume_init_ref()
                }
                .1;
                let changed = match update {
                    conn::DeadlineMode::Earlier => due < previous,
                    conn::DeadlineMode::Exact => due != previous,
                };
                if changed {
                    unsafe {
                        o3::depot::heap::raw::Source::replace::<true>(
                            &mut self.priority,
                            position as usize,
                            (index, due),
                        )
                    };
                }
            }
            (None, conn::DeadlineMode::Exact) => {
                unsafe {
                    o3::depot::heap::raw::Source::remove(&mut self.priority, position as usize)
                };
            }
            _ => {}
        }
    }

    pub(crate) fn select(
        &self,
        handle: id::Handle<A::Identity, DOMAIN>,
    ) -> Result<links::Index, errors::Access> {
        if self.lifecycle.shutting_down {
            return Err(errors::Access::Closed);
        }
        if !handle.belongs_to(self.binding.domain) {
            return Err(errors::Access::InvalidHandle);
        }
        let raw = handle.index() as usize;
        if raw >= self.records.capacity().root().get() {
            return Err(errors::Access::InvalidHandle);
        }
        let storage = &unsafe { self.entries.get_unchecked(raw) }.value;
        if !storage.metadata().matches(handle.generation()) {
            return Err(errors::Access::InvalidHandle);
        }
        let slot = storage.get().ok_or(errors::Access::InvalidHandle)?;
        if slot.conn.view().is_closing() {
            return Err(errors::Access::Closed);
        }
        Ok(unsafe { <links::Index as o3::depot::raw::Compact>::from_raw(raw as u32) })
    }

    pub fn with_conn<R>(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
        now: time::Instant,
        op: impl for<'scope> FnOnce(Result<scope::Access<'scope, 'd, DOMAIN, B>, errors::Access>) -> R,
    ) -> R {
        let index = match self.select(handle) {
            Ok(index) => index,
            Err(error) => return op(Err(error)),
        };
        Identity::scope_mut(self, |brand, root| {
            let result = {
                let storage = &mut unsafe { root.entries.get_unchecked_mut(index.get()) }.value;
                let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                    unsafe { o3::mem::raw::Storage::project_mut(storage) };
                op(Ok(scope::Access::new(&mut slot.conn, brand.reborrow())))
            };
            root.settle(index, now, None);
            result
        })
    }

    pub(crate) fn resume(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
        now: time::Instant,
    ) -> Result<(), errors::Access> {
        let index = self.select(handle)?;
        {
            let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
            let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project_mut(storage) };
            slot.flags.notification = router::Notification::Ready;
            slot.conn.mark(conn::Effects::NOTIFY);
        }
        self.settle(index, now, None);
        Ok(())
    }

    pub(in crate::runtime) fn remove<H>(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
        handler: pin::Pin<&mut H>,
        now: time::Instant,
    ) -> bool
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h> pin::Pin<&'h mut H>: stream::release::Sink<id::Handle<A::Identity, DOMAIN>>,
    {
        if !handle.belongs_to(self.binding.domain) {
            return false;
        }
        let raw = handle.index() as usize;
        if raw >= self.records.capacity().root().get() {
            return false;
        }
        let storage = &unsafe { self.entries.get_unchecked(raw) }.value;
        if !storage.metadata().matches(handle.generation()) || storage.get().is_none() {
            return false;
        }
        let index = unsafe { <links::Index as o3::depot::raw::Compact>::from_raw(raw as u32) };
        Identity::scope_mut(self, |brand, state| {
            state.retire(index, handle, handler, brand, now);
        });
        true
    }

    pub(in crate::runtime) fn remove_at<H>(
        &mut self,
        raw: usize,
        handler: pin::Pin<&mut H>,
        now: time::Instant,
    ) -> bool
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h> pin::Pin<&'h mut H>: stream::release::Sink<id::Handle<A::Identity, DOMAIN>>,
    {
        if raw >= self.records.capacity().root().get() {
            return false;
        }
        let storage = &unsafe { self.entries.get_unchecked(raw) }.value;
        if storage.get().is_none() {
            return false;
        }
        let index = unsafe { <links::Index as o3::depot::raw::Compact>::from_raw(raw as u32) };
        let handle = self
            .binding
            .domain
            .handle(index.position(), storage.metadata().get());
        Identity::scope_mut(self, |brand, state| {
            state.retire(index, handle, handler, brand, now);
        });
        true
    }

    pub(crate) fn retire<H>(
        &mut self,
        index: links::Index,
        handle: id::Handle<A::Identity, DOMAIN>,
        mut handler: pin::Pin<&mut H>,
        brand: Identity<'_>,
        now: time::Instant,
    ) where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h> pin::Pin<&'h mut H>: stream::release::Sink<id::Handle<A::Identity, DOMAIN>>,
    {
        self.flush_blocked = 0;
        self.detach_cids(index);
        Self::clear_resets(&mut self.records, index);
        let position = {
            let (_, _, positions) = self.priority.parts_mut();
            unsafe { *positions.get_unchecked(index.get()) }
        };
        if position != u32::MAX {
            unsafe { o3::depot::heap::raw::Source::remove(&mut self.priority, position as usize) };
        }
        self.sync_queue::<{ mux::NOTIFY_QUEUE }>(index, Some(false));
        self.sync_queue::<{ mux::FLUSH_QUEUE }>(index, Some(false));
        self.sync_queue::<{ mux::REAP_QUEUE }>(index, Some(false));
        self.sync_queue::<{ mux::APPLICATION_QUEUE }>(index, Some(false));
        self.sync_queue::<{ mux::STREAM_QUEUE }>(index, Some(false));
        self.sync_queue::<{ mux::DATAGRAM_QUEUE }>(index, Some(false));
        let (app, _tls) = {
            let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
            let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project_mut(storage) };
            if slot.flags.notification == router::Notification::Retained {
                self.retained -= 1;
            }
            self.active -= 1;
            let mut app = slot.connection.take();
            if let Some(app) = app.as_mut() {
                if H::CLOSING {
                    H::closing(
                        handler.as_mut(),
                        app,
                        scope::Access::new(&mut slot.conn, brand.reborrow()),
                        handle,
                    );
                }
                slot.conn.cancel_application(&mut handler, handle);
            }
            (app, slot.tls.take())
        };
        let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
        // Every initialized row authority has ended; topology was detached above.
        unsafe { o3::mem::raw::Storage::occupy(storage) }.clear();
        if let Some(app) = app {
            H::close(
                handler.as_mut(),
                handler::Close::new(brand.reborrow(), now),
                app,
                handle,
            );
        }
        let storage = &unsafe { self.entries.get_unchecked(index.get()) }.value;
        if storage.metadata().next().is_some() {
            self.sync_queue::<{ mux::FREE_QUEUE }>(index, Some(true));
        }
    }

    fn flush_round(
        slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session>,
        handle: id::Handle<A::Identity, DOMAIN>,
        output: &mut output::Storage,
        peers: usize,
        now: time::Instant,
    ) -> Result<Flush, transmit::Error> {
        let max = NonZero::<usize>::from(NonZero::<u16>::from(if slot.flags.first_flush {
            Size::MIN
        } else {
            slot.max_packet_bytes
        }));
        let size = max.get();
        let view = slot.conn.view();
        let overhead = if view.has_output() {
            slot.peer_addr.overhead().max(view.max_overhead())
        } else {
            slot.peer_addr.overhead()
        };
        let outer = max.saturating_add(overhead);
        let mut gso = match (output.cache.gso, view.gso()) {
            (Some(limits), Some(path)) if slot.conn.output_is_gso_ready(size, 4) => {
                Some((limits, path))
            }
            _ => None,
        };
        let quota = match gso {
            Some((limits, _)) => {
                let max = limits.capacity().count();
                max.div_ceil(peers.saturating_add(1))
                    .max(mux::FLUSH_PACKET_QUANTUM.min(max))
                    .min(max)
            }
            None => mux::FLUSH_PACKET_QUANTUM,
        };
        let room = output
            .pending
            .capacity()
            .saturating_sub(output.pending.len())
            .min(quota);
        if room == 0 {
            return Ok(Flush::Backpressure);
        }
        let space = output.bytes_capacity.saturating_sub(output.pending.bytes());
        let chunk = match gso {
            Some((limits, _)) => mux::FLUSH_BYTE_QUANTUM.min(limits.max_bytes().into_raw()),
            None => mux::FLUSH_BYTE_QUANTUM,
        };
        let bytes = space.min(chunk.max(outer.get()));
        let mut count = room.min(bytes / outer).min(conn::MAX_BATCH_PACKETS);
        if count == 0 {
            return Ok(Flush::Backpressure);
        }
        if let Some((limits, _)) = gso {
            count = if view.has_output() {
                1
            } else {
                count.min(limits.capacity().count())
            };
            count =
                crate::runtime::Gso::capacity::<false>(limits, output.bytes_capacity, outer, count);
            if count < 2 {
                gso = None;
                count = 1;
            }
        }
        let (sent, result) = if let Some((_, path)) = gso {
            let peer = slot.peer_addr;
            let mut buffer = Vec::new();
            match output.gso(&mut buffer, count, bytes, outer.get(), 1)? {
                None => (0, Ok(())),
                Some(mut flight) => {
                    let before = flight.batch.packets();
                    let mut targets = [None];
                    let result = slot.conn.fill_output(
                        &mut flight.batch,
                        &peer,
                        now,
                        count,
                        size,
                        &mut targets,
                    );
                    flight.committed(handle, path, before);
                    let addr = targets[0].unwrap_or(peer.addr());
                    (flight.finish(addr), result)
                }
            }
        } else {
            let before = output.pending.len();
            let result =
                slot.conn
                    .fill_output(&mut *output, &slot.peer_addr, now, count, size, &mut []);
            (output.pending.len() - before, result)
        };
        if sent != 0 {
            slot.flags.first_flush = false;
        }
        result?;
        let more = slot.conn.output_has_pending();
        if more && sent != 0 {
            Ok(Flush::More)
        } else if more {
            Ok(Flush::Waiting)
        } else {
            Ok(Flush::Idle)
        }
    }

    fn flush_group(
        &mut self,
        anchor: links::Index,
        now: time::Instant,
    ) -> Result<drive::Step, errors::Transmit<A::Identity, DOMAIN>> {
        if self.queues[mux::FLUSH_QUEUE].len() < 3 || self.outgoing.cache.gso.is_none() {
            return Ok(drive::Step::Idle);
        }
        let (limit, bytes, path, destination) = {
            let storage = &unsafe { self.entries.get_unchecked(anchor.get()) }.value;
            let slot: &router::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project(storage) };
            let Some(path) = slot.conn.view().gso() else {
                return Ok(drive::Step::Idle);
            };
            if slot.flags.first_flush {
                return Ok(drive::Step::Idle);
            }
            let limit = NonZero::<usize>::from(NonZero::<u16>::from(slot.max_packet_bytes));
            let Some(bytes) = slot.conn.output_gso_len(now, limit.get()) else {
                return Ok(drive::Step::Idle);
            };
            (limit, bytes, path, slot.peer_addr)
        };
        let room = self
            .outgoing
            .gso_room(limit.saturating_add(destination.overhead()));
        if room < 4 {
            return Ok(drive::Step::Idle);
        }
        let take = room.min(conn::MAX_BATCH_PACKETS);
        let mut picks = o3::depot::array::copy::Vec::<
            (links::Index, NonZero<u64>),
            { conn::MAX_BATCH_PACKETS },
        >::from_one((anchor, path));
        let mut next = self.queues[mux::FLUSH_QUEUE].first();
        for _ in 0..conn::MAX_BATCH_PACKETS * 2 - 1 {
            let Some(index) = next else { break };
            let node = unsafe { self.entries.get_unchecked(index.get()) };
            next = node.hooks[mux::FLUSH_QUEUE].next_index();
            let slot: &router::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project(&node.value) };
            let Some(path) = slot.conn.view().gso() else {
                continue;
            };
            if slot.flags.first_flush {
                continue;
            }
            let candidate = NonZero::<usize>::from(NonZero::<u16>::from(slot.max_packet_bytes));
            let Some(encoded) = slot.conn.output_gso_len(now, candidate.get()) else {
                continue;
            };
            if slot.peer_addr != destination || candidate != limit || encoded != bytes {
                continue;
            }
            let Some(pick) = picks.vacancy() else { break };
            pick.insert((index, path));
            if picks.len() == take {
                break;
            }
        }
        let picks = &*picks;
        let len = picks.len();
        if len < 4 {
            return Ok(drive::Step::Idle);
        }
        let bytes = self
            .outgoing
            .bytes_capacity
            .saturating_sub(self.outgoing.pending.bytes());
        for &(index, _) in picks {
            self.sync_queue::<{ mux::FLUSH_QUEUE }>(index, Some(false));
            let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
            let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project_mut(storage) };
            slot.conn.mark(conn::Effects::TRANSMIT);
        }
        let result = {
            let Self {
                entries,
                outgoing,
                binding,
                ..
            } = self;
            let mut buffer = Vec::new();
            match outgoing.gso(
                &mut buffer,
                len,
                bytes,
                limit.get() + destination.overhead(),
                len,
            ) {
                Err(error) => {
                    let storage = &unsafe { entries.get_unchecked(anchor.get()) }.value;
                    let handle = binding
                        .domain
                        .handle(anchor.position(), storage.metadata().get());
                    Err((handle, error.into()))
                }
                Ok(None) => Ok(()),
                Ok(Some(mut flight)) => {
                    let result = 'emit: {
                        for &(index, path) in picks {
                            let storage =
                                &mut unsafe { entries.get_unchecked_mut(index.get()) }.value;
                            let handle = binding
                                .domain
                                .handle(index.position(), storage.metadata().get());
                            let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                                unsafe { o3::mem::raw::Storage::project_mut(storage) };
                            let before = flight.batch.packets();
                            let result = slot.conn.fill_output(
                                &mut flight.batch,
                                &slot.peer_addr,
                                now,
                                1,
                                limit.get(),
                                &mut [],
                            );
                            flight.committed(handle, path, before);
                            if let Err(error) = result {
                                break 'emit Err((handle, error));
                            }
                        }
                        Ok(())
                    };
                    flight.finish(destination.addr());
                    result
                }
            }
        };
        for &(index, _) in picks {
            self.settle(index, now, None);
        }
        match result {
            Ok(()) => Ok(drive::Step::Driven),
            Err((handle, cause)) => Err(errors::Transmit::new(handle, cause)),
        }
    }

    fn flush_one(
        &mut self,
        now: time::Instant,
    ) -> Result<drive::Step, errors::Transmit<A::Identity, DOMAIN>> {
        if self.outgoing.pending.len() >= self.outgoing.pending.capacity()
            || self.outgoing.pending.bytes() >= self.outgoing.bytes_capacity
            || !self.can_flush(self.outgoing.pending.bytes())
        {
            return Ok(drive::Step::Idle);
        }
        let blocked = if self.flush_bytes == self.outgoing.pending.bytes() {
            self.flush_blocked
        } else {
            0
        };
        let Some(index) = self.queues[mux::FLUSH_QUEUE].first() else {
            return Ok(drive::Step::Idle);
        };
        self.sync_queue::<{ mux::FLUSH_QUEUE }>(index, Some(false));
        if self.flush_group(index, now)?.is_driven() {
            return Ok(drive::Step::Driven);
        }
        let peers = self.queues[mux::FLUSH_QUEUE].len();
        let (handle, round) = {
            let Self {
                entries,
                binding,
                outgoing,
                ..
            } = self;
            let storage = &mut unsafe { entries.get_unchecked_mut(index.get()) }.value;
            let handle = binding
                .domain
                .handle(index.position(), storage.metadata().get());
            let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project_mut(storage) };
            slot.conn.mark(conn::Effects::TRANSMIT);
            (
                handle,
                Self::flush_round(slot, handle, outgoing, peers, now),
            )
        };
        let ready = match &round {
            Ok(Flush::More | Flush::Backpressure) | Err(_) => true,
            Ok(Flush::Idle | Flush::Waiting) => false,
        };
        self.settle(index, now, Some(ready));
        let round = round.map_err(|cause| errors::Transmit::new(handle, cause))?;
        if matches!(round, Flush::Backpressure) {
            let node = unsafe { self.entries.get_unchecked(index.get()) };
            if index.is_linked(&node.hooks[mux::FLUSH_QUEUE]) {
                self.flush_bytes = self.outgoing.pending.bytes();
                self.flush_blocked = blocked + 1;
            }
        }
        Ok(drive::Step::Driven)
    }

    pub(crate) fn drive_one<H>(
        &mut self,
        mut handler: pin::Pin<&mut H>,
        at: <A::Identity as id::Temporal>::Observation,
    ) -> Result<drive::Step, errors::Transmit<A::Identity, DOMAIN>>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h> pin::Pin<&'h mut H>: stream::release::Sink<id::Handle<A::Identity, DOMAIN>>,
    {
        let now = Into::<time::Instant>::into(at);
        let mut seen = 0;
        while seen != drive::PhaseGraph::SLOTS {
            seen += 1;
            let phase = self.drive.phase.take();
            let driven = match phase {
                drive::Phase::Notify => self.notify(handler.as_mut(), at),
                drive::Phase::Deadline => self.promote(now),
                drive::Phase::Reap => self.reap_one(handler.as_mut(), now)?,
                drive::Phase::Flush if seen <= 2 && self.promote(now).is_driven() => {
                    drive::Step::Driven
                }
                drive::Phase::Flush
                    if seen == 1 && self.reap_one(handler.as_mut(), now)?.is_driven() =>
                {
                    drive::Step::Driven
                }
                drive::Phase::Flush => self.flush_one(now)?,
            };
            if driven.is_driven() {
                return Ok(drive::Step::Driven);
            }
        }
        Ok(drive::Step::Idle)
    }

    pub(in crate::runtime) fn recv_input<H, I, P, S>(
        &mut self,
        mut handler: pin::Pin<&mut H>,
        server: Option<&A::Server>,
        retry: Option<&long::retry::Key>,
        from: net::SocketAddr,
        input: I,
        keep: P,
        now: time::Instant,
        epoch: crate::proto::epoch::Sample<S>,
    ) -> Result<(), errors::Receive>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h, 'peer> pin::Pin<&'h mut H>:
            ingress::events::Sink<id::Handle<A::Identity, DOMAIN>, &'peer net::SocketAddr>,
        I: long::Buffer + o3::buffer::raw::Store,
        for<'p> &'p mut I: Sequence,
        P: ingress::Policy<I, B>,
        for<'p> P: ingress::Policy<<&'p mut I as Sequence>::First, B>,
        S: dope::runtime::civil::Source,
    {
        if self.lifecycle.shutting_down {
            return Ok(());
        }
        let outer_bytes = input.as_ref().len();
        let (from, input) = match self.binding.route.prefix() {
            None => (Peer::direct(from), input),
            Some(plan) => o3::buffer::bytes::scope::Owner::with(input, |owner| {
                match plan
                    .try_parse(owner.view())
                    .map_err(errors::Receive::Framing)?
                {
                    selector::Frame::Direct => Ok((Peer::direct(from), owner.into_inner())),
                    selector::Frame::Prefixed { prefix, remaining } => {
                        let ticket = Ticket::try_from(prefix).map_err(errors::Receive::Relay)?;
                        Ok((Peer::relayed(from, ticket), owner.project(remaining)))
                    }
                }
            })?,
        };
        if server.is_some()
            && let Some(request) = version::Unsupported::decode(input.as_ref())
        {
            if self.receive_reset(server, from, input.as_ref(), now)? {
                return Ok(());
            }
            if long::is_initial_size(input.as_ref().len()) {
                let len = request.encoded_len();
                let wire_len = len + from.overhead();
                let Some(mut slot) = self.outgoing.reserve(1, wire_len) else {
                    return Ok(());
                };
                let mut out =
                    slot.try_buffer(wire_len)
                        .map_err(|error| errors::Receive::Allocation {
                            error,
                            requested: wire_len,
                        })?;
                if let Some(ticket) = from.ticket()
                    && let Err(error) = out.write_slice(ticket.as_bytes())
                {
                    slot.recycle(out);
                    return Err(errors::Receive::Allocation {
                        error,
                        requested: wire_len,
                    });
                }
                let packet = match request.encode(out, 0xc0) {
                    Ok(packet) => packet,
                    Err((packet, error)) => {
                        slot.recycle(packet);
                        return Err(errors::Receive::Allocation {
                            error,
                            requested: wire_len,
                        });
                    }
                };
                // Decoded CIDs and the admitted prefix bound this packet by 552 bytes.
                let packet = Value::from_raw(unsafe { bounded::raw::Input::new(packet) });
                slot.commit(output::Flight::plain(from.addr(), packet));
            }
            return Ok(());
        }
        let header = packets::Header::new(input.as_ref());
        let Some(bytes) = header.dcid::<A::LocalRoute>() else {
            self.receive_reset(server, from, input.as_ref(), now)?;
            return Ok(());
        };
        let hash = self.cid_hash.hash(bytes);
        if let Some((index, local)) = self.find_cid(bytes, hash) {
            let storage = &unsafe { self.entries.get_unchecked(index.get()) }.value;
            let handle = self
                .binding
                .domain
                .handle(index.position(), storage.metadata().get());
            return self.receive(
                index,
                handle,
                handler.as_mut(),
                local,
                from,
                outer_bytes,
                long::Datagram::protected(input),
                keep,
                now,
            );
        }
        if self.receive_reset(server, from, input.as_ref(), now)?
            || !packets::Header::new(input.as_ref()).is_initial()
        {
            return Ok(());
        }
        let Some(server) = server else { return Ok(()) };
        let init = match long::Admission::try_new(input) {
            Ok(packet) => packet,
            Err(_) => return Ok(()),
        };
        if init.dcid().len() < 8 || self.lifecycle.admission_closed {
            return Ok(());
        }
        Identity::scope(|scope| {
            self.accept(
                scope,
                handler,
                server,
                retry,
                from,
                outer_bytes,
                init,
                keep,
                epoch,
                hash,
                now,
            )
        })
    }

    fn receive_reset(
        &mut self,
        server: Option<&A::Server>,
        from: Peer,
        packet: &[u8],
        now: time::Instant,
    ) -> Result<bool, errors::Receive> {
        let trigger = packets::Header::new(packet);
        if let Some(token) = reset::Token::from_tail(packet) {
            let matched = self.detect(from, token, now);
            if matched {
                return Ok(true);
            }
        }
        if !trigger.is_short() {
            return Ok(false);
        }
        let Some(cfg) = server.map(A::config) else {
            return Ok(false);
        };
        let cfg = cfg.0;
        let Some(secret) = cfg.security.stateless_reset_secret.as_ref() else {
            return Ok(false);
        };
        let Some(dcid) = trigger.dcid::<A::LocalRoute>() else {
            return Ok(false);
        };
        if trigger.len() < 23 {
            return Ok(false);
        }
        let Some(amp) = trigger.len().checked_mul(3) else {
            return Ok(false);
        };
        let overhead = from.overhead();
        let limit = cfg
            .packet_max()
            .min(usize::from(from.max_udp_payload().get()) - overhead)
            .min(self.outgoing.bytes_capacity.saturating_sub(overhead))
            .min(amp);
        if limit < 22 {
            return Ok(false);
        }
        let len = NonZero::<usize>::MIN.saturating_add((trigger.len() - 1).min(limit) - 1);
        let prefix = NonZero::<usize>::MIN.saturating_add(len.get() - reset::Token::LEN - 1);
        let required = len.get() + overhead;
        let Some(mut slot) = self.outgoing.reserve(1, required) else {
            return Ok(false);
        };
        let reset = slot
            .try_buffer(required)
            .map_err(|error| errors::Receive::Allocation {
                error,
                requested: required,
            })?;
        let mut reset =
            match storage::NonEmpty::try_resize(reset, prefix.saturating_add(overhead), 0) {
                Ok(reset) => reset,
                Err(rejected) => {
                    let (reset, error) = rejected.into_parts();
                    slot.recycle(reset);
                    return Err(errors::Receive::Allocation {
                        error,
                        requested: required,
                    });
                }
            };
        if let Err(issuer::Exhausted::Exhausted) = self.binding.issuer.reset(&mut reset[overhead..])
        {
            slot.recycle(reset.into_storage());
            return Ok(false);
        }
        if let Some(ticket) = from.ticket() {
            reset[..overhead].copy_from_slice(ticket.as_bytes());
        }
        let first = &mut reset[overhead];
        *first = (*first & 0x3f) | 0x40;
        if let Err(error) = Append::from(&mut reset).write_slice(&secret.token_for(dcid)) {
            slot.recycle(reset.into_storage());
            return Err(errors::Receive::Allocation {
                error,
                requested: required,
            });
        }
        // SAFETY: this exact reset ends at len + overhead, bounded by the
        // original u16 UDP admission; the issuer only mutates its existing prefix.
        let reset = Value::from_raw(unsafe { bounded::raw::Input::new(reset) });
        slot.commit(output::Flight::plain(from.addr(), reset));
        Ok(false)
    }

    fn accept<H, I, P, S>(
        &mut self,
        scope: Identity<'_>,
        mut sink: pin::Pin<&mut H>,
        server: &A::Server,
        retry: Option<&long::retry::Key>,
        from: Peer,
        outer_bytes: usize,
        init: long::Admission<I>,
        keep: P,
        epoch: crate::proto::epoch::Sample<S>,
        hash: u64,
        now: time::Instant,
    ) -> Result<(), errors::Receive>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h, 'peer> pin::Pin<&'h mut H>:
            ingress::events::Sink<id::Handle<A::Identity, DOMAIN>, &'peer net::SocketAddr>,
        I: long::Buffer + o3::buffer::raw::Store,
        for<'p> &'p mut I: Sequence,
        P: ingress::Policy<I, B>,
        for<'p> P: ingress::Policy<<&'p mut I as Sequence>::First, B>,
        S: dope::runtime::civil::Source,
    {
        let Some(index) = self.queues[mux::FREE_QUEUE].first() else {
            return Ok(());
        };
        let cfg = A::config(server).0;
        if init.datagram_len() > pmtud::MAX_PMTU as usize {
            return Err(errors::Receive::Packet(conn::Error::PacketCeiling));
        }
        let alias = (init.dcid().into_owned(), hash);
        let dcid = alias.0;
        let gate = if init.is_single() {
            let Some(admitted) = self.admit_address(
                scope.reborrow(),
                retry,
                cfg,
                from,
                epoch,
                init.dcid(),
                init.scid(),
                init.token(),
                init.datagram_len(),
            )?
            else {
                return Ok(());
            };
            ops::ControlFlow::Break(admitted)
        } else {
            ops::ControlFlow::Continue(epoch)
        };
        let keys = qkdf::Initial::try_new(dcid.as_ref())
            .and_then(qkdf::Pair::try_server)
            .map_err(|error| errors::Receive::Accept(errors::Connect::Protocol(error.into())))?;
        let (init, failure) = init.decrypt(&keys.peer).map_err(errors::Receive::Packet)?;
        let (proof, seen) = match gate {
            ops::ControlFlow::Break(admitted) => admitted,
            ops::ControlFlow::Continue(epoch) => {
                let Some(admitted) = self.admit_address(
                    scope.reborrow(),
                    retry,
                    cfg,
                    from,
                    epoch,
                    init.dcid(),
                    init.scid(),
                    init.token(),
                    init.datagram_len(),
                )?
                else {
                    return Ok(());
                };
                admitted
            }
        };
        let remote = init.scid().into_owned();
        let limit = self
            .binding
            .packet_cap(cfg, self.outgoing.bytes_capacity)
            .ok_or(errors::Receive::Packet(conn::Error::PacketCeiling))?;
        let input = init.into_inner();
        let local = self
            .next_cid(Some(dcid.as_slice()))
            .ok_or(errors::Receive::Packet(conn::Error::ConnectionIdLimit))?;
        let cid = local.0;
        let ids = match proof {
            AddressProof::Retry { odcid } => accept::Ids::retry(dcid, cid, remote, odcid, dcid),
            AddressProof::NewToken => accept::Ids::validated(dcid, cid, remote),
            AddressProof::Unvalidated => accept::Ids::initial(dcid, cid, remote),
        };
        let token = match cfg.security.retry_token_secret.as_ref() {
            Some(secret) => match seen.as_ref() {
                Some(seen) => {
                    let expiry = seen
                        .expire(secrets::ADDRESS_TOKEN_TTL)
                        .map_err(errors::Receive::Expiry)?;
                    Some(secrets::Address(&secret.0).issue(&from, expiry))
                }
                None => None,
            },
            None => None,
        };
        let (conn, tls) = A::accept(server, ids.with_token(token), auth::ServerConfig(cfg, keys))
            .map_err(errors::Receive::Accept)?;
        let handle = self
            .install(
                index,
                sink.as_mut(),
                scope.reborrow(),
                conn,
                tls,
                from,
                limit,
                now,
            )
            .map_err(|error| match error {
                errors::Connect::ApplicationRejected => errors::Receive::ApplicationRejected,
                error => errors::Receive::Accept(error),
            })?;
        self.publish_cids(index, local, Some(alias));
        self.settle(index, now, None);
        self.receive(
            index,
            handle,
            sink.as_mut(),
            None,
            from,
            outer_bytes,
            input,
            keep,
            now,
        )?;
        match failure {
            Some(error) => Err(errors::Receive::Packet(error.into())),
            None => Ok(()),
        }
    }

    fn admit_address<'scope, S: dope::runtime::civil::Source>(
        &mut self,
        scope: Identity<'scope>,
        retry: Option<&long::retry::Key>,
        cfg: &options::Options,
        from: Peer,
        epoch: crate::proto::epoch::Sample<S>,
        dcid: cid::Ref<'_>,
        scid: cid::Ref<'_>,
        token: &[u8],
        datagram_len: usize,
    ) -> Result<
        Option<(AddressProof, Option<crate::proto::epoch::Observed<'scope>>)>,
        errors::Receive,
    > {
        let admitted = 'gate: {
            let Some(secret) = cfg.security.retry_token_secret.as_ref() else {
                if !token.is_empty() && token.len() != secrets::Address::WIRE_LEN {
                    return Ok(None);
                }
                if !cfg.security.require_address_validation {
                    break 'gate (AddressProof::Unvalidated, None);
                }
                return Ok(None);
            };
            let seen = epoch.observe(scope).map_err(errors::Receive::Civil)?;
            if let Some(odcid) = secret.validate(&from, token, dcid, &seen) {
                break 'gate (AddressProof::Retry { odcid }, Some(seen));
            }
            if secrets::Address(&secret.0).is_valid(&from, token, &seen) {
                break 'gate (AddressProof::NewToken, Some(seen));
            }
            if !token.is_empty() && token.len() != secrets::Address::WIRE_LEN {
                return Ok(None);
            }
            let Some(key) = retry else {
                break 'gate (AddressProof::Unvalidated, Some(seen));
            };
            let expiry = seen
                .expire(secrets::RETRY_TOKEN_TTL)
                .map_err(errors::Receive::Expiry)?;
            let Some((new_scid, _)) = self.next_cid(Some(dcid.into_slice())) else {
                return Ok(None);
            };
            let Some(amp) = datagram_len.checked_mul(3) else {
                return Ok(None);
            };
            let overhead = from.overhead();
            let Some(outer_amp) = datagram_len
                .checked_add(overhead)
                .and_then(|bytes| bytes.checked_mul(3))
            else {
                return Ok(None);
            };
            let limit = cfg.packet_max().min(amp);
            let len = retry::Suffix::prefix_len(scid, new_scid.as_ref_id())
                + secrets::Retry::encoded_len(dcid)
                + retry::INTEGRITY_TAG_LEN;
            let wire_len = len + overhead;
            if len > limit || wire_len > self.outgoing.bytes_capacity || wire_len > outer_amp {
                return Ok(None);
            }
            let prefix = 1 + dcid.len();
            let required = prefix + wire_len;
            let Some(mut slot) = self.outgoing.reserve(1, wire_len) else {
                return Ok(None);
            };
            let mut storage =
                slot.try_buffer(required)
                    .map_err(|error| errors::Receive::Allocation {
                        error,
                        requested: required,
                    })?;
            if from.is_relayed()
                && let Err(error) = storage.write_slice(&[0; Ticket::LEN])
            {
                slot.recycle(storage);
                return Err(errors::Receive::Allocation {
                    error,
                    requested: required,
                });
            }
            if let Err(error) = storage.write_slices([&[dcid.length().get()], dcid.into_slice()]) {
                slot.recycle(storage);
                return Err(errors::Receive::Allocation {
                    error,
                    requested: required,
                });
            }
            let mut storage = match retry::Suffix::encode_into(
                storage,
                packet::QUIC_V1,
                scid,
                new_scid.as_ref_id(),
                &[],
            ) {
                Ok(storage) => storage,
                Err(rejected) => {
                    let (storage, error) = rejected.into_parts();
                    slot.recycle(storage);
                    return Err(errors::Receive::Allocation {
                        error,
                        requested: required,
                    });
                }
            };
            if let Err(error) = secret.issue_into(
                &mut storage.append(),
                &from,
                dcid,
                new_scid.as_ref_id(),
                expiry,
            ) {
                slot.recycle(storage.into_storage());
                return Err(errors::Receive::Allocation {
                    error,
                    requested: required,
                });
            }
            let tag = match key.tag_from_aad(&storage.storage()[overhead..]) {
                Ok(tag) => tag,
                Err(error) => {
                    slot.recycle(storage.into_storage());
                    return Err(errors::Receive::Retry(error));
                }
            };
            if let Err(error) = storage.append().write_slice(&tag) {
                slot.recycle(storage.into_storage());
                return Err(errors::Receive::Allocation {
                    error,
                    requested: required,
                });
            }
            if let Some(ticket) = from.ticket()
                && let Err(error) = storage.try_prepend(ticket.as_bytes())
            {
                slot.recycle(storage.into_storage());
                return Err(errors::Receive::Allocation {
                    error,
                    requested: required,
                });
            }
            // The admitted packet and fixed relay prefix fit the native signed bound.
            let storage = Value::from_raw(unsafe { bounded::raw::Input::new(storage) });
            slot.commit(output::Flight::suffix(from.addr(), storage));
            return Ok(None);
        };
        Ok(Some(admitted))
    }

    pub(in crate::runtime) fn connect_in<'auth, H, Q>(
        &mut self,
        mut handler: pin::Pin<&mut H>,
        scope: Identity<'_>,
        ceiling: usize,
        peer: net::SocketAddr,
        quota: Q,
        options: options::Options,
        dcid: cid::Id,
        now: time::Instant,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Connect>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        Q: auth::Admission<A::Session, Authority = &'auth clients::Authority>,
    {
        if !routing::PeerRoute::matches(routing::Plain, &dcid) {
            return Err(errors::Connect::InvalidConfig);
        }
        if self.lifecycle.shutting_down {
            return Err(errors::Preflight::Closed.into());
        }
        let index = self.queues[mux::FREE_QUEUE]
            .first()
            .ok_or(errors::Preflight::Capacity)?;
        let limit = self
            .binding
            .packet_cap(&options, ceiling)
            .ok_or(errors::Preflight::InvalidConfig)?;
        let local = self
            .next_cid(None)
            .ok_or(errors::Preflight::IdentifierSpaceExhausted)?;
        let (auth, tls) = quota.reserve()?;
        let auth = auth.try_clone()?;
        let conn = initial::Client::new(dcid, local.0, options).try_direct::<DOMAIN, B, 1>(
            auth,
            routing::Plain,
            None,
        )?;
        let handle = self.install(
            index,
            handler.as_mut(),
            scope.reborrow(),
            conn,
            tls,
            peer.into(),
            limit,
            now,
        )?;
        self.publish_cids(index, local, None);
        self.settle(index, now, None);
        Ok(handle)
    }

    pub(crate) fn route_in<'auth, H, R, Q>(
        &mut self,
        mut handler: pin::Pin<&mut H>,
        scope: Identity<'_>,
        ceiling: usize,
        peer: net::SocketAddr,
        quota: Q,
        options: options::Options,
        route: R,
        now: time::Instant,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Connect>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        R: routing::PeerRoute,
        Q: auth::Admission<A::Session, Authority = &'auth clients::Authority>,
    {
        if self.lifecycle.shutting_down {
            return Err(errors::Preflight::Closed.into());
        }
        let index = self.queues[mux::FREE_QUEUE]
            .first()
            .ok_or(errors::Preflight::Capacity)?;
        let limit = self
            .binding
            .packet_cap(&options, ceiling)
            .ok_or(errors::Preflight::InvalidConfig)?;
        let local = self
            .next_cid(None)
            .ok_or(errors::Preflight::IdentifierSpaceExhausted)?;
        let dcid = self
            .binding
            .issuer
            .initial(route)
            .ok_or(errors::Preflight::IdentifierSpaceExhausted)?;
        let (auth, tls) = quota.reserve()?;
        let auth = auth.try_clone()?;
        let conn = initial::Client::new(dcid, local.0, options)
            .try_direct::<DOMAIN, B, 1>(auth, route, None)?;
        let handle = self.install(
            index,
            handler.as_mut(),
            scope.reborrow(),
            conn,
            tls,
            peer.into(),
            limit,
            now,
        )?;
        self.publish_cids(index, local, None);
        self.settle(index, now, None);
        Ok(handle)
    }

    pub(crate) fn reconnect_in<H, R, Q>(
        &mut self,
        mut handler: pin::Pin<&mut H>,
        scope: Identity<'_>,
        ceiling: usize,
        quota: Q,
        options: options::Options,
        again: conn::life::Reconnect,
        route: R,
        now: time::Instant,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Reconnect>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        R: routing::PeerRoute,
        Q: auth::Admission<A::Session>,
    {
        if !quota.matches(again.auth()) {
            return Err(errors::Reconnect::retained(
                errors::Preflight::AuthorityMismatch,
                again,
            ));
        }
        if !again.matches_path(route) {
            return Err(errors::Reconnect::retained(
                errors::Preflight::InvalidConfig,
                again,
            ));
        }
        let tls = match quota.reserve() {
            Ok((_, tls)) => tls,
            Err(error) => return Err(errors::Reconnect::retained(error, again)),
        };
        if self.lifecycle.shutting_down {
            return Err(errors::Reconnect::retained(
                errors::Preflight::Closed,
                again,
            ));
        }
        let Some(index) = self.queues[mux::FREE_QUEUE].first() else {
            return Err(errors::Reconnect::retained(
                errors::Preflight::Capacity,
                again,
            ));
        };
        let Some(limit) = self.binding.packet_cap(&options, ceiling) else {
            return Err(errors::Reconnect::retained(
                errors::Preflight::InvalidConfig,
                again,
            ));
        };
        let Some(local) = self.next_cid(None) else {
            return Err(errors::Reconnect::retained(
                errors::Preflight::IdentifierSpaceExhausted,
                again,
            ));
        };
        let Some(dcid) = self.binding.issuer.initial(route) else {
            return Err(errors::Reconnect::retained(
                errors::Preflight::IdentifierSpaceExhausted,
                again,
            ));
        };
        let peer = again.peer();
        let (token, auth) = again.into_parts();
        let conn = initial::Client::new(dcid, local.0, options)
            .try_direct::<DOMAIN, B, 1>(auth, route, Some(token))
            .map_err(errors::Reconnect::consumed)?;
        let handle = self
            .install(
                index,
                handler.as_mut(),
                scope.reborrow(),
                conn,
                tls,
                peer.into(),
                limit,
                now,
            )
            .map_err(errors::Reconnect::consumed)?;
        self.publish_cids(index, local, None);
        self.settle(index, now, None);
        Ok(handle)
    }

    pub fn select_application(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
        now: time::Instant,
    ) -> Result<Selected<'_, 'd, A, C, DOMAIN, B>, errors::Access> {
        let index = self.select(handle)?;
        Ok(Selected {
            root: self,
            index,
            now,
        })
    }
}

unsafe impl<'d, A, C, const DOMAIN: u8, B, const PLANE: usize> o3::depot::raw::Hooks<PLANE>
    for router::State<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        const { assert!(PLANE < mux::QUEUE_PLANES) };
        &unsafe { self.entries.get_unchecked(index.get()) }.hooks[PLANE]
    }
}

impl<'d, 'pool, const DOMAIN: u8, H, B, A>
    crate::runtime::endpoint::control::Sender<'_, 'd, 'pool, DOMAIN, H, B, A>
where
    H: handler::Handler<'d, DOMAIN, B, id::Driver<'d>>,
    B: stream::Recv,
    A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
{
    pub fn try_send(
        mut self,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        packet: crate::proto::datagram::Packet<'pool>,
    ) -> Result<
        (),
        o3::mem::Rejected<Self, errors::SendFailure<crate::proto::datagram::Packet<'pool>>>,
    > {
        let state = self.mux.as_mut().project().state;
        let maximum = state.outgoing.bytes_capacity;
        if let Some(required) =
            NonZero::new(packet.resident()).filter(|required| required.get() > maximum)
        {
            let cause = crate::proto::datagram::Error::Resident { required, maximum };
            return Err(o3::mem::Rejected::new(
                self,
                errors::SendFailure::Admission(packet, transmit::Admission::Datagram(cause)),
            ));
        }
        let index = match state.select(handle) {
            Ok(index) => index,
            Err(errors::Access::Closed | errors::Access::InvalidHandle) => {
                return Err(o3::mem::Rejected::new(
                    self,
                    errors::SendFailure::Closed(packet),
                ));
            }
        };
        let result = {
            let storage = &mut unsafe { state.entries.get_unchecked_mut(index.get()) }.value;
            let slot: &mut router::Slot<'d, H::Connection, DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project_mut(storage) };
            let peer = slot.peer_addr;
            let mtu = slot.max_packet_bytes.get() as usize;
            match slot.conn.try_packet_to(packet, self.now, mtu, peer) {
                Ok(packet) => Ok((peer, packet)),
                Err(error) => Err(error),
            }
        };
        state.settle(index, self.now, None);
        let (peer, packet) = match result {
            Ok(sent) => sent,
            Err(error) => return Err(o3::mem::Rejected::new(self, error)),
        };
        self.slot.insert((
            peer.addr(),
            crate::runtime::endpoint::reactor::buffers::Entry { packet },
        ));
        Ok(())
    }
}

impl<'a, 'd, A, C, const DOMAIN: u8, B> Set<'a, 'd, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    pub(crate) fn new(
        root: &'a mut router::State<'d, A, C, DOMAIN, B>,
        now: time::Instant,
    ) -> Self {
        Self { root, now }
    }

    pub fn has_ready(&self) -> bool {
        self.root.queues[mux::APPLICATION_QUEUE].first().is_some()
    }

    pub fn select_application(
        self,
        handle: id::Handle<A::Identity, DOMAIN>,
    ) -> Result<Selected<'a, 'd, A, C, DOMAIN, B>, errors::Access> {
        self.root.select_application(handle, self.now)
    }

    pub fn next<R>(
        mut self,
        op: impl for<'view> FnOnce(
            id::Handle<A::Identity, DOMAIN>,
            &'view mut C,
            scope::Access<'view, 'd, DOMAIN, B>,
        ) -> R,
    ) -> Option<R> {
        let index = self.root.queues[mux::APPLICATION_QUEUE].first()?;
        let handle = {
            let storage = &unsafe { self.root.entries.get_unchecked(index.get()) }.value;
            let slot: &router::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project(storage) };
            if slot.conn.view().is_closing() {
                return None;
            }
            self.root
                .binding
                .domain
                .handle(index.position(), storage.metadata().get())
        };
        Some(Identity::scope_mut(&mut self, |brand, set| {
            set.root
                .sync_queue::<{ mux::APPLICATION_QUEUE }>(index, Some(false));
            set.root
                .sync_queue::<{ mux::STREAM_QUEUE }>(index, Some(false));
            set.root
                .sync_queue::<{ mux::DATAGRAM_QUEUE }>(index, Some(false));
            let result = {
                let storage = &mut unsafe { set.root.entries.get_unchecked_mut(index.get()) }.value;
                let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                    unsafe { o3::mem::raw::Storage::project_mut(storage) };
                let router::Slot {
                    conn, connection, ..
                } = slot;
                // A ready, nonclosing installed row retains its application value.
                let app = unsafe { &mut *connection.as_mut_slice().as_mut_ptr() };
                op(handle, app, scope::Access::new(conn, brand.reborrow()))
            };
            set.root.settle(index, set.now, None);
            result
        }))
    }
}

impl<'d, A, C, const DOMAIN: u8, B> Selected<'_, 'd, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    pub fn run<R>(
        mut self,
        op: impl for<'view> FnOnce(&'view mut C, scope::Access<'view, 'd, DOMAIN, B>) -> R,
    ) -> R {
        Identity::scope_mut(&mut self, |brand, selected| {
            let result = {
                let storage = &mut unsafe {
                    selected
                        .root
                        .entries
                        .get_unchecked_mut(selected.index.get())
                }
                .value;
                let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                    unsafe { o3::mem::raw::Storage::project_mut(storage) };
                let router::Slot {
                    conn, connection, ..
                } = slot;
                // Successful installation owns Some(C); only closing or retirement can take it.
                let app = unsafe { &mut *connection.as_mut_slice().as_mut_ptr() };
                op(app, scope::Access::new(conn, brand.reborrow()))
            };
            selected.root.settle(selected.index, selected.now, None);
            result
        })
    }
}

impl<'d, A, C, const DOMAIN: u8, B> router::State<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<
            'd,
            DOMAIN,
            Identity = id::Driver<'d>,
            Random = <id::Driver<'d> as issuer::Binding>::Authority,
        >,
    B: stream::Recv,
{
    pub(in crate::runtime) fn try_new(
        limits: mux::builder::Plan,
        driver: &mut dope::core::driver::Local<'d>,
        route: A::LocalRoute,
        server: Option<&A::Server>,
    ) -> Result<(Self, Option<retry::Key>), mux::builder::Failure> {
        use mux::builder::Failure;
        use o3::alloc::BoxSliceExt as _;
        use o3::depot::{
            capacity, heap,
            queue::{
                indexed::{
                    lanes,
                    planes::{self, groups},
                },
                tagged,
            },
        };
        use o3::mem;
        let slots = limits.conns();
        let packets = capacity::Count::new(limits.queue.count().get());
        let bytes = limits.bytes();
        let domain = id::Domain::for_driver(driver).ok_or(Failure::Connection(
            errors::Connect::IdentifierSpaceExhausted,
        ))?;
        let issuer = issuer::Issuer::for_driver(driver)
            .map_err(errors::Connect::RandomSpaceExhausted)
            .map_err(Failure::Connection)?;
        let binding: router::Binding<'d, A, DOMAIN> = router::Binding {
            domain,
            route,
            issuer,
            opening_lifetime: limits.opening_lifetime,
        };
        let retry;
        let mut state = Self {
            priority:
                heap::raw::Capacity::<(links::Index, std::time::Instant), u32, (), _>::try_new(
                    slots,
                )
                .and_then(|capacity| capacity.allocate())
                .map_err(router::Error::Deadlines)
                .map_err(Failure::Storage)?,
            entries: Box::try_from_fn(slots.get(), |index| {
                // SAFETY: the admitted Limit bounds this row and excludes END.
                let index =
                    unsafe { <links::Index as o3::depot::raw::Compact>::from_raw(index as u32) };
                planes::Node::new(index, mem::raw::Storage::new(router::Epoch::default()))
            })
            .map_err(|error| {
                Failure::Storage(router::Error::Entries {
                    capacity: slots,
                    error,
                })
            })?
            .into_vec(),
            cid_hash: binding.issuer.hash_seed::<{ issuer::CID_HASH_LANE }>(),
            cids: Box::try_default((slots.get() * 2).next_power_of_two()).map_err(|error| {
                Failure::Storage(router::Error::Cids {
                    capacity: slots,
                    error,
                })
            })?,
            reset_hash: binding.issuer.hash_seed::<{ issuer::RESET_HASH_LANE }>(),
            records: lanes::runtime::Fifo::try_new(tagged::Domain::bounded(
                groups::Rows::<_, 2>::new(slots),
                groups::Buckets::<_, 4>::new(slots),
            ))
            .map_err(|error| {
                Failure::Storage(router::Error::Reset {
                    capacity: slots,
                    error,
                })
            })?,
            binding: {
                retry = match server.map(A::config) {
                    Some(config)
                        if config.0.security.require_address_validation
                            && config.0.security.retry_token_secret.is_some() =>
                    {
                        Some(retry::Key::try_new().map_err(Failure::Retry)?)
                    }
                    _ => None,
                };
                binding
            },
            queues: [const { links::raw::Chain::new() }; mux::QUEUE_PLANES],
            active: 0,
            retained: 0,
            flush_blocked: 0,
            flush_bytes: 0,
            _thread: o3::base::marker::ThreadBound::NEW,
            outgoing: output::Storage::try_new(packets, bytes).map_err(|error| {
                Failure::Output {
                    packets,
                    bytes,
                    error,
                }
            })?,
            drive: router::drive::State::default(),
            receive_workspace: crate::conn::Workspace::try_new().map_err(Failure::Workspace)?,
            lifecycle: mux::manage::State::default(),
        };
        for index in 0..slots.get() {
            // SAFETY: every fresh row is vacant and the admitted Limit excludes END.
            let index =
                unsafe { <links::Index as o3::depot::raw::Compact>::from_raw(index as u32) };
            unsafe {
                <Self as o3::depot::raw::Hooks<{ mux::FREE_QUEUE }>>::chain_push(
                    &state,
                    &state.queues[mux::FREE_QUEUE],
                    index,
                )
            };
        }
        state.outgoing.cache.gso = limits.gso;
        Ok((state, retry))
    }
}
