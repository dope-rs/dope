use crate::conn::output::control::journal::storage::changes;
use o3::base::cell::region::Identity;
use o3::depot::queue::tagged::raw::Head as _;

use crate::conn::wire::path::local;
use crate::conn::{id, output::transmit, scope};
use crate::runtime::mux::router::routing::issuer::Source as _;
use crate::runtime::mux::{handler, router::drive};
use crate::runtime::{
    mux::{self, auth, router},
    routing::LocalRoute as _,
};
use crate::{conn, stream, wire::packet};
use crate::{
    errors,
    proto::{datagram::Size, path::Peer},
};
use o3::depot::{
    capacity,
    queue::{
        indexed::{lanes, planes::groups},
        links, tagged,
    },
};
use std::{num::NonZero, pin, time};

impl<'d, A, C, const DOMAIN: u8, B> router::State<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    pub(crate) fn notify<H>(
        &mut self,
        mut handler: pin::Pin<&mut H>,
        at: <A::Identity as id::Temporal>::Observation,
    ) -> drive::Step
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h> pin::Pin<&'h mut H>: stream::release::Sink<id::Handle<A::Identity, DOMAIN>>,
    {
        let Some(index) = self.queues[mux::NOTIFY_QUEUE].first() else {
            return drive::Step::Idle;
        };
        self.sync_queue::<{ mux::NOTIFY_QUEUE }>(index, Some(false));
        Identity::scope_mut(self, |brand, root| {
            {
                // NOTIFY membership retains initialization until retirement unlinks the row.
                let storage = &mut unsafe { root.entries.get_unchecked_mut(index.get()) }.value;
                let handle = root
                    .binding
                    .domain
                    .handle(index.position(), storage.metadata().get());
                let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                    unsafe { o3::mem::raw::Storage::project_mut(storage) };
                let router::Slot {
                    conn,
                    connection,
                    flags,
                    ..
                } = slot;
                if conn.is_closing() {
                    if let Some(mut app) = connection.take() {
                        if H::CLOSING {
                            H::closing(
                                handler.as_mut(),
                                &mut app,
                                scope::Access::new(&mut *conn, brand.reborrow()),
                                handle,
                            );
                        }
                        conn.cancel_application(&mut handler, handle);
                        H::close(
                            handler.as_mut(),
                            handler::Close::new(brand.reborrow(), at.into()),
                            app,
                            handle,
                        );
                    }
                } else {
                    // Only closing and retirement can take the installed application.
                    let app = unsafe { &mut *connection.as_mut_slice().as_mut_ptr() };
                    'dispatch: {
                        if conn
                            .peer
                            .reconcile
                            .contains(conn::Effects::EARLY_DATA_REJECTED)
                        {
                            conn.peer
                                .reconcile
                                .remove(conn::Effects::EARLY_DATA_REJECTED);
                            if H::EARLY_REJECTED {
                                H::early_rejected(handler.as_mut(), app, handle);
                            }
                            conn.peer.reconcile.insert(conn::Effects::NOTIFY);
                            break 'dispatch;
                        }
                        if conn.egress.lifecycle.state == conn::State::Established
                            && flags.notification != router::Notification::Ready
                        {
                            flags.notification = router::Notification::Ready;
                            if H::ESTABLISHED {
                                if H::DEFER_ESTABLISHED {
                                    flags.notification = router::Notification::Pending;
                                }
                                H::established(
                                    handler.as_mut(),
                                    app,
                                    scope::Access::new(&mut *conn, brand.reborrow()),
                                    handle,
                                    at,
                                );
                            }
                            if flags.notification == router::Notification::Ready {
                                conn.peer.reconcile.insert(conn::Effects::NOTIFY);
                            }
                            break 'dispatch;
                        }
                        if H::PULL_DATAGRAMS && H::PULL_STREAMS {
                            if !conn.receive.datagrams.is_empty() || !conn.streams.events.is_empty()
                            {
                                conn.peer.reconcile.set_ready(true);
                            }
                            break 'dispatch;
                        }
                        let ready = flags.notification == router::Notification::Ready;
                        let first = ready && flags.stream_first;
                        for stream_first in [first, !first] {
                            if stream_first {
                                if H::PULL_STREAMS {
                                    if !conn.streams.events.is_empty() {
                                        conn.peer.reconcile.set_ready(true);
                                    }
                                    continue;
                                }
                                let Some(event) = conn.streams.events.poll_mux() else {
                                    continue;
                                };
                                flags.stream_first = false;
                                let action = if H::STREAMS {
                                    let access = scope::Access::new(&mut *conn, brand.reborrow());
                                    let event = conn::stream::BoundEvent::new(
                                        access.brand(),
                                        event.event(),
                                        event.stream_key(),
                                    );
                                    if ready {
                                        H::stream(handler.as_mut(), app, access, handle, event, at)
                                    } else {
                                        H::early_stream(
                                            handler.as_mut(),
                                            app,
                                            access,
                                            handle,
                                            event,
                                            at,
                                        )
                                    }
                                } else {
                                    mux::Disposition::Accept
                                };
                                let accept = action == mux::Disposition::Accept;
                                conn.streams.finish_mux(accept);
                                if ready || accept {
                                    conn.peer.reconcile.insert(conn::Effects::NOTIFY);
                                    break 'dispatch;
                                }
                            } else {
                                if H::PULL_DATAGRAMS {
                                    if !conn.receive.datagrams.is_empty() {
                                        conn.peer.reconcile.set_ready(true);
                                    }
                                    continue;
                                }
                                let Some(data) = conn.receive.datagrams.pop_front() else {
                                    continue;
                                };
                                flags.stream_first = true;
                                if H::DATAGRAMS {
                                    H::datagram(
                                        handler.as_mut(),
                                        app,
                                        scope::Access::new(&mut *conn, brand.reborrow()),
                                        handle,
                                        data,
                                        at,
                                    );
                                } else {
                                    drop(data);
                                }
                                conn.peer.reconcile.insert(conn::Effects::NOTIFY);
                                break 'dispatch;
                            }
                        }
                    }
                }
            }
            root.settle(index, at.into(), None);
            drive::Step::Driven
        })
    }

    pub(crate) fn install<H>(
        &mut self,
        index: links::Index,
        mut handler: pin::Pin<&mut H>,
        brand: Identity<'_>,
        mut conn: conn::Machine<'d, DOMAIN, B>,
        tls: Option<A::Session>,
        peer: Peer,
        limit: Size,
        now: time::Instant,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Connect>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
    {
        conn.try_open(now, self.binding.opening_lifetime)
            .map_err(|error| errors::Connect::Protocol(error.into()))?;
        conn.path.bind(peer);
        unsafe {
            <Self as o3::depot::raw::Hooks<{ mux::FREE_QUEUE }>>::chain_pop(
                &self,
                &self.queues[mux::FREE_QUEUE],
                index,
            )
        }
        .idle();
        let epoch = unsafe { self.entries.get_unchecked_mut(index.get()) }
            .value
            .metadata_mut()
            .issue();
        let handle = self.binding.domain.handle(index.position(), epoch);
        conn.peer.reconcile.insert(conn::Effects::ROUTING);
        let app = H::create(
            handler.as_mut(),
            scope::Access::new(&mut conn, brand.reborrow()),
            handle,
        );
        let Some(app) = app else {
            let storage = &unsafe { self.entries.get_unchecked(index.get()) }.value;
            if storage.metadata().next().is_some() {
                self.sync_queue::<{ mux::FREE_QUEUE }>(index, Some(true));
            }
            return Err(errors::Connect::ApplicationRejected);
        };
        let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
        // FREE admission retained this None value while metadata and the new connection were used.
        unsafe { o3::mem::raw::Storage::vacancy(storage) }
            .insert(router::Slot::new(conn, tls, app, peer, limit));
        Ok(handle)
    }

    pub(crate) fn reap_one<H>(
        &mut self,
        mut handler: pin::Pin<&mut H>,
        now: time::Instant,
    ) -> Result<drive::Step, errors::Transmit<A::Identity, DOMAIN>>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h> pin::Pin<&'h mut H>: stream::release::Sink<id::Handle<A::Identity, DOMAIN>>,
    {
        let Some(index) = self.queues[mux::REAP_QUEUE].first() else {
            return Ok(drive::Step::Idle);
        };
        self.sync_queue::<{ mux::REAP_QUEUE }>(index, Some(false));
        let (handle, retry) = {
            let storage = &unsafe { self.entries.get_unchecked(index.get()) }.value;
            let slot: &router::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project(storage) };
            (
                self.binding
                    .domain
                    .handle(index.position(), storage.metadata().get()),
                slot.conn.view().is_retry_due(now),
            )
        };
        let token = if retry {
            self.binding.issuer.challenge()
        } else {
            None
        };
        let (closed, result) = {
            let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
            let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project_mut(storage) };
            let conn = &mut slot.conn;
            conn.peer.reconcile.insert(conn::Effects::SCHEDULER);
            if conn.deadline().is_some_and(|deadline| deadline <= now) {
                conn.peer.application_deadline = None;
                conn.peer.application_timeout = true;
                conn.peer.reconcile.set_ready(true);
            }
            let result = 'service: {
                if !conn.is_closing() {
                    let (_, pto) = match conn.try_pto() {
                        Ok(pto) => pto,
                        Err(error) => break 'service Err(transmit::Error::Timing(error)),
                    };
                    let effects = match conn.path.try_service(now, pto, token, &mut conn.control) {
                        Ok(effects) => effects,
                        Err(error) => break 'service Err(transmit::Error::Path(error)),
                    };
                    conn.peer.reconcile.merge(effects);
                }
                conn.peer.reconcile.insert(conn::Effects::RECOVERY);
                conn.try_loss(now).map_err(transmit::Error::Timing)
            };
            (conn.egress.lifecycle.state == conn::State::Closed, result)
        };
        self.settle(index, now, None);
        if closed {
            Identity::scope_mut(self, |brand, root| {
                root.retire(index, handle, handler.as_mut(), brand, now);
            });
        }
        result.map_err(|cause| errors::Transmit::new(handle, cause))?;
        Ok(drive::Step::Driven)
    }

    pub(crate) fn maintain_rotation(
        &mut self,
        schedule: &mut crate::proto::cid::Schedule,
        now: time::Instant,
    ) -> usize {
        let Some(deadline) = schedule.deadline else {
            return 0;
        };
        if now < deadline {
            return 0;
        }
        let capacity = self.records.capacity().root().get();
        let start = usize::from(schedule.cursor);
        if self.active == 0 || start >= capacity {
            schedule.cursor = 0;
            schedule.deadline =
                now.checked_add(time::Duration::from_nanos(schedule.interval_ns.get()));
            return 0;
        }
        let end = start
            .saturating_add(usize::from(schedule.scan_budget.get()))
            .min(capacity);
        let mut started = 0;
        for raw in start..end {
            let queued = {
                let storage = &mut unsafe { self.entries.get_unchecked_mut(raw) }.value;
                let Some(slot) = storage.get_mut() else {
                    continue;
                };
                let conn = &mut slot.conn;
                if conn.egress.lifecycle.state == conn::State::Established
                    && matches!(conn.path.local.rotate(), local::Rotation::Queued)
                {
                    let pending = changes::admission(&conn.control, &conn.path.local).is_some();
                    conn.egress.derived.advertise(pending);
                    conn.peer
                        .reconcile
                        .insert(conn::Effects::TRANSMIT | conn::Effects::ROUTING);
                    true
                } else {
                    false
                }
            };
            let index = unsafe { <links::Index as o3::depot::raw::Compact>::from_raw(raw as u32) };
            self.settle(index, now, None);
            started += usize::from(queued);
        }
        if end == capacity {
            schedule.cursor = 0;
            schedule.deadline =
                now.checked_add(time::Duration::from_nanos(schedule.interval_ns.get()));
        } else {
            schedule.cursor = schedule.cursor.wrapping_add(schedule.scan_budget.get());
            schedule.deadline = Some(now);
        }
        started
    }

    pub(crate) fn try_datagram(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
        data: Vec<u8>,
        now: time::Instant,
    ) -> Result<(), errors::SendFailure<Vec<u8>>> {
        let index = match self.select(handle) {
            Ok(index) => index,
            Err(errors::Access::Closed | errors::Access::InvalidHandle) => {
                return Err(errors::SendFailure::Closed(data));
            }
        };
        let result = {
            let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
            let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project_mut(storage) };
            slot.conn.queue_datagram(data)
        };
        self.settle(index, now, None);
        result
    }

    pub(crate) fn try_close(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
        now: time::Instant,
    ) -> Result<(), errors::Access> {
        let index = self.select(handle)?;
        {
            let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
            let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project_mut(storage) };
            if slot
                .conn
                .queue_close(conn::life::status::phase::Close::LocalApplication {
                    error_code: errors::Code::ZERO,
                    reason: Vec::new(),
                })
            {
                slot.conn.peer.reconcile.insert(conn::Effects::LIFECYCLE);
            }
        }
        self.settle(index, now, None);
        Ok(())
    }

    pub(crate) fn receive<H, I, P>(
        &mut self,
        index: links::Index,
        handle: conn::id::Handle<A::Identity, DOMAIN>,
        mut handler: std::pin::Pin<&mut H>,
        local: Option<conn::wire::path::LocalCidKey>,
        from: crate::proto::path::Peer,
        outer_bytes: usize,
        input: crate::wire::packet::long::Datagram<I>,
        keep: P,
        now: time::Instant,
    ) -> Result<(), crate::errors::Receive>
    where
        H: crate::runtime::mux::handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h, 'peer> std::pin::Pin<&'h mut H>: conn::wire::ingress::events::Sink<
                conn::id::Handle<A::Identity, DOMAIN>,
                &'peer std::net::SocketAddr,
            >,
        I: crate::wire::packet::long::Buffer + o3::buffer::raw::Store,
        for<'p> &'p mut I: crate::wire::packet::long::sequence::Sequence,
        P: conn::wire::ingress::Policy<I, B>,
        for<'p> P: conn::wire::ingress::Policy<
                <&'p mut I as crate::wire::packet::long::sequence::Sequence>::First,
                B,
            >,
    {
        if let Ok(vn) = packet::version::Negotiation::decode(input.as_ref()) {
            if let Some(token) = conn::wire::path::reset::Token::from_tail(input.as_ref())
                && self.detect(from, token, now)
            {
                return Ok(());
            }
            {
                let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
                let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                    unsafe { o3::mem::raw::Storage::project_mut(storage) };
                let conn = &mut slot.conn;
                if matches!(conn.peer.local, crate::wire::stream::Initiator::Client)
                    && conn.egress.lifecycle.state == conn::State::Handshaking
                    && conn.path.origin.peer_first_scid.is_none()
                    && !conn.control.is_retry()
                    && vn.dcid().as_ref() == conn.path.local.cid().as_ref()
                    && vn.scid().as_ref() == conn.path.origin.original_dcid.as_slice()
                    && !vn.contains(packet::QUIC_V1)
                {
                    conn.close_now();
                    conn.peer.reconcile.insert(conn::Effects::LIFECYCLE);
                }
            }
            self.settle(index, now, None);
            return Ok(());
        }
        let wire_len = input.as_ref().len();
        let peer = from.addr();
        let received = {
            let Self {
                entries,
                binding,
                receive_workspace: work,
                ..
            } = self;
            let storage = &mut unsafe { entries.get_unchecked_mut(index.get()) }.value;
            let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project_mut(storage) };
            let conn = &mut slot.conn;
            let token = if !conn.is_closing() && conn.path.ingress().is_new(from) {
                binding
                    .issuer
                    .challenge()
                    .zip(binding.issuer.challenge())
                    .map(|(candidate, previous)| [candidate, previous])
            } else {
                None
            };
            conn.path.begin(from, wire_len, outer_bytes, token);
            let (result, reset) = conn.receive(
                work,
                local,
                input,
                keep,
                now,
                &mut handler,
                handle,
                &peer,
                wire_len,
            );
            conn.path.end(&conn.control);
            (result.map_err(crate::errors::Receive::Packet), reset)
        };
        self.settle(index, now, None);
        let (result, reset) = received;
        if reset.is_some_and(|token| self.detect(from, token, now)) {
            Ok(())
        } else {
            result
        }
    }

    pub(crate) fn detect(
        &mut self,
        from: crate::proto::path::Peer,
        token: conn::wire::path::reset::Token,
        now: time::Instant,
    ) -> bool {
        use o3::depot::raw::TagStore as _;
        let endpoint = self
            .records
            .endpoint(self.reset_hash.hash_bytes(token.as_slice()));
        let lane = (u32::MAX - endpoint.get()) as usize;
        let mut next = unsafe { self.records.heads().get_unchecked(lane) }.first();
        let mut matched = false;
        while let Some(record) = next {
            let matches = {
                let node = unsafe { self.records.nodes().get_unchecked(record.get()) };
                next = unsafe { node.hook.next_in(endpoint) };
                unsafe { (&*node.value.get()).assume_init_ref() }.matches(token)
            };
            if !matches {
                continue;
            }
            // The linked record retains its initialized row until terminal unlink.
            let index = unsafe {
                <links::Index as o3::depot::raw::Compact>::from_raw((record.get() / 2) as u32)
            };
            let accepted = {
                let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
                let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                    unsafe { o3::mem::raw::Storage::project_mut(storage) };
                match slot.conn.reset(Some(from), token) {
                    conn::machine::Reset::Ignore => false,
                    conn::machine::Reset::Accept => {
                        slot.conn.peer.reconcile.insert(conn::Effects::LIFECYCLE);
                        true
                    }
                }
            };
            if accepted {
                self.refresh(index, now, conn::DeadlineMode::Exact, None);
                matched = true;
            }
        }
        matched
    }

    pub(crate) unsafe fn cid_cell(
        &self,
        index: links::Index,
    ) -> &o3::mem::raw::Storage<conn::wire::path::local::Assigned> {
        let node = unsafe { self.entries.get_unchecked(index.get() >> 4) };
        let slot: &router::Slot<'d, C, DOMAIN, B, A::Session> =
            unsafe { o3::mem::raw::Storage::project(&node.value) };
        let ordinal = index.get() & 15;
        if ordinal == conn::MAX_ACTIVE_CONNECTION_IDS {
            &slot.alias
        } else {
            unsafe { &slot.conn.path.local.cids.slots.get_unchecked(ordinal).node }
        }
    }

    pub(crate) unsafe fn cid_cell_mut(
        &mut self,
        index: links::Index,
    ) -> &mut o3::mem::raw::Storage<conn::wire::path::local::Assigned> {
        let node = unsafe { self.entries.get_unchecked_mut(index.get() >> 4) };
        let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
            unsafe { o3::mem::raw::Storage::project_mut(&mut node.value) };
        let ordinal = index.get() & 15;
        if ordinal == conn::MAX_ACTIVE_CONNECTION_IDS {
            &mut slot.alias
        } else {
            unsafe {
                &mut slot
                    .conn
                    .path
                    .local
                    .cids
                    .slots
                    .get_unchecked_mut(ordinal)
                    .node
            }
        }
    }

    pub(crate) fn cid_index(
        row: links::Index,
        ordinal: o3::depot::array::Index<{ conn::MAX_ACTIVE_CONNECTION_IDS + 1 }>,
    ) -> links::Index {
        const {
            assert!(mux::MAX_CONNECTIONS <= u16::MAX as usize + 1);
            assert!(conn::MAX_ACTIVE_CONNECTION_IDS < 16);
        }
        let value = ((row.get() << 4) | ordinal.index()) as u32;
        unsafe { <links::Index as o3::depot::raw::Compact>::from_raw(value) }
    }

    pub(crate) fn find_cid(
        &self,
        bytes: &[u8],
        hash: u64,
    ) -> Option<(links::Index, Option<conn::wire::path::LocalCidKey>)> {
        let lane = hash as usize & (self.cids.len() - 1);
        let endpoint = unsafe { NonZero::new_unchecked(u32::MAX - lane as u32) };
        let mut next = unsafe { self.cids.get_unchecked(lane) }.first();
        while let Some(index) = next {
            let assigned = unsafe { o3::mem::raw::Storage::project(self.cid_cell(index)) };
            if assigned.value().as_slice() == bytes {
                let row = unsafe {
                    <links::Index as o3::depot::raw::Compact>::from_raw((index.get() >> 4) as u32)
                };
                return Some((row, assigned.local()));
            }
            next = unsafe { assigned.hook().next_in(endpoint) };
        }
        None
    }

    pub(crate) fn next_cid(&mut self, excluded: Option<&[u8]>) -> Option<(packet::cid::Id, u64)> {
        const CAPACITY: usize = conn::MAX_ACTIVE_CONNECTION_IDS + 1;
        const { assert!(mux::MAX_CONNECTIONS <= (usize::MAX - 2) / CAPACITY) };
        let mut left = self.active as usize * CAPACITY + 1 + usize::from(excluded.is_some());
        while left != 0 {
            left -= 1;
            let value = self.binding.route.issue(self.binding.issuer.entropy()?);
            if excluded.is_some_and(|excluded| value.as_slice() == excluded) {
                continue;
            }
            let hash = self.cid_hash.hash(value.as_slice());
            if self.find_cid(value.as_slice(), hash).is_none() {
                return Some((value, hash));
            }
        }
        None
    }

    pub(crate) fn publish_cids(
        &mut self,
        row: links::Index,
        local: (packet::cid::Id, u64),
        alias: Option<(packet::cid::Id, u64)>,
    ) {
        use conn::wire::path::local::Assigned;
        use o3::depot::array;
        self.active += 1;
        self.flush_blocked = 0;
        let index = Self::cid_index(row, array::Index::at::<0>());
        {
            let assigned = unsafe { o3::mem::raw::Storage::project_mut(self.cid_cell_mut(index)) };
            *assigned = Assigned::new(local.0, assigned.local(), index);
        }
        let endpoint = unsafe {
            NonZero::new_unchecked(u32::MAX - (local.1 as usize & (self.cids.len() - 1)) as u32)
        };
        let assigned = unsafe { o3::mem::raw::Storage::project(self.cid_cell(index)) };
        unsafe { assigned.hook().push::<true, _>(self, endpoint, index) };
        if let Some((value, hash)) = alias {
            let index = Self::cid_index(
                row,
                array::Index::at::<{ conn::MAX_ACTIVE_CONNECTION_IDS }>(),
            );
            unsafe { o3::mem::raw::Storage::vacancy(self.cid_cell_mut(index)) }
                .insert(Assigned::new(value, None, index));
            let endpoint = unsafe {
                NonZero::new_unchecked(u32::MAX - (hash as usize & (self.cids.len() - 1)) as u32)
            };
            let assigned = unsafe { o3::mem::raw::Storage::project(self.cid_cell(index)) };
            unsafe { assigned.hook().push::<true, _>(self, endpoint, index) };
        }
    }

    pub(crate) fn remove_cid(&mut self, row: links::Index, local: conn::wire::path::LocalCidKey) {
        let index = Self::cid_index(row, local.slot_index().widen());
        {
            let cell = unsafe { self.cid_cell(index) };
            let Some(value) = cell.get() else { return };
            if value.local() != Some(local) {
                return;
            }
            unsafe { value.hook().unlink(self, index) };
        }
        unsafe { o3::mem::raw::Storage::occupy(self.cid_cell_mut(index)) }.clear();
    }

    pub(crate) fn detach_cids(&mut self, row: links::Index) {
        for ordinal in o3::depot::array::Index::<{ conn::MAX_ACTIVE_CONNECTION_IDS + 1 }>::iter() {
            let index = Self::cid_index(row, ordinal);
            let cell = unsafe { self.cid_cell(index) };
            if let Some(value) = cell.get() {
                unsafe { value.hook().unlink(self, index) };
            }
        }
    }

    pub(crate) fn clear_resets(
        records: &mut lanes::runtime::Fifo<
            conn::wire::path::reset::Token,
            groups::Rows<capacity::Limit<{ mux::MAX_CONNECTIONS }>, 2>,
            groups::Buckets<capacity::Limit<{ mux::MAX_CONNECTIONS }>, 4>,
            links::raw::List,
        >,
        row: links::Index,
    ) {
        for ordinal in 0..2 {
            let index = unsafe {
                <links::Index as o3::depot::raw::Compact>::from_raw(
                    (row.get() * 2 + ordinal) as u32,
                )
            };
            let node = unsafe { records.nodes().get_unchecked(index.get()) };
            if node.hook.is_linked(index) {
                unsafe {
                    node.hook.unlink(records, index);
                    (&mut *node.value.get()).assume_init_drop();
                }
            }
        }
    }

    pub(crate) fn sync_routes(&mut self, row: links::Index) {
        {
            let Self {
                entries,
                records,
                reset_hash,
                ..
            } = self;
            let storage = &mut unsafe { entries.get_unchecked_mut(row.get()) }.value;
            let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project_mut(storage) };
            let peer = &mut slot.conn.path.peer;
            if peer.is_dirty() {
                let mut current = [None; 2];
                for token in peer.reset_tokens() {
                    if current.iter().flatten().any(|known| token.matches(*known)) {
                        continue;
                    }
                    if let Some(vacant) = current.iter_mut().find(|entry| entry.is_none()) {
                        *vacant = Some(token);
                    }
                }
                Self::clear_resets(records, row);
                for (ordinal, token) in current.into_iter().enumerate() {
                    let Some(token) = token else { continue };
                    let endpoint = records.endpoint(reset_hash.hash_bytes(token.as_slice()));
                    let index = unsafe {
                        <links::Index as o3::depot::raw::Compact>::from_raw(
                            (row.get() * 2 + ordinal) as u32,
                        )
                    };
                    let node = unsafe { records.nodes().get_unchecked(index.get()) };
                    unsafe {
                        (*node.value.get()).write(token);
                        node.hook.push::<true, _>(records, endpoint, index);
                    }
                }
                peer.sync_tokens();
            }
            if !slot.conn.path.local.is_dirty() {
                return;
            }
        }
        loop {
            let local = {
                let storage = &mut unsafe { self.entries.get_unchecked_mut(row.get()) }.value;
                let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                    unsafe { o3::mem::raw::Storage::project_mut(storage) };
                let state = &mut slot.conn.path.local;
                let mut removed = None;
                while let Some(index) = super::Index::pop(&mut state.pending.removals) {
                    let slot = unsafe { state.cids.slots.get_unchecked_mut(index.get()) };
                    if slot.cid.get().is_some() {
                        continue;
                    }
                    let key = index.key(slot.generation);
                    match slot.generation.checked_add(1) {
                        Some(next) => slot.generation = next,
                        None => state.cids.burned |= index.bit(),
                    }
                    removed = Some(key);
                    break;
                }
                removed
            };
            let Some(local) = local else { break };
            self.remove_cid(row, local);
        }
        {
            let storage = &mut unsafe { self.entries.get_unchecked_mut(row.get()) }.value;
            let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project_mut(storage) };
            let state = &mut slot.conn.path.local;
            let Some(issue) = state.issuance.get_mut() else {
                return;
            };
            state.cids.fill(issue, &state.pending);
        }
        loop {
            let (issued, local) = {
                let storage = &mut unsafe { self.entries.get_unchecked_mut(row.get()) }.value;
                let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                    unsafe { o3::mem::raw::Storage::project_mut(storage) };
                let state = &mut slot.conn.path.local;
                // The preceding admission remains valid; this operation never replaces issuance.
                let issue: &mut local::Issuance =
                    unsafe { o3::mem::raw::Storage::project_mut(&mut state.issuance) };
                let Some(issued) = issue.issues.pop() else {
                    break;
                };
                let index = issued.index();
                let slot = unsafe { state.cids.slots.get_unchecked_mut(index.get()) };
                if slot.cid.get().is_none() || slot.node.get().is_some() {
                    continue;
                }
                let key = issued.key(slot.generation).local();
                (issued, key)
            };
            let Some((value, hash)) = self.next_cid(None) else {
                let storage = &mut unsafe { self.entries.get_unchecked_mut(row.get()) }.value;
                let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                    unsafe { o3::mem::raw::Storage::project_mut(storage) };
                let issue: &mut local::Issuance =
                    unsafe { o3::mem::raw::Storage::project_mut(&mut slot.conn.path.local.issuance) };
                issue.issues.insert(issued);
                break;
            };
            let index = Self::cid_index(row, local.slot_index().widen());
            unsafe { o3::mem::raw::Storage::vacancy(self.cid_cell_mut(index)) }
                .insert(local::Assigned::new(value, Some(local), index));
            let endpoint = unsafe {
                NonZero::new_unchecked(u32::MAX - (hash as usize & (self.cids.len() - 1)) as u32)
            };
            let assigned = unsafe { o3::mem::raw::Storage::project(self.cid_cell(index)) };
            unsafe { assigned.hook().push::<true, _>(self, endpoint, index) };
            {
                let storage = &mut unsafe { self.entries.get_unchecked_mut(row.get()) }.value;
                let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                    unsafe { o3::mem::raw::Storage::project_mut(storage) };
                let state = &mut slot.conn.path.local;
                let slot = local.slot_index().get_mut(&mut state.cids.slots);
                let cid: &mut local::LocalCid = unsafe { o3::mem::raw::Storage::project_mut(&mut slot.cid) };
                let issue: &local::Issuance = unsafe { o3::mem::raw::Storage::project(&state.issuance) };
                cid.reset_token = issue.secret.token_for(value.as_slice());
            }
        }
    }

    pub(crate) fn settle(&mut self, index: links::Index, now: time::Instant, output: Option<bool>) {
        let (dirty, notify, flush, app, retry, input) = {
            let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
            let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project_mut(storage) };
            let conn = &mut slot.conn;
            let retry = conn.reconcile_output(now);
            if conn.egress.lifecycle.state != conn::State::Handshaking {
                slot.tls = None;
            }
            let dirty = conn.peer.reconcile.take();
            if dirty.is_empty() {
                return;
            }
            let closing = conn.is_closing();
            let app = if closing { Some(false) } else { dirty.ready() };
            let input = if app.is_some() || dirty.contains(conn::Effects::NOTIFY) {
                Some((
                    !conn.streams.events.is_empty(),
                    !conn.receive.datagrams.is_empty(),
                ))
            } else {
                None
            };
            if dirty.contains(conn::Effects::ROUTING) {
                if let Some(active) = conn.path.ingress().peer() {
                    slot.peer_addr = active;
                }
            }
            let notify = if dirty.contains(conn::Effects::NOTIFY) {
                Some(if closing {
                    slot.connection.is_some()
                } else {
                    input.is_some_and(|(stream, datagram)| stream || datagram)
                        || (conn.egress.lifecycle.state == conn::State::Established
                            && slot.flags.notification != router::Notification::Ready)
                })
            } else {
                None
            };
            let flush = if dirty.contains(conn::Effects::OUTPUT) {
                Some(if conn.egress.lifecycle.state == conn::State::Closed {
                    false
                } else if let Some(output) = output {
                    output
                } else {
                    conn.output_deadline(now)
                        .is_some_and(|deadline| deadline <= now)
                })
            } else {
                None
            };
            (dirty, notify, flush, app, retry, input)
        };
        if flush.is_some() || dirty.contains(conn::Effects::ROUTING) {
            self.flush_blocked = 0;
        }
        if dirty.contains(conn::Effects::ROUTING) {
            self.sync_routes(index);
        }
        self.sync_queue::<{ mux::NOTIFY_QUEUE }>(index, notify);
        self.sync_queue::<{ mux::FLUSH_QUEUE }>(index, flush);
        self.sync_queue::<{ mux::APPLICATION_QUEUE }>(index, app);
        if let Some((stream, datagram)) = input {
            let node = unsafe { self.entries.get_unchecked(index.get()) };
            let ready = index.is_linked(&node.hooks[mux::APPLICATION_QUEUE]);
            self.sync_queue::<{ mux::STREAM_QUEUE }>(index, Some(ready && stream));
            self.sync_queue::<{ mux::DATAGRAM_QUEUE }>(index, Some(ready && datagram));
        }
        if let Some(update) = dirty.deadline() {
            self.refresh(index, now, update, retry);
        }
        if dirty.contains(conn::Effects::EARLY_DATA_REJECTED) {
            let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
            let slot: &mut router::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project_mut(storage) };
            if !slot.conn.is_closing() {
                slot.conn
                    .peer
                    .reconcile
                    .insert(conn::Effects::EARLY_DATA_REJECTED | conn::Effects::NOTIFY);
                self.sync_queue::<{ mux::NOTIFY_QUEUE }>(index, Some(true));
            }
        }
    }

    pub(crate) fn reject_gso(
        &mut self,
        handle: conn::id::Handle<A::Identity, DOMAIN>,
        path: std::num::NonZero<u64>,
    ) {
        if !handle.belongs_to(self.binding.domain) {
            return;
        }
        let index = handle.index() as usize;
        if index >= self.records.capacity().root().get() {
            return;
        }
        let node = unsafe { self.entries.get_unchecked_mut(index) };
        if !node.value.metadata().matches(handle.generation()) {
            return;
        }
        let Some(slot) = node.value.get_mut() else {
            return;
        };
        if slot.conn.path.gso == Some(path) {
            slot.conn.path.gso = None;
        }
    }

    pub(crate) fn inspect(
        &self,
        handle: conn::id::Handle<A::Identity, DOMAIN>,
    ) -> Option<(&C, conn::life::status::View<'_, 'd, DOMAIN, B>)> {
        if !handle.belongs_to(self.binding.domain) {
            return None;
        }
        let storage = &self.entries.get(handle.index() as usize)?.value;
        if !storage.metadata().matches(handle.generation()) {
            return None;
        }
        let slot = storage.get()?;
        Some((
            slot.connection.as_ref()?,
            conn::life::status::View::new(&slot.conn, ()),
        ))
    }
}

unsafe impl<'d, A, C, const DOMAIN: u8, B> o3::depot::raw::TagStore
    for router::State<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    type Head = links::raw::List;
    type Heads = [links::raw::List];

    fn heads(&self) -> &Self::Heads {
        &self.cids
    }

    fn is_node(&self, word: u32) -> bool {
        (word as usize) < mux::MAX_CONNECTIONS * 16
    }

    unsafe fn hook(&self, index: links::Index) -> &tagged::raw::Hook {
        unsafe { o3::mem::raw::Storage::project(self.cid_cell(index)) }.hook()
    }
}

impl<'d, A, const DOMAIN: u8, B> router::State<'d, A, (), DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN, Identity = conn::id::Driver<'d>>,
    B: stream::Recv,
{
    pub(crate) fn pull_datagram<P, K>(
        &mut self,
        bridge: std::pin::Pin<&mut crate::client::Bridge<'d, DOMAIN, P, K>>,
        now: time::Instant,
    ) -> Result<Option<(crate::client::AttemptId, B)>, crate::errors::Access>
    where
        P: crate::client::protocol::Protocol<'d, Receive = B>,
        K: crate::client::Backoff,
    {
        let Some(index) = self.queues[mux::DATAGRAM_QUEUE].first() else {
            return Ok(None);
        };
        let handle = {
            let storage = &unsafe { self.entries.get_unchecked(index.get()) }.value;
            let slot: &router::Slot<'d, (), DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project(storage) };
            if slot.conn.is_closing() {
                return Ok(None);
            }
            self.binding
                .domain
                .handle(index.position(), storage.metadata().get())
        };
        self.sync_queue::<{ mux::DATAGRAM_QUEUE }>(index, Some(false));
        Identity::scope_mut(self, |brand, root| {
            let result = 'pull: {
                let storage = &mut unsafe { root.entries.get_unchecked_mut(index.get()) }.value;
                let slot: &mut router::Slot<'d, (), DOMAIN, B, A::Session> =
                    unsafe { o3::mem::raw::Storage::project_mut(storage) };
                let mut conn = conn::scope::Access::new(&mut slot.conn, brand.reborrow());
                let bound = match bridge.bind_input(handle, &mut conn) {
                    Ok(Some(bound)) => bound,
                    Ok(None) => break 'pull Ok(None),
                    Err(error) => break 'pull Err(error),
                };
                let data = conn.machine.receive.datagrams.pop_front();
                let remaining = bridge.has_input(&mut conn);
                conn.set_ready(remaining);
                Ok(data.map(|data| (bound.attempt_id(), data)))
            };
            root.settle(index, now, None);
            result
        })
    }

    pub(crate) fn pull_stream<P, K>(
        &mut self,
        mut bridge: std::pin::Pin<&mut crate::client::Bridge<'d, DOMAIN, P, K>>,
        now: time::Instant,
    ) -> Result<
        Option<(crate::client::AttemptId, crate::client::protocol::Stream<B>)>,
        crate::errors::Access,
    >
    where
        P: crate::client::protocol::Protocol<'d, Receive = B>,
        K: crate::client::Backoff,
    {
        let Some(index) = self.queues[mux::STREAM_QUEUE].first() else {
            return Ok(None);
        };
        let handle = {
            let storage = &unsafe { self.entries.get_unchecked(index.get()) }.value;
            let slot: &router::Slot<'d, (), DOMAIN, B, A::Session> =
                unsafe { o3::mem::raw::Storage::project(storage) };
            if slot.conn.is_closing() {
                return Ok(None);
            }
            self.binding
                .domain
                .handle(index.position(), storage.metadata().get())
        };
        self.sync_queue::<{ mux::STREAM_QUEUE }>(index, Some(false));
        Identity::scope_mut(self, |brand, root| {
            let result = 'pull: {
                let storage = &mut unsafe { root.entries.get_unchecked_mut(index.get()) }.value;
                let slot: &mut router::Slot<'d, (), DOMAIN, B, A::Session> =
                    unsafe { o3::mem::raw::Storage::project_mut(storage) };
                let mut conn = conn::scope::Access::new(&mut slot.conn, brand.reborrow());
                let bound = match bridge.bind_input(handle, &mut conn) {
                    Ok(Some(bound)) => bound,
                    Ok(None) => break 'pull Ok(None),
                    Err(error) => break 'pull Err(error),
                };
                let input = if let Some(event) = conn.machine.streams.events.poll_mux() {
                    let (input, accept) = bridge.as_mut().receive_stream(&mut conn, event.event());
                    conn.machine.streams.finish_mux(accept);
                    input
                } else {
                    None
                };
                let remaining = bridge.has_input(&mut conn);
                conn.set_ready(remaining);
                Ok(input.map(|input| (bound.attempt_id(), input)))
            };
            root.settle(index, now, None);
            result
        })
    }
}
