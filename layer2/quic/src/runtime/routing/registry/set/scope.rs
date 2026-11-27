use crate::runtime::routing::registry;
use dope::runtime::civil;
use long::sequence::Sequence;
use o3::buffer::write::Sink as _;
use std::{ops, pin, time};

use crate::conn::wire::path::local::Assigned;
use crate::runtime::routing::registry::set::{Live, routes};
use o3::depot;
use o3::depot::{heap::indexed, queue::indexed::planes::bound};
use o3::depot::{
    index::Initialized,
    queue::{links, tagged},
};

use crate::runtime::mux::{auth, handler, output, router};
use crate::runtime::routing::registry::set::{
    Entries, Entry, Group, Set, Tokens,
    routes::{issues::Drain, node},
};
use crate::runtime::{brand, mux};
use crate::{
    conn::{
        self,
        life::{accept, options},
        wire::ingress,
    },
    errors,
    proto::{datagram::Size, epoch, path::Peer, recovery::pmtud},
    security::{qkdf, relay::Ticket, secrets},
    stream,
    wire::packet::{
        self,
        long::{self, retry},
    },
};
use conn::{id, scope};
use handler::hook::wire::cert;
use handler::hook::{
    life::{
        close::{self, Sink as _},
        closing,
    },
    set::{Dispatch, Target},
};
use registry::Key;
use router::{reset, routing::txn::install};

/// One installed generation remains stable until its whole scope is consumed.
pub(in crate::runtime) struct Scope<'storage, 'id, 'd, C, const DOMAIN: u8, B: stream::Recv, T> {
    pub(super) entries: Entries<'storage, 'id, 'd, C, DOMAIN, B, T>,
    pub(super) resets: Tokens<'storage, 'id>,
    pub(super) cids: &'storage mut registry::Table,
    pub(super) tokens: &'storage reset::Reset,
    pub(super) flush: &'storage mut super::Flush,
}

impl<'storage, 'id, 'd, C, const DOMAIN: u8, B: stream::Recv, T>
    Scope<'storage, 'id, 'd, C, DOMAIN, B, T>
{
    pub(in crate::runtime) fn with<R>(
        set: &'storage mut Set<'d, C, DOMAIN, B, T>,
        apply: impl for<'next> FnOnce(Scope<'storage, 'next, 'd, C, DOMAIN, B, T>) -> R,
    ) -> R {
        let Set {
            entries,
            cids,
            reset,
            counts,
            flush,
        } = set;
        bound::Scope::with(entries, |root| {
            let (entries, resets) = root.split();
            apply(Scope {
                entries: Entries {
                    source: entries.resident::<{ mux::FREE_QUEUE }>(),
                    counts,
                },
                resets,
                cids,
                tokens: reset,
                flush,
            })
        })
    }

    pub(in crate::runtime) fn reserve<A>(
        &mut self,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        closed: bool,
        ceiling: usize,
        options: &options::Options,
    ) -> Result<
        (
            registry::Available<'_, 'storage, 'id, 'd, C, DOMAIN, B, T>,
            Size,
            registry::Route<'id>,
        ),
        errors::Preflight,
    >
    where
        A: auth::Mode<'d, DOMAIN, Session = T>,
    {
        if closed {
            return Err(errors::Preflight::Closed);
        }
        // FREE retains None and next-generation admission in this unchanged Scope.
        let available =
            unsafe { self.entries.source.available() }.ok_or(errors::Preflight::Capacity)?;
        let limit = binding
            .packet_cap(options, ceiling)
            .ok_or(errors::Preflight::InvalidConfig)?;
        // The selected FREE entry still lends the original CID root and table.
        let local = unsafe {
            routes::next(
                available.root(),
                self.cids,
                self.entries.counts.active as usize,
                &binding.route,
                &mut binding.issuer,
                None,
            )
        }
        .ok_or(errors::Preflight::IdentifierSpaceExhausted)?;
        Ok((available, limit, local))
    }

    pub(in crate::runtime) fn accept<A, H, I, P, S>(
        &mut self,
        scope: brand::Token<'_>,
        mut sink: pin::Pin<&mut H>,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        outgoing: &mut output::Storage,
        work: &mut conn::Workspace,
        server: &A::Server,
        retry: Option<&retry::Key>,
        from: Peer,
        outer_bytes: usize,
        init: long::Admission<I>,
        keep: P,
        epoch: epoch::Sample<S>,
        hash: u64,
        now: time::Instant,
    ) -> Result<(), errors::Receive>
    where
        A: auth::Mode<'d, DOMAIN, Session = T>,
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>
            + cert::Sink<DOMAIN, A::Identity>,
        I: long::Buffer + o3::buffer::raw::Store,
        for<'p> &'p mut I: Sequence,
        P: ingress::Policy<I, B>,
        for<'p> P: ingress::Policy<<&'p mut I as Sequence>::First, B>,
        S: civil::Source,
    {
        // FREE was seeded with None and is only recycled after retirement or rejection.
        // Its next generation remains admitted until the selected entry is popped.
        let Some(available) = (unsafe { self.entries.source.available() }) else {
            return Ok(());
        };
        let table = &*self.cids;
        let active = self.entries.counts.active as usize;
        let cfg = A::config(server).0;
        if init.datagram_len() > pmtud::MAX_PMTU as usize {
            return Err(errors::Receive::Packet(conn::Error::PacketCeiling));
        }
        let alias = routes::Route::new(available.root(), init.dcid().into_owned(), hash);
        let dcid = alias.value();
        let gate = if init.is_single() {
            let Some(admitted) = (unsafe {
                admit_address(
                    scope.reborrow(),
                    available.root(),
                    table,
                    active,
                    binding,
                    outgoing,
                    retry,
                    cfg,
                    from,
                    epoch,
                    init.dcid(),
                    init.scid(),
                    init.token(),
                    init.datagram_len(),
                )
            })?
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
                let Some(admitted) = (unsafe {
                    admit_address(
                        scope.reborrow(),
                        available.root(),
                        table,
                        active,
                        binding,
                        outgoing,
                        retry,
                        cfg,
                        from,
                        epoch,
                        init.dcid(),
                        init.scid(),
                        init.token(),
                        init.datagram_len(),
                    )
                })?
                else {
                    return Ok(());
                };
                admitted
            }
        };
        let remote = init.scid().into_owned();
        let limit = binding
            .packet_cap(cfg, outgoing.bytes_capacity)
            .ok_or(errors::Receive::Packet(conn::Error::PacketCeiling))?;
        let input = init.into_inner();
        let local = unsafe {
            routes::next(
                available.root(),
                table,
                active,
                &binding.route,
                &mut binding.issuer,
                Some(dcid.as_slice()),
            )
        }
        .ok_or(errors::Receive::Packet(conn::Error::ConnectionIdLimit))?;
        let cid = local.value();
        let ids = match proof.value() {
            router::AddressProof::Retry { odcid } => {
                accept::Ids::retry(dcid, cid, remote, *odcid, dcid)
            }
            router::AddressProof::NewToken => accept::Ids::validated(dcid, cid, remote),
            router::AddressProof::Unvalidated => accept::Ids::initial(dcid, cid, remote),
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
        let (key, handle) = install::install(
            available,
            sink.as_mut(),
            binding,
            proof.brand(),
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
        self.publish(key, local, Some(alias));
        router::State::<A, C, DOMAIN, B>::reconcile(
            scope.reborrow(),
            self,
            key,
            binding,
            now,
            None,
        );
        self.receive(
            scope.reborrow(),
            sink.as_mut(),
            key,
            handle,
            None,
            binding,
            work,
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

    pub(in crate::runtime) fn hash(&self, bytes: &[u8]) -> u64 {
        self.cids.hash(bytes)
    }

    pub(in crate::runtime) fn find(
        &self,
        bytes: &[u8],
        hash: u64,
    ) -> Option<(Key<'id>, Option<conn::wire::path::LocalCidKey>)> {
        // The Scope owns both halves of this unchanged CID table.
        let (index, local) = unsafe { routes::scan(&self.entries.source, self.cids, bytes, hash) }?;
        let row = routes::parent(index);
        // A linked CID retains its initialized parent in this same frozen scope.
        let source = unsafe {
            depot::raw::Proof::<_, Initialized<Live<'storage, 'id, 'd, C, DOMAIN, B, T>>>::new((
                &self.entries.source,
                row,
            ))
        };
        Some((
            Key(o3::depot::queue::indexed::planes::resident::Key::from_live(
                source,
            )),
            local,
        ))
    }

    pub(in crate::runtime) fn bind<I: Copy>(
        &self,
        domain: id::Domain<I, DOMAIN>,
        handle: id::Handle<I, DOMAIN>,
    ) -> Option<Key<'id>> {
        if !handle.belongs_to(domain) {
            return None;
        }
        let key = self.entries.source.resolve(handle.index() as usize)?;
        if !self
            .entries
            .source
            .metadata_at(key)
            .matches(handle.generation())
        {
            return None;
        }
        self.entries.admit(key)
    }

    pub(in crate::runtime) fn resolve(&self, index: usize) -> Option<Key<'id>> {
        let key = self.entries.source.resolve(index)?;
        self.entries.admit(key)
    }

    pub(in crate::runtime) fn handle<I: Copy>(
        &self,
        domain: id::Domain<I, DOMAIN>,
        key: Key<'id>,
    ) -> id::Handle<I, DOMAIN> {
        domain.handle(
            key.0.active().position(),
            self.entries.source.metadata(key.0).get(),
        )
    }

    pub(in crate::runtime) fn get(&self, key: Key<'id>) -> &registry::Slot<'d, C, DOMAIN, B, T> {
        self.entries.source.get(key.0)
    }

    pub(in crate::runtime) fn access<'loan, const TRACK: bool>(
        &'loan mut self,
        key: Key<'id>,
        brand: brand::Token<'loan>,
    ) -> registry::Access<'loan, 'd, C, DOMAIN, B, T, TRACK> {
        self.entries.access(key, brand)
    }

    pub(in crate::runtime) fn notification<'loan>(
        &'loan mut self,
        key: Key<'id>,
        brand: brand::Token<'loan>,
    ) -> (
        scope::Access<'loan, 'd, DOMAIN, B, false>,
        &'loan mut Option<C>,
        &'loan mut registry::Notification,
        &'loan mut bool,
    ) {
        let slot = self.entries.source.get_mut(key.0);
        (
            scope::Access::new(slot.conn.machine_mut(), brand),
            &mut slot.connection,
            &mut slot.flags.notification,
            &mut slot.flags.stream_first,
        )
    }

    pub(in crate::runtime) fn is_empty_in<const PLANE: usize>(&self) -> bool {
        self.entries.source.is_empty::<PLANE>()
    }

    pub(in crate::runtime) fn len_in<const PLANE: usize>(&self) -> usize {
        self.entries.source.len_in::<PLANE>()
    }

    pub(in crate::runtime) fn blocked_flush(&self, bytes: usize) -> usize {
        self.flush.blocked_at(bytes)
    }

    pub(in crate::runtime) fn reset_flush(&mut self) {
        self.flush.blocked = 0;
    }

    pub(in crate::runtime) fn block_flush(&mut self, bytes: usize, blocked: usize) {
        *self.flush = super::Flush { blocked, bytes };
    }

    pub(in crate::runtime) fn front<const PLANE: usize>(&self) -> Option<Key<'id>> {
        self.entries.source.front::<PLANE>().map(Key)
    }

    pub(in crate::runtime) fn iter<const PLANE: usize>(
        &self,
    ) -> impl Iterator<Item = (Key<'id>, &registry::Slot<'d, C, DOMAIN, B, T>)> {
        self.entries
            .source
            .iter::<PLANE>()
            .map(|(key, slot)| (Key(key), slot))
    }

    pub(in crate::runtime) fn entry(&mut self, key: Key<'id>) -> Entry<'_, 'd, C, DOMAIN, B, T> {
        Entry {
            inner: self.entries.source.entry(key.0),
        }
    }

    pub(in crate::runtime) fn pop_front<const PLANE: usize>(&mut self) -> Option<Key<'id>> {
        let (key, front) = self.entries.source.front_entry::<PLANE>()?;
        front.pop();
        if PLANE == mux::FLUSH_QUEUE {
            self.flush.blocked = 0;
        }
        Some(Key(key))
    }

    pub(in crate::runtime) fn refresh(
        &mut self,
        key: Key<'id>,
        now: time::Instant,
        update: conn::DeadlineMode,
        retry: Option<time::Instant>,
    ) {
        self.entries.refresh(key, now, update, retry);
    }

    pub(in crate::runtime) fn resets(
        &mut self,
    ) -> (
        &mut Entries<'storage, 'id, 'd, C, DOMAIN, B, T>,
        &Tokens<'storage, 'id>,
        &reset::Reset,
    ) {
        (&mut self.entries, &self.resets, self.tokens)
    }

    pub(in crate::runtime) fn routing<'loan>(
        &'loan mut self,
        brand: brand::Token<'loan>,
        key: Key<'id>,
        apply: impl FnOnce(registry::Access<'_, 'd, C, DOMAIN, B, T, false>, Group<'_>, &reset::Reset),
    ) -> Option<Drain<'loan, 'storage, 'id, 'd, C, DOMAIN, B, T>> {
        let slot = self.entries.source.get_mut(key.0);
        let group = self.resets.group(key.0.active());
        apply(slot.access(brand.reborrow()), group, self.tokens);
        let drain = slot
            .access::<false>(brand.reborrow())
            .conn
            .routing()
            .drain()?;
        Some(Drain {
            scope: self,
            key,
            drain,
            brand,
        })
    }

    pub(in crate::runtime) fn close<I: id::Temporal, H>(
        mut self,
        key: Key<'id>,
        domain: id::Domain<I, DOMAIN>,
        mut sink: pin::Pin<&mut H>,
        scope: brand::Token<'_>,
        now: time::Instant,
    ) where
        H: handler::Handler<'d, DOMAIN, B, I, Connection = C>,
    {
        self.reset_flush();
        let handle = self.handle(domain, key);
        node::detach(&mut self, key);
        let Self {
            entries, resets, ..
        } = self;
        let Entries { source, counts } = entries;
        let (timer, mut entry) = source.into_select(key.0, resets);
        if let indexed::Entry::Occupied(timer) = timer {
            timer.retire();
        }
        entry.unlink::<{ mux::NOTIFY_QUEUE }>();
        entry.unlink::<{ mux::FLUSH_QUEUE }>();
        entry.unlink::<{ mux::REAP_QUEUE }>();
        entry.unlink::<{ mux::APPLICATION_QUEUE }>();
        entry.unlink::<{ mux::STREAM_QUEUE }>();
        entry.unlink::<{ mux::DATAGRAM_QUEUE }>();
        if entry.get().flags.notification == registry::Notification::Retained {
            // The terminal entry owns the matching contribution from refresh.
            counts.retained -= 1;
        }
        counts.active -= 1;
        let (app, _tls) = {
            let slot = entry.get_mut();
            let mut app = slot.connection.take();
            if let Some(app) = app.as_mut() {
                closing::cancel(
                    sink.as_mut(),
                    scope::Access::new(slot.conn.machine_mut(), scope.reborrow()),
                    app,
                    handle,
                );
            }
            (app, slot.tls.take())
        };
        let entry = entry.clear();
        if let Some(app) = app {
            Target::<<H::Events as Dispatch<'d, H, DOMAIN, B, I>>::Close, H>::close(
                close::Event::new((
                    sink.as_mut(),
                    handler::Close::new(scope.reborrow(), now),
                    app,
                    handle,
                )),
            );
        }
        Set::recycle(entry);
    }
}

/// Shared scope operations never mutate routing topology or expose its storage.
unsafe impl<'d, C, const DOMAIN: u8, B: stream::Recv, T> depot::raw::TagStore
    for Scope<'_, '_, 'd, C, DOMAIN, B, T>
{
    type Head = links::List;
    type Heads = [links::List];
    fn heads(&self) -> &Self::Heads {
        self.cids.heads()
    }
    fn is_node(&self, word: u32) -> bool {
        (word as usize) < mux::MAX_CONNECTIONS * 16
    }
    unsafe fn hook(&self, index: links::Index) -> &tagged::Hook {
        unsafe { depot::raw::Project::<_, links::Chain>::project(self, index) }.hook()
    }
}

/// A published initialized child retains its installed parent in the same active prefix.
unsafe impl<'loan, 'storage, 'id, 'd, C, const DOMAIN: u8, B: stream::Recv, T>
    depot::raw::Project<links::Index, links::Chain>
    for &'loan Scope<'storage, 'id, 'd, C, DOMAIN, B, T>
{
    type Output = &'loan Assigned;
    unsafe fn project(self, index: links::Index) -> Self::Output {
        unsafe { routes::assigned(&self.entries.source, index) }
    }
}

/// The CID loans and count come from the same frozen Scope's Available entry.
unsafe fn admit_address<'scope, 'd, A, C, const DOMAIN: u8, B, S>(
    scope: brand::Token<'scope>,
    slots: &registry::Live<'_, '_, 'd, C, DOMAIN, B, A::Session>,
    table: &registry::Table,
    active: usize,
    binding: &mut router::Binding<'d, A, DOMAIN>,
    outgoing: &mut output::Storage,
    retry: Option<&retry::Key>,
    cfg: &conn::life::options::Options,
    from: Peer,
    epoch: epoch::Sample<S>,
    dcid: packet::cid::Ref<'_>,
    scid: packet::cid::Ref<'_>,
    token: &[u8],
    datagram_len: usize,
) -> Result<
    Option<(
        brand::Branded<'scope, router::AddressProof>,
        Option<epoch::Observed<'scope>>,
    )>,
    errors::Receive,
>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
    S: civil::Source,
{
    let admitted = 'gate: {
        let Some(secret) = cfg.security.retry_token_secret.as_ref() else {
            if !token.is_empty() && token.len() != secrets::Address::WIRE_LEN {
                return Ok(None);
            }
            if !cfg.security.require_address_validation {
                break 'gate (
                    brand::Branded::new(scope, router::AddressProof::Unvalidated),
                    None,
                );
            }
            return Ok(None);
        };
        let seen = epoch.observe(scope).map_err(errors::Receive::Civil)?;
        if let Some(odcid) = secret.validate(&from, token, dcid, &seen) {
            break 'gate (
                brand::Branded::new(scope, router::AddressProof::Retry { odcid }),
                Some(seen),
            );
        }
        if secrets::Address(&secret.0).is_valid(&from, token, &seen) {
            break 'gate (
                brand::Branded::new(scope, router::AddressProof::NewToken),
                Some(seen),
            );
        }
        if !token.is_empty() && token.len() != secrets::Address::WIRE_LEN {
            return Ok(None);
        }
        let Some(key) = retry else {
            break 'gate (
                brand::Branded::new(scope, router::AddressProof::Unvalidated),
                Some(seen),
            );
        };
        let expiry = seen
            .expire(secrets::RETRY_TOKEN_TTL)
            .map_err(errors::Receive::Expiry)?;
        let Some(new_scid) = (unsafe {
            routes::next(
                slots,
                table,
                active,
                &binding.route,
                &mut binding.issuer,
                Some(dcid.into_slice()),
            )
        })
        .map(|route| route.value()) else {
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
        if len > limit || wire_len > outgoing.bytes_capacity || wire_len > outer_amp {
            return Ok(None);
        }
        let prefix = 1 + dcid.len();
        let required = prefix + wire_len;
        let Some(mut slot) = outgoing.reserve(1, wire_len) else {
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
        slot.commit(output::Flight::suffix(from, storage));
        return Ok(None);
    };
    Ok(Some(admitted))
}
