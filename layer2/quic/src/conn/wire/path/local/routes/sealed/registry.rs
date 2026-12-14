use crate::conn::wire::path::local::routes::{
    Notification, Slot, Table,
    sealed::{Entries, GROUPS, Row, Timers, Tokens, slot},
};
use crate::{
    conn::{
        self, id,
        output::transmit::permit,
        wire::path::local::{self, Ordinal},
    },
    runtime::mux::{self, auth, handler, router},
    stream::{self, release},
    wire::packet::cid,
};
use dope::runtime::random;
use o3::depot::queue::links;
use router::routing::issuer::Source as _;
use std::{mem, pin, time};

/// Capacity pressure qualified by resident transports that can release it.
pub(crate) enum Admission {
    Available,
    Retained,
    Full,
}

impl<'d, A, C, const DOMAIN: u8, B> From<&Table<'d, A, C, DOMAIN, B>> for Admission
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    fn from(table: &Table<'d, A, C, DOMAIN, B>) -> Self {
        if table.entries.front().is_some() {
            Self::Available
        } else if table.registry.retained != 0 {
            Self::Retained
        } else {
            Self::Full
        }
    }
}

pub(crate) struct Registry {
    pub(crate) cids: random::HashSeed,
    pub(crate) active: u32,
    pub(super) retained: u32,
    pub(super) timers: Timers,
    pub(super) resets: Tokens,
    pub(crate) flush_blocked: usize,
}

impl Registry {
    pub(crate) fn deadline(&self) -> Option<time::Instant> {
        self.timers.heap.first().map(|entry| entry.1)
    }

    pub(crate) fn lookup<'d, C, const DOMAIN: u8, B: stream::Recv, T>(
        entries: &Entries<Slot<'d, C, DOMAIN, B, T>>,
        bytes: &[u8],
        hash: u64,
    ) -> Option<(links::Index, u32, Option<local::Key>)> {
        entries
            .bucket(hash)
            .find_map(|(row, epoch, ordinal, slot)| {
                let path = &slot.conn.protocol.path;
                let Some(index) = Ordinal::new(ordinal.index()) else {
                    return (path.origin.original_dcid.as_slice() == bytes)
                        .then_some((row, epoch, None));
                };
                let cid = index.get(&path.local.cids.slots);
                (cid.assigned.as_ref()?.value.as_slice() == bytes)
                    .then(|| (row, epoch, Some(local::Key::new(index, cid.generation))))
            })
    }

    pub(crate) fn issue<'d, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv>(
        &self,
        entries: &Entries<Slot<'d, C, DOMAIN, B, A::Session>>,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        excluded: Option<&[u8]>,
    ) -> Option<(cid::Id, u64)> {
        const { assert!(mux::MAX_CONNECTIONS <= (usize::MAX - 2) / GROUPS) };
        let limit = self.active as usize * GROUPS + 1 + usize::from(excluded.is_some());
        for _ in 0..limit {
            let value = binding.issuer.cid(&binding.route)?;
            if excluded.is_some_and(|excluded| value.as_slice() == excluded) {
                continue;
            }
            let hash = self.cids.hash(value.as_slice());
            if Self::lookup(entries, value.as_slice(), hash).is_none() {
                return Some((value, hash));
            }
        }
        None
    }

    fn reconcile<'d, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv>(
        &mut self,
        row: &mut Row<'_, Slot<'d, C, DOMAIN, B, A::Session>>,
        binding: &mut router::Binding<'d, A, DOMAIN>,
    ) {
        let index = row.index();
        let path = &mut row.get_mut().conn.protocol.path;
        self.resets.update(index, &mut path.peer);
        if !path.local.removals.is_empty() {
            let mut removed = mem::replace(&mut path.local.removals, local::Mask::EMPTY);
            while let Some(ordinal) = removed.pop_first() {
                row.replace(ordinal.widen(), None);
                let cids = &mut row.get_mut().conn.protocol.path.local.cids;
                let slot = ordinal.get_mut(&mut cids.slots);
                slot.assigned = None;
                match slot.generation.checked_add(1) {
                    Some(next) => slot.generation = next,
                    None => cids.burned.insert(ordinal),
                }
            }
            let state = &mut row.get_mut().conn.protocol.path.local;
            if state.secret.is_some() {
                state.cids.fill(local::Mask::EMPTY, state.cids.usable());
            }
        }
        let mut pending = row.get().conn.protocol.path.local.cids.issues;
        while let Some(issued) = pending.pop_first() {
            let Some(secret) = row.get().conn.protocol.path.local.secret.as_ref() else {
                break;
            };
            let Some((value, hash)) = self.issue(row.entries(), binding, None) else {
                break;
            };
            let token = secret.token_for(value.as_slice());
            let cids = &mut row.get_mut().conn.protocol.path.local.cids;
            issued.get_mut(&mut cids.slots).assigned = Some(local::Assigned {
                value,
                reset_token: token,
            });
            cids.issues = pending;
            row.replace(issued.widen(), Some(hash));
        }
    }

    pub(crate) fn retire<'d, I: id::Temporal, C, const DOMAIN: u8, B: stream::Recv, T, H>(
        &mut self,
        mut row: Row<'_, Slot<'d, C, DOMAIN, B, T>>,
        handle: id::Handle<I, DOMAIN>,
        mut handler: pin::Pin<&mut H>,
        now: time::Instant,
    ) where
        H: handler::Handler<'d, DOMAIN, B, I, Connection = C>,
        for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<I, DOMAIN>>,
    {
        let index = row.index();
        self.flush_blocked = 0;
        self.resets.clear(index);
        if !row.is_linked::<{ mux::REAP_QUEUE }>() {
            self.timers.update(index, None, conn::DeadlineMode::Exact);
        }
        if row.get().flags.notification == Notification::Retained {
            self.retained -= 1;
        }
        self.active -= 1;
        let slot = row.get_mut();
        let app = slot.take_app(handler.as_mut(), handle);
        let _tls = slot.tls.take();
        row.retire();
        if let Some(app) = app {
            slot::close::<B, _, _, DOMAIN>(handler, now, app, handle);
        }
    }

    pub(crate) fn settle<'d, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv>(
        &mut self,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        row: &mut Row<'_, Slot<'d, C, DOMAIN, B, A::Session>>,
        now: time::Instant,
        output: Option<bool>,
    ) {
        let slot = row.get_mut();
        let conn = &mut slot.conn;
        let retry = permit::reconcile(conn, now);
        let state = conn.protocol.egress.lifecycle.state;
        if !state.is_opening() {
            slot.tls = None;
        }
        let dirty = conn.peer.reconcile.take();
        if dirty.is_empty() {
            return;
        }
        let closing = state.is_closing();
        let routing = dirty.contains(conn::Effects::ROUTING);
        let flush = dirty.contains(conn::Effects::OUTPUT);
        let app = if closing { Some(false) } else { dirty.ready() };
        let input = if app.is_some() || dirty.contains(conn::Effects::NOTIFY) {
            Some((
                !conn.streams.events.is_empty(),
                !conn.receive.datagrams.is_empty(),
            ))
        } else {
            None
        };
        if routing && let Some(active) = conn.protocol.path.ingress().peer() {
            slot.peer_addr = active;
        }
        let notify = if dirty.contains(conn::Effects::NOTIFY) {
            Some(if closing {
                slot.connection.is_some()
            } else {
                input.is_some_and(|(stream, datagram)| stream || datagram)
                    || (state.is_ready() && slot.flags.notification != Notification::Ready)
            })
        } else {
            None
        };
        let output = if output.is_none()
            && !closing
            && flush
            && routing
            && conn.protocol.path.local.is_dirty()
        {
            Some(permit::deadline(conn, now).is_some_and(|due| due <= now))
        } else {
            output
        };
        if flush || routing {
            self.flush_blocked = 0;
        }
        if routing {
            self.reconcile(row, binding);
        }
        if let Some(value) = notify {
            row.sync::<{ mux::NOTIFY_QUEUE }>(value);
        }
        if let Some(value) = app {
            row.sync::<{ mux::APPLICATION_QUEUE }>(value);
        }
        if let Some((stream, datagram)) = input {
            let ready = row.is_linked::<{ mux::APPLICATION_QUEUE }>();
            row.sync::<{ mux::STREAM_QUEUE }>(ready && stream);
            row.sync::<{ mux::DATAGRAM_QUEUE }>(ready && datagram);
        }
        let update = dirty.deadline();
        if flush || update.is_some() {
            let closed = state.is_closed();
            let queued = if closed {
                Some(false)
            } else if flush {
                output
            } else {
                Some(row.is_linked::<{ mux::FLUSH_QUEUE }>())
            };
            let due = match queued {
                Some(true) => None,
                Some(false) if closed || update.is_none() => None,
                _ => permit::deadline(&row.get().conn, now),
            };
            let ready = queued.unwrap_or_else(|| due.is_some_and(|at| at <= now));
            if flush {
                row.sync::<{ mux::FLUSH_QUEUE }>(ready);
            }
            if let Some(mode) = update {
                let egress = permit::earliest(if ready { None } else { due }, retry);
                self.timers
                    .refresh(row, &mut self.retained, now, mode, egress);
            }
        }
        if dirty.contains(conn::Effects::EARLY_DATA_REJECTED) && !closing {
            row.get_mut()
                .conn
                .peer
                .reconcile
                .insert(conn::Effects::EARLY_DATA_REJECTED | conn::Effects::NOTIFY);
            row.sync::<{ mux::NOTIFY_QUEUE }>(true);
        }
    }
}
