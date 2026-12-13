use crate::conn::wire::path::local::routes::{
    Notification, Slot, Table,
    sealed::{GROUPS, Row, Timers, Tokens},
};
use crate::{
    conn::{
        self, id,
        wire::path::local::{self, Ordinal},
    },
    runtime::mux::{self, auth, router},
    stream,
    wire::packet::cid,
};
use dope::runtime::random;
use o3::depot::{
    capacity,
    heap::keyed,
    queue::{indexed::fifo, links},
};
use router::routing::issuer::Source as _;
use std::{mem, time};

const CID_HASH_LANE: u64 = u64::from_be_bytes(*b"cidhash\0");
type Entries<T> = fifo::Issued<T, { mux::FREE_QUEUE }, { mux::QUEUE_PLANES }, GROUPS>;
type Popped<'a, 'd, I, C, const DOMAIN: u8, B, T> = (
    links::Index,
    id::Handle<I, DOMAIN>,
    &'a mut Slot<'d, C, DOMAIN, B, T>,
);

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
        if table.registry.entries.front().is_some() {
            Self::Available
        } else if table.registry.retained != 0 {
            Self::Retained
        } else {
            Self::Full
        }
    }
}

pub(crate) struct Registry<'d, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    pub(crate) entries: Entries<Slot<'d, C, DOMAIN, B, A::Session>>,
    pub(crate) cids: random::HashSeed,
    pub(crate) active: u32,
    pub(super) retained: u32,
    pub(super) timers: Timers,
}

impl<'d, A, C, const DOMAIN: u8, B> Registry<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    pub(super) fn try_new(
        slots: capacity::Limit<{ mux::MAX_CONNECTIONS }>,
        binding: &router::Binding<'d, A, DOMAIN>,
    ) -> Result<Self, router::Error> {
        Ok(Self {
            timers: Timers {
                heap: keyed::raw::Table::try_new(slots).map_err(router::Error::Deadlines)?,
            },
            entries: fifo::Issued::try_grouped::<2, _>(slots).map_err(|cause| match cause {
                fifo::GroupError::Rows(error) => router::Error::Entries {
                    capacity: slots,
                    error,
                },
                fifo::GroupError::Heads(error) => router::Error::Cids {
                    capacity: slots,
                    error,
                },
            })?,
            cids: binding.issuer.hash_seed::<{ CID_HASH_LANE }>(),
            active: 0,
            retained: 0,
        })
    }

    pub(crate) fn slot_mut(
        &mut self,
        index: links::Index,
    ) -> &mut Slot<'d, C, DOMAIN, B, A::Session> {
        let Some((_, slot)) = self.entries.get_mut(index) else {
            unreachable!("row")
        };
        slot
    }

    pub(super) fn pop<const PLANE: usize>(
        &mut self,
        domain: id::Domain<A::Identity, DOMAIN>,
    ) -> Option<Popped<'_, 'd, A::Identity, C, DOMAIN, B, A::Session>> {
        const {
            assert!(matches!(
                PLANE,
                mux::NOTIFY_QUEUE | mux::REAP_QUEUE | mux::STREAM_QUEUE | mux::DATAGRAM_QUEUE
            ))
        };
        let head = self.entries.head::<PLANE>()?;
        if matches!(PLANE, mux::STREAM_QUEUE | mux::DATAGRAM_QUEUE)
            && head.get().conn.protocol.egress.lifecycle.state.is_closing()
        {
            return None;
        }
        let (index, epoch, slot) = head.pop();
        Some((index, domain.handle(index.position(), epoch), slot))
    }

    pub(crate) fn deadline(&self) -> Option<time::Instant> {
        self.timers.heap.first().map(|entry| entry.1)
    }

    pub(crate) fn promote(&mut self, now: time::Instant) -> router::Step {
        let Some(head) = self.timers.heap.minimum() else {
            return router::Step::Idle;
        };
        if *head.priority() > now {
            return router::Step::Idle;
        }
        let (index, _) = head.remove();
        let Some(row) = self.entries.resident(index) else {
            unreachable!("timer")
        };
        row.sync::<{ mux::REAP_QUEUE }>(true);
        router::Step::Driven
    }

    pub(super) fn retiring(
        &mut self,
        index: links::Index,
    ) -> Row<'_, Slot<'d, C, DOMAIN, B, A::Session>> {
        let Some(row) = self.entries.resident(index) else {
            unreachable!("row")
        };
        if !row.is_linked::<{ mux::REAP_QUEUE }>() {
            self.timers.update(index, None, conn::DeadlineMode::Exact);
        }
        if row.get().flags.notification == Notification::Retained {
            self.retained -= 1;
        }
        self.active -= 1;
        row
    }

    pub(crate) fn find_cid(
        &self,
        bytes: &[u8],
        hash: u64,
    ) -> Option<(links::Index, u32, Option<local::Key>)> {
        Self::lookup(&self.entries, bytes, hash)
    }

    fn lookup(
        entries: &Entries<Slot<'d, C, DOMAIN, B, A::Session>>,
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

    pub(crate) fn issue(
        entries: &Entries<Slot<'d, C, DOMAIN, B, A::Session>>,
        seed: &random::HashSeed,
        active: u32,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        excluded: Option<&[u8]>,
    ) -> Option<(cid::Id, u64)> {
        const { assert!(mux::MAX_CONNECTIONS <= (usize::MAX - 2) / GROUPS) };
        let limit = active as usize * GROUPS + 1 + usize::from(excluded.is_some());
        for _ in 0..limit {
            let value = binding.issuer.cid(&binding.route)?;
            if excluded.is_some_and(|excluded| value.as_slice() == excluded) {
                continue;
            }
            let hash = seed.hash(value.as_slice());
            if Self::lookup(entries, value.as_slice(), hash).is_none() {
                return Some((value, hash));
            }
        }
        None
    }

    pub(super) fn reconcile(
        row: &mut Row<'_, Slot<'d, C, DOMAIN, B, A::Session>>,
        seed: &random::HashSeed,
        active: u32,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        resets: &mut Tokens,
    ) {
        let index = row.index();
        let path = &mut row.get_mut().conn.protocol.path;
        resets.update(index, &mut path.peer);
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
                state.cids.fill(local::Mask::EMPTY);
            }
        }
        let mut pending = row.get().conn.protocol.path.local.cids.issues;
        while let Some(issued) = pending.pop_first() {
            let Some(secret) = row.get().conn.protocol.path.local.secret.as_ref() else {
                break;
            };
            let Some((value, hash)) = Self::issue(row.entries(), seed, active, binding, None)
            else {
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
}
