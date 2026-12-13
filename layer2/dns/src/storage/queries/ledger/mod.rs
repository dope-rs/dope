use std::{mem, net, time};

use o3::{
    alloc::Global,
    base::Either,
    depot::index::set,
    mem::{Lease, Return, lease::Open},
};

use crate::{
    config,
    lookup::error,
    storage,
    storage::queries::{Entry, Index, Retirement, index, state, state::poll, stream, tx},
    wire::Id,
};

mod registry;
pub(super) mod sealed;
pub(super) mod slot;
pub(in crate::storage::queries) mod starts;
pub(in crate::storage::queries) mod waiting;

pub(in crate::storage::queries) use registry::Registry;
type Slot<'s, const N: usize> =
    Either<([Entry<'s>; 2], Option<poll::Ready<N>>), state::Query<'s, N>>;

pub(in crate::storage::queries) enum Filter {
    Id(Id),
    Datagram {
        id: Id,
        epoch: tx::Epoch,
        server: net::SocketAddr,
    },
    Live {
        id: Id,
        now: time::Instant,
    },
    Stream(crate::ServerIndex),
}

impl Filter {
    fn matches(self, req: &state::Request<'_>, lease: &tx::Lease<'_>) -> bool {
        match self {
            Self::Id(want) => lease.id() == want,
            Self::Datagram { id, epoch, server } => {
                let tx::Lease::Udp {
                    removed,
                    epoch: issued,
                    ..
                } = lease
                else {
                    return false;
                };
                Id::from_ordinal(removed.index()) == id
                    && *issued == epoch
                    && req.stream().is_none()
                    && req.address() == server
            }
            Self::Live { id: want, now } => lease.id() == want && now < req.deadline,
            Self::Stream(server) => req.stream() == Some(server),
        }
    }
}

pub(in crate::storage) struct Ledger<'s, const LANES: usize, const N: usize> {
    slots: Box<[Slot<'s, N>; LANES]>,
    pub(in crate::storage::queries) reg: Registry<'s>,
}

impl<const LANES: usize, const N: usize> Drop for Ledger<'_, LANES, N> {
    fn drop(&mut self) {
        for slot in &mut *self.slots {
            if let Either::Right(query) = slot {
                slot::retire(query, &mut self.reg);
            }
        }
    }
}

impl<'s, const LANES: usize, const N: usize> Ledger<'s, LANES, N> {
    pub(in crate::storage) fn try_new(store: &'s storage::Store) -> Result<Self, storage::Error> {
        use crate::storage::queries::tx::Table;

        let mut slots = Global.try_vec(LANES).map_err(storage::Error::Allocation)?;
        for lane in 0..LANES {
            slots.push(
                slot::try_new(store, Index::new(lane as u16)).map_err(storage::Error::Entries)?,
            );
        }
        let Ok(slots) = slots.try_into() else {
            unreachable!("lanes")
        };
        Ok(Self {
            slots,
            reg: Registry {
                pending: Pending::new(&store.pending),
                live: stream::Live::new(),
                ids: Table::try_new(&store.ids).map_err(storage::Error::Allocation)?,
                stream_failure: None,
            },
        })
    }

    pub(in crate::storage::queries) fn start_udp(
        &mut self,
        now: time::Instant,
    ) -> Option<starts::Candidate<'_, 's, (), N>> {
        self.start(None, (), now)
    }

    pub(in crate::storage::queries) fn start_tcp(
        &mut self,
        server: crate::ServerIndex,
        id: Id,
        now: time::Instant,
    ) -> Option<starts::Candidate<'_, 's, Id, N>> {
        self.start(Some(server), id, now)
    }

    fn start<T>(
        &mut self,
        server: Option<crate::ServerIndex>,
        link: T,
        now: time::Instant,
    ) -> Option<starts::Candidate<'_, 's, T, N>> {
        Some(starts::Candidate {
            claim: self.reg.pending.take(server)?,
            slots: self.slots.as_mut_slice(),
            live: &mut self.reg.live,
            ids: &mut self.reg.ids,
            now,
            transport: link,
        })
    }

    pub(in crate::storage::queries) fn claim<F: state::Select>(
        &mut self,
        lane: Index,
        filter: Filter,
        step: impl FnOnce(waiting::Waiting<'_, 's>) -> Option<state::Branch<(), F, N>>,
    ) -> Option<&mut Slot<'s, N>> {
        let slot = self.slots.get_mut(usize::from(lane.raw()))?;
        let Either::Right(query) = slot else {
            return None;
        };
        let hard = query.hard_deadline;
        let result = F::row(query).advance(&mut self.reg, |active, grant, ids| {
            let phase = grant.occupied()?;
            if !filter.matches(active.request, phase.get()) {
                return None;
            }
            step(waiting::Waiting {
                active,
                phase,
                ids,
                hard,
            })
        });
        match result {
            state::Progress::Active => None,
            state::Progress::Finished => Some(slot),
        }
    }

    pub(in crate::storage::queries) fn rollback<F: state::Select>(&mut self, lane: Index, id: Id) {
        let _ = self.claim::<F>(lane, Filter::Id(id), |wait| Some(wait.rollback()));
    }

    pub(in crate::storage::queries) fn fail<F: state::Select>(
        &mut self,
        lane: Index,
        filter: Filter,
        retry: state::Retry,
        now: time::Instant,
        cause: error::Kind,
    ) {
        if let Some(slot) =
            self.claim::<F>(lane, filter, |wait| Some(wait.failed(retry, now, cause)))
        {
            slot::complete(slot, now);
        }
    }

    pub(in crate::storage::queries) fn retire<F: state::Select>(
        &mut self,
        lane: Index,
        server: crate::ServerIndex,
        end: Retirement,
        retry: state::Retry,
        now: time::Instant,
    ) {
        let result = self.claim::<F>(lane, Filter::Stream(server), |wait| {
            Some(match end {
                Retirement::Expired if wait.request().deadline <= now => {
                    wait.failed(retry, now, error::Kind::Timeout)
                }
                Retirement::Resume | Retirement::Expired => wait.rollback(),
                Retirement::Fail(error) => wait.failed(retry, now, error),
            })
        });
        if let Some(slot) = result {
            slot::complete(slot, now);
        }
    }

    pub(in crate::storage::queries) fn complete(&mut self, lane: Index, now: time::Instant) {
        if let Some(slot) = self.slots.get_mut(usize::from(lane.raw())) {
            slot::complete(slot, now);
        }
    }
}

pub(in crate::storage::queries) struct Pending<'s> {
    sets: &'s set::State<index::Branch, u16, { config::MAX_SERVERS + 1 }>,
}

impl<'s> Pending<'s> {
    const SERVERS: [set::Id<{ config::MAX_SERVERS + 1 }>; config::MAX_SERVERS] = [
        set::Id::at::<1>(),
        set::Id::at::<2>(),
        set::Id::at::<3>(),
        set::Id::at::<4>(),
    ];

    pub(in crate::storage::queries) const fn new(
        sets: &'s set::State<index::Branch, u16, { config::MAX_SERVERS + 1 }>,
    ) -> Self {
        Self { sets }
    }

    fn take(&mut self, server: Option<crate::ServerIndex>) -> Option<Claim<'_>> {
        let taken = set::Entry::take_front(self.sets, Self::id(server))?;
        Some(Claim {
            taken: Lease::open(Restore(taken), ()),
        })
    }

    pub(in crate::storage::queries) fn has_udp(&self) -> bool {
        !self.sets.is_empty(Self::id(None))
    }

    pub(in crate::storage::queries) fn has_server(&self, server: crate::ServerIndex) -> bool {
        !self.sets.is_empty(Self::id(Some(server)))
    }

    pub(in crate::storage::queries) fn id(
        server: Option<crate::ServerIndex>,
    ) -> set::Id<{ config::MAX_SERVERS + 1 }> {
        match server {
            Some(server) => *server.get(&Self::SERVERS),
            None => set::Id::at::<0>(),
        }
    }
}

#[must_use = "commit the selected request or restore it"]
struct Claim<'a> {
    taken: Lease<Restore<'a>, Open>,
}

struct Restore<'a>(Entry<'a, set::Id<{ config::MAX_SERVERS + 1 }>>);

impl Claim<'_> {
    fn branch(&self) -> index::Branch {
        index::Branch::from_ordinal(self.taken.sink().0.index())
    }

    fn commit(self) {
        let (Restore(_), ()) = self.taken.into_parts();
    }
}

impl Return for Restore<'_> {
    type Item = ();

    fn return_item(self, (): Self::Item) {
        self.0.restore();
    }
}

const _: () = {
    assert!(mem::size_of::<Claim<'static>>() == mem::size_of::<Restore<'static>>());
    assert!(mem::size_of::<Option<Claim<'static>>>() == mem::size_of::<Option<Restore<'static>>>());
};
