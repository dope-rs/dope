use std::{mem, net, ops, time};

use o3::{
    alloc::VecExt as _,
    base::Either,
    depot::{self, index::set},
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
    Stream(index::Server),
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
    slots: Box<[Slot<'s, N>]>,
    pub(in crate::storage::queries) reg: Registry<'s>,
}

impl<const LANES: usize, const N: usize> Drop for Ledger<'_, LANES, N> {
    fn drop(&mut self) {
        for slot in &mut self.slots {
            if let Either::Right(query) = slot {
                slot::retire(query, &mut self.reg);
            }
        }
    }
}

impl<'s, const LANES: usize, const N: usize> Ledger<'s, LANES, N> {
    pub(in crate::storage) fn try_new(store: &'s storage::Store) -> Result<Self, storage::Error> {
        use crate::storage::queries::tx::Table;

        let mut slots = Vec::try_new(LANES).map_err(storage::Error::Allocation)?;
        for lane in 0..LANES {
            slots.push(
                slot::try_new(store, Index::new(lane as u16)).map_err(storage::Error::Entries)?,
            );
        }
        Ok(Self {
            slots: slots.into_boxed_slice(),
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
    ) -> Option<starts::Udp<'_, 's, N>> {
        let Self { slots, reg, .. } = self;
        let Registry {
            pending: wait,
            live,
            ids,
            ..
        } = reg;
        Some(starts::Udp::new(wait.claim_udp()?, slots, live, ids, now))
    }

    pub(in crate::storage::queries) fn start_tcp(
        &mut self,
        server: index::Server,
        id: Id,
        now: time::Instant,
    ) -> Option<starts::Tcp<'_, 's, N>> {
        let Self { slots, reg, .. } = self;
        let Registry {
            pending: wait,
            live,
            ids,
            ..
        } = reg;
        Some(starts::Tcp::new(
            wait.claim_stream(server)?,
            slots,
            live,
            ids,
            now,
            id,
        ))
    }

    pub(in crate::storage::queries) fn claim<'ledger, F: state::Select + 'ledger>(
        &'ledger mut self,
        lane: Index,
        filter: Filter,
    ) -> Option<waiting::Waiting<'ledger, 's, F, N>> {
        let Self { slots, reg, .. } = self;
        let Either::Right(query) = slots.get_mut(usize::from(lane.raw()))? else {
            return None;
        };
        let hard = query.hard_deadline;
        waiting::Waiting::try_new(F::row(query), reg, hard, filter)
    }

    pub(in crate::storage::queries) fn rollback<F: state::Select>(&mut self, lane: Index, id: Id) {
        if let Some(wait) = self.claim::<F>(lane, Filter::Id(id)) {
            wait.rollback();
        }
    }

    pub(in crate::storage::queries) fn fail<F: state::Select>(
        &mut self,
        lane: Index,
        filter: Filter,
        retry: state::Retry,
        now: time::Instant,
        cause: error::Kind,
    ) {
        if let Some(wait) = self.claim::<F>(lane, filter) {
            wait.failed(retry, now, cause);
            self.complete(lane, now);
        }
    }

    pub(in crate::storage::queries) fn retire<F: state::Select>(
        &mut self,
        lane: Index,
        server: index::Server,
        end: Retirement,
        retry: state::Retry,
        now: time::Instant,
    ) {
        let Some(wait) = self.claim::<F>(lane, Filter::Stream(server)) else {
            return;
        };
        match end {
            Retirement::Resume => wait.rollback(),
            Retirement::Expired if wait.deadline() <= now => {
                wait.failed(retry, now, error::Kind::Timeout)
            }
            Retirement::Expired => wait.rollback(),
            Retirement::Fail(error) => wait.failed(retry, now, error),
        }
        self.complete(lane, now);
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

type Taken<'a, 's> = set::Entry<
    &'a mut Pending<'s>,
    index::Branch,
    u16,
    { config::MAX_SERVERS + 1 },
    set::Id<{ config::MAX_SERVERS + 1 }>,
>;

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

    pub(in crate::storage::queries) fn claim_udp(&mut self) -> Option<Claim<'_, 's>> {
        Some(Claim::new(set::Entry::take_front(
            self,
            set::Id::at::<0>(),
        )?))
    }

    pub(in crate::storage::queries) fn claim_stream(
        &mut self,
        server: index::Server,
    ) -> Option<Claim<'_, 's>> {
        Some(Claim::new(set::Entry::take_front(
            self,
            Self::id(Some(server)),
        )?))
    }

    pub(in crate::storage::queries) fn has_udp(&self) -> bool {
        !self.sets.get::<0>().is_empty()
    }

    pub(in crate::storage::queries) fn has_server(&self, server: index::Server) -> bool {
        !self.sets.plane(Self::id(Some(server))).is_empty()
    }

    pub(in crate::storage::queries) fn id(
        server: Option<index::Server>,
    ) -> set::Id<{ config::MAX_SERVERS + 1 }> {
        match server {
            Some(server) => *server.get(&Self::SERVERS),
            None => set::Id::at::<0>(),
        }
    }
}

#[must_use = "commit the selected request or restore it"]
pub(in crate::storage::queries) struct Claim<'a, 's> {
    taken: Lease<Restore<'a, 's>, Open>,
}

struct Restore<'a, 's>(Taken<'a, 's>);

impl<'a, 's> Claim<'a, 's> {
    pub(in crate::storage::queries::ledger) fn new(taken: Taken<'a, 's>) -> Self {
        Self {
            taken: Lease::open(Restore(taken), ()),
        }
    }

    pub(in crate::storage::queries::ledger) fn commit(self) {
        let (Restore(_), ()) = self.taken.into_parts();
    }
}

impl Return for Restore<'_, '_> {
    type Item = ();

    fn return_item(self, (): Self::Item) {
        self.0.restore();
    }
}

impl<'a, 's> ops::Deref for Claim<'a, 's> {
    type Target = Taken<'a, 's>;
    fn deref(&self) -> &Self::Target {
        &self.taken.sink().0
    }
}

const _: () = {
    assert!(
        mem::size_of::<Claim<'static, 'static>>() == mem::size_of::<Restore<'static, 'static>>()
    );
    assert!(
        mem::size_of::<Option<Claim<'static, 'static>>>()
            == mem::size_of::<Option<Restore<'static, 'static>>>()
    );
};

// SAFETY: the exclusive controller retains its original immutable storage loan.
unsafe impl depot::raw::SetSource<index::Branch, u16, { config::MAX_SERVERS + 1 }>
    for &mut Pending<'_>
{
    type Mode = set::Planar;

    fn planes(&self) -> &set::State<index::Branch, u16, { config::MAX_SERVERS + 1 }> {
        self.sets
    }
}
