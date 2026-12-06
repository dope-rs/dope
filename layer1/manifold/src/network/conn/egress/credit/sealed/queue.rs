use std::{marker::PhantomData, mem, num::NonZero};

use dope_core::driver::schedule::ready::{Retained, Stale};
use dope_net::link::egress::{self, create, lane::Capacity};
use o3::alloc;

use crate::network::conn::egress::credit::{
    Account, Amount, Lane, Pool, Queued, Ready, demand::Demand, tree,
};

#[derive(Clone, Copy, Eq, PartialEq)]
struct Request<'d> {
    key: Retained<'d>,
    amount: Queued,
}

enum Kind {
    Idle,
    Waiting,
    Granted,
}

struct Record<'d> {
    request: mem::MaybeUninit<Request<'d>>,
    bypasses: mem::MaybeUninit<u32>,
    kind: Kind,
}

enum State<'a, 'd> {
    Idle,
    Waiting(tree::Waiting, &'a mut Request<'d>),
    Granted(Grant<'a, 'd>),
}

struct Grant<'a, 'd> {
    kind: &'a mut Kind,
    request: &'a Request<'d>,
}

impl<'d> Grant<'_, 'd> {
    fn refund(self, account: Account<'_, 'd>) {
        *self.kind = Kind::Idle;
        // SAFETY: this grant was charged to this lane before its state was published.
        unsafe { account.release(self.request.amount.amount()) };
    }
}

impl<'d> Record<'d> {
    const fn idle() -> Self {
        Self {
            request: mem::MaybeUninit::uninit(),
            bypasses: mem::MaybeUninit::uninit(),
            kind: Kind::Idle,
        }
    }

    fn state(&mut self, index: tree::Index) -> State<'_, 'd> {
        match self.kind {
            Kind::Idle => State::Idle,
            // SAFETY: insertion initializes the request. Granting it leaves that request in place.
            Kind::Waiting => unsafe {
                State::Waiting(tree::Waiting::linked(index), self.request.assume_init_mut())
            },
            Kind::Granted => State::Granted(Grant {
                kind: &mut self.kind,
                request: unsafe { self.request.assume_init_ref() },
            }),
        }
    }
}

pub(in crate::network::conn::egress::credit) enum Resume {
    Waiting,
    Queued,
    Granted,
}

#[repr(transparent)]
struct Bound<'d> {
    len: NonZero<u32>,
    lifetime: PhantomData<Retained<'d>>,
}

impl Bound<'_> {
    fn try_new(lanes: Capacity) -> Result<Self, create::WaitLayout> {
        let stride = mem::size_of::<Record<'_>>() + mem::size_of::<tree::Node>();
        let Some(size) = stride.checked_mul(lanes.count().get()) else {
            return Err(create::WaitLayout::Product { lanes, stride });
        };
        let maximum = isize::MAX as usize;
        if size > maximum {
            return Err(create::WaitLayout::Limit {
                lanes,
                size,
                maximum,
            });
        }
        Ok(Self {
            len: lanes.position(),
            lifetime: PhantomData,
        })
    }
}

// SAFETY: the admitted equal-length planes are disjoint and require no inter-plane padding.
unsafe impl<'d> alloc::raw::Shape for Bound<'d> {
    type Root = Record<'d>;
    type Tail = mem::MaybeUninit<tree::Node>;
    type Extra = ();
    type Last = ();

    fn len(&self) -> usize {
        self.len.get() as usize
    }
}

pub(in crate::network::conn::egress::credit) struct Queue<'d> {
    memory: alloc::raw::Block<Bound<'d>, (), (), Record<'d>>,
    tree: tree::State,
    ticket: tree::Ticket,
}

impl<'d> Queue<'d> {
    fn planes<'a>(
        memory: &'a mut alloc::raw::Block<Bound<'d>, (), (), Record<'d>>,
    ) -> (&'a mut [Record<'d>], tree::Nodes<'a>) {
        let (_, records, nodes) = memory.parts_mut();
        // SAFETY: this private block owns the equally sized planes indexed by its queue's tree.
        (records, unsafe { tree::Nodes::new(nodes) })
    }

    pub(in crate::network::conn::egress::credit) fn try_new(
        lanes: Capacity,
    ) -> Result<Self, create::Error> {
        let bound = Bound::try_new(lanes).map_err(create::Error::Wait)?;
        let mut memory = alloc::raw::Uninit::try_new(bound)
            .map_err(alloc::Error::from)
            .map_err(create::Error::Allocation)?;
        for row in memory.planes_mut().0 {
            row.write(Record::idle());
        }
        // SAFETY: all records are initialized; unwritten tree slots have type MaybeUninit<Node>.
        let memory = unsafe { memory.finish((), ()) };
        Ok(Self {
            memory,
            tree: tree::State::new(),
            ticket: tree::Ticket::FIRST,
        })
    }

    pub(in crate::network::conn::egress::credit) fn is_busy(
        &self,
        lane: Lane<'_, 'd, Ready<'d>>,
    ) -> bool {
        let index = tree::Index::from(lane);
        // SAFETY: the wait table was allocated from the credit pool's admitted lane count.
        !matches!(
            unsafe { &self.memory.as_ref().get_unchecked(index.offset()).kind },
            Kind::Idle
        )
    }

    pub(in crate::network::conn::egress::credit) fn has_waiting(&self) -> bool {
        !self.tree.is_empty()
    }

    pub(in crate::network::conn::egress::credit) fn refresh(
        &mut self,
        lane: Lane<'_, 'd, Ready<'d>>,
        account: Account<'_, 'd>,
    ) {
        let index = tree::Index::from(lane);
        let (records, mut nodes) = Self::planes(&mut self.memory);
        // SAFETY: the lane was bound to this same fixed-capacity pool.
        let record = unsafe { records.get_unchecked_mut(index.offset()) };
        if let State::Waiting(waiting, request) = record.state(index) {
            let demand = Demand::queued(account, request.amount);
            self.tree.refresh(&mut nodes, waiting, demand);
        }
    }

    pub(in crate::network::conn::egress::credit) fn resume(
        &mut self,
        lane: Lane<'_, 'd, Ready<'d>>,
        key: Retained<'d>,
        amount: Queued,
    ) -> Result<Resume, egress::Tickets> {
        let index = tree::Index::from(lane);
        let (records, mut nodes) = Self::planes(&mut self.memory);
        // SAFETY: the admitted lane selects its own initialized record.
        let record = unsafe { records.get_unchecked_mut(index.offset()) };
        let request = Request { key, amount };
        match record.state(index) {
            State::Idle => {}
            State::Waiting(waiting, held) => {
                if *held == request {
                    return Ok(Resume::Waiting);
                }
                *held = request;
                self.tree
                    .refresh(&mut nodes, waiting, Demand::queued(lane.account(), amount));
                return Ok(Resume::Queued);
            }
            State::Granted(grant) if *grant.request == request => {
                *grant.kind = Kind::Idle;
                return Ok(Resume::Granted);
            }
            State::Granted(grant) => grant.refund(lane.account()),
        }
        let account = lane.account();
        let demand = Demand::queued(account, amount);
        if demand == Demand::ZERO || (self.tree.is_empty() && lane.is_covered(demand)) {
            // SAFETY: zero demand is protected; otherwise all shared demand is available.
            unsafe { account.acquire(amount.amount()) };
            return Ok(Resume::Granted);
        }
        if self.tree.is_empty() {
            self.ticket = tree::Ticket::FIRST;
        }
        let ticket = self.ticket.issue()?;
        record.request.write(request);
        record.bypasses.write(0);
        record.kind = Kind::Waiting;
        self.tree.insert(&mut nodes, index, demand, ticket);
        Ok(Resume::Queued)
    }

    pub(in crate::network::conn::egress::credit) fn cancel(
        &mut self,
        lane: Lane<'_, 'd, Ready<'d>>,
    ) {
        let index = tree::Index::from(lane);
        let (records, mut nodes) = Self::planes(&mut self.memory);
        // SAFETY: the admitted lane selects its own initialized record.
        let record = unsafe { records.get_unchecked_mut(index.offset()) };
        match record.state(index) {
            State::Idle => return,
            State::Waiting(waiting, _) => {
                record.kind = Kind::Idle;
                self.tree.remove(&mut nodes, waiting);
            }
            State::Granted(grant) => grant.refund(lane.account()),
        }
        lane.pool.mode.pending.set(self.has_waiting());
    }

    pub(in crate::network::conn::egress::credit) fn activate(
        &mut self,
        pool: &Pool<'d, Ready<'d>>,
    ) {
        let (records, mut nodes) = Self::planes(&mut self.memory);
        let pending = 'eligible: {
            let Some(oldest) = self.tree.oldest(&nodes) else {
                break 'eligible false;
            };
            let shared = Amount::from_raw(pool.store.shared.get());
            let Some(selected) = self.tree.eligible(&nodes, shared) else {
                break 'eligible false;
            };
            if selected != oldest {
                // SAFETY: a tree candidate is waiting in this table with an initialized bypass counter.
                let count = unsafe {
                    records
                        .get_unchecked_mut(oldest.offset())
                        .bypasses
                        .assume_init_mut()
                };
                if *count >= pool.store.count.position().get() - 1 {
                    break 'eligible false;
                }
                *count += 1;
            }
            self.tree.remove(&mut nodes, selected);
            // SAFETY: removing this candidate changes only tree links; its original request remains.
            let record = unsafe { records.get_unchecked_mut(selected.offset()) };
            let request = unsafe { record.request.assume_init_ref() };
            record.kind = match pool.mode.owner.ready().try_activate(request.key) {
                Ok(()) => {
                    let lane = Lane {
                        pool,
                        index: selected.lane(),
                    };
                    // SAFETY: this candidate was selected under the same exclusive token and shared credit.
                    unsafe { lane.account().acquire(request.amount.amount()) };
                    Kind::Granted
                }
                Err(Stale) => Kind::Idle,
            };
            self.has_waiting()
        };
        pool.mode.pending.set(pending);
    }
}

const _: () = {
    let row = mem::size_of::<Record<'_>>();
    let stride = row + mem::size_of::<tree::Node>();
    assert!(row == 3 * mem::size_of::<u64>());
    assert!(row.is_multiple_of(mem::align_of::<tree::Node>()));
    assert!(stride.is_multiple_of(mem::align_of::<Record<'_>>()));
    assert!(stride.is_multiple_of(mem::align_of::<tree::Node>()));
    assert!(mem::size_of::<Queue<'_>>() == 5 * mem::size_of::<usize>());
};
