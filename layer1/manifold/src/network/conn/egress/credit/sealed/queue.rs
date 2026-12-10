use std::{cell, marker::PhantomData, mem, num::NonZero, task::Poll};

use dope_core::driver::{
    self,
    schedule::ready::{Retained, Stale, Target},
};
use dope_net::link::egress::{self, create, lane::Capacity};
use o3::{alloc, base::cell::region};

use crate::network::conn::egress::credit::{
    Account, Amount, Lane, Pool, Queued, demand::Demand, tree,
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
            let selected = if oldest.fits(&nodes, shared) {
                oldest
            } else {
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
                let Some(selected) = self.tree.eligible(&nodes, shared) else {
                    break 'eligible false;
                };
                *count += 1;
                selected
            };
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

pub struct Charged<'d>(PhantomData<fn(&'d ()) -> &'d ()>);

pub struct Ready<'d> {
    pub(in crate::network::conn::egress::credit) owner: driver::Reference<'d>,
    pub(in crate::network::conn::egress::credit) wait:
        region::Value<region::Identity<'d>, Queue<'d>>,
    pub(in crate::network::conn::egress::credit) pending: cell::Cell<bool>,
}

impl<'d> Ready<'d> {
    pub(in crate::network::conn::egress::credit) fn try_new(
        token: &region::Token<region::Identity<'d>>,
        owner: driver::Reference<'d>,
        lanes: Capacity,
    ) -> Result<Self, create::Error> {
        Ok(Self {
            owner,
            wait: token.bind(Queue::try_new(lanes)?),
            pending: cell::Cell::new(false),
        })
    }

    pub(crate) fn poll(
        token: &mut region::Token<region::Identity<'d>>,
        lane: Lane<'_, 'd, Self>,
        amount: Queued,
        target: Target<'d>,
    ) -> Poll<Result<Charged<'d>, egress::Tickets>> {
        let index = tree::Index::from(lane);
        let mode = &lane.pool.mode;
        let queue = token.borrow_mut(&mode.wait);
        let (records, mut nodes) = Queue::planes(&mut queue.memory);
        // SAFETY: the admitted lane selects its own initialized record.
        let record = unsafe { records.get_unchecked_mut(index.offset()) };
        let request = Request {
            key: target.key(),
            amount,
        };
        let account = lane.account();
        let refund = match record.state(index) {
            State::Idle => false,
            State::Waiting(waiting, held) => {
                if *held == request {
                    return Poll::Pending;
                }
                *held = request;
                queue
                    .tree
                    .refresh(&mut nodes, waiting, Demand::queued(account, amount));
                mode.pending.set(true);
                return Poll::Pending;
            }
            State::Granted(grant) if *grant.request == request => {
                *grant.kind = Kind::Idle;
                return Poll::Ready(Ok(Charged(PhantomData)));
            }
            State::Granted(grant) => {
                grant.refund(account);
                true
            }
        };
        let demand = Demand::queued(account, amount);
        if demand == Demand::ZERO || (queue.tree.is_empty() && lane.is_covered(demand)) {
            // SAFETY: zero demand is protected; otherwise all shared demand is available.
            unsafe { account.acquire(amount.amount()) };
            if refund {
                mode.pending.set(queue.has_waiting());
            }
            return Poll::Ready(Ok(Charged(PhantomData)));
        }
        if queue.tree.is_empty() {
            queue.ticket = tree::Ticket::FIRST;
        }
        mode.pending.set(true);
        let ticket = queue.ticket.issue()?;
        record.request.write(request);
        record.bypasses.write(0);
        record.kind = Kind::Waiting;
        queue.tree.insert(&mut nodes, index, demand, ticket);
        Poll::Pending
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
