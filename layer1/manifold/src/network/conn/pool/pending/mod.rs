use crate::network::conn::egress::storage::Storage;
use crate::network::conn::pool;
use crate::network::conn::pool::recv::{self, input, storage::tail};
use crate::network::conn::{egress::reserve::demand, slot::types};
use crate::network::wire;
use crate::network::wire::receive::{Policy, reserve};
use dope_core::driver::{
    retained::flight,
    route::{
        Identity, KeyTag,
        table::{self, conn, entries::vacant},
    },
    schedule::maint,
};
use dope_net::link::egress::data;
use node::{Next, Node, State};
use o3::{
    alloc,
    depot::{self, arena::slab, index::Initialized, queue::indexed::fifo::store},
};
use std::{
    cell,
    mem::{self, ManuallyDrop},
};

mod node;

pub(crate) struct Queue<'d, ID: Identity> {
    nodes: store::Store<(), Node<'d, ID>, 1, ()>,
    topology: cell::Cell<Topology<'d, ID>>,
    status: cell::Cell<Status>,
    claimed: cell::Cell<Lock<'d, ID>>,
    capacity_claim: cell::Cell<Lock<'d, ID>>,
}

struct Detached<'a, 'd, ID: Identity> {
    index: pool::Physical<'d, ID>,
    node: &'a Node<'d, ID>,
}

#[derive(Clone, Copy)]
struct Chain<'d, ID: Identity> {
    head: pool::Physical<'d, ID>,
    tail: pool::Physical<'d, ID>,
}

#[derive(Clone, Copy)]
enum Topology<'d, ID: Identity> {
    Empty,
    Occupied(Chain<'d, ID>),
}

#[derive(Clone, Copy)]
enum Lock<'d, ID: Identity> {
    Free,
    Held(pool::Physical<'d, ID>),
}

#[derive(Clone, Copy)]
enum Status {
    Ready,
    Draining,
}

#[derive(Clone, Copy)]
/// Wakes the occupied slot for the duration of its loan.
pub struct Handle<'a, 'd, ID: Identity = KeyTag<0>> {
    queue: &'a Queue<'d, ID>,
    index: pool::Physical<'d, ID>,
}

impl<'d, ID: Identity> Queue<'d, ID> {
    pub(crate) fn reserve<'a, T>(
        &self,
        slab: &'a mut table::Slab<T, ID>,
        capacity: conn::Capacity,
    ) -> Result<vacant::Entry<'a, T, ID>, slab::Vacancy> {
        let excluded = match self.claimed.get() {
            Lock::Free => None,
            Lock::Held(head) => {
                let slot = head.lane();
                if table::Capacity::from(capacity).contains(slot) {
                    let physical = unsafe { depot::raw::Proof::new((&*slab, slot)) };
                    table::Slab::current(physical).is_none().then_some(slot)
                } else {
                    None
                }
            }
        };
        let grant = match excluded {
            Some(slot) => slab.access().try_except(capacity, slot),
            None => slab.access().try_head(capacity),
        }?;
        Ok(grant.reserve())
    }

    pub(crate) fn try_new(capacity: conn::Capacity) -> Result<Self, alloc::Error> {
        Ok(Self {
            nodes: store::Store::try_new(capacity.entries().get())?,
            topology: cell::Cell::new(Topology::Empty),
            status: cell::Cell::new(Status::Ready),
            claimed: cell::Cell::new(Lock::Free),
            capacity_claim: cell::Cell::new(Lock::Free),
        })
    }

    pub(crate) fn bound(&self, key: pool::Key<'d, ID>) -> Handle<'_, 'd, ID> {
        Handle {
            queue: self,
            index: pool::Physical::bind(key),
        }
    }

    pub(crate) fn retire(&self, key: pool::Key<'d, ID>) {
        let index = pool::Physical::bind(key);
        self.clear_wait(index);
        let node = self.node(index);
        if matches!(node.state.get(), State::Awakened) {
            node.state.set(State::Claimed);
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        matches!(self.topology.get(), Topology::Empty) && matches!(self.status.get(), Status::Ready)
    }

    pub(crate) fn has_waiting(&self) -> bool {
        !self.nodes.queue::<0>().is_empty()
    }

    pub(crate) fn release_send(&self) {
        if matches!(self.capacity_claim.get(), Lock::Held(_)) {
            return;
        }
        let Some((index, node, ())) = self.nodes.queue::<0>().pop_front() else {
            return;
        };
        // SAFETY: this slot belongs to this route and lies within its admitted capacity.
        let index =
            unsafe { <pool::Physical<'d, ID> as depot::raw::Compact>::from_raw(index as u32) };
        self.capacity_claim.set(Lock::Held(index));
        node.capacity.set(true);
        self.wake(index, node);
    }

    fn clear_wait(&self, index: pool::Physical<'d, ID>) {
        let slot = self.slot(index);
        slot.clear::<0>();
        slot.state().capacity.set(false);
        self.end_capacity(index);
    }

    fn end_capacity(&self, index: pool::Physical<'d, ID>) {
        if let Lock::Held(held) = self.capacity_claim.get()
            && held.lane() == index.lane()
        {
            self.capacity_claim.set(Lock::Free);
        }
    }

    fn wake(&self, index: pool::Physical<'d, ID>, node: &Node<'d, ID>) {
        match node.state.get() {
            State::Idle => self.enqueue(Detached { index, node }),
            State::Queued | State::Awakened => {}
            State::Claimed => node.state.set(State::Awakened),
        }
    }

    fn enqueue(&self, detached: Detached<'_, 'd, ID>) {
        let Detached { index, node } = detached;
        node.next.set(Next::End);
        node.state.set(State::Queued);
        let chain = match self.topology.get() {
            Topology::Empty => Chain {
                head: index,
                tail: index,
            },
            Topology::Occupied(Chain { head, tail }) => {
                self.node(tail).next.set(Next::Slot(index));
                Chain { head, tail: index }
            }
        };
        self.topology.set(Topology::Occupied(chain));
    }
    fn node(&self, index: pool::Physical<'d, ID>) -> &Node<'d, ID> {
        self.slot(index).state()
    }

    fn slot(&self, index: pool::Physical<'d, ID>) -> store::Entry<'_, (), Node<'d, ID>, 1, ()> {
        // SAFETY: admission binds every link to this queue's route and capacity.
        unsafe {
            depot::raw::Proof::<_, Initialized<()>>::new((
                &self.nodes,
                index.lane().index().get() as usize,
            ))
        }
        .into()
    }
}

impl<'d, ID: Identity> Handle<'_, 'd, ID> {
    /// Synchronizes this exact generation's shared-send-capacity wait.
    pub fn wait_send(self, waiting: bool) {
        if waiting {
            let slot = self.queue.slot(self.index);
            slot.state().capacity.set(false);
            if slot.get::<0>().is_none() {
                slot.push::<0>(());
            }
        } else {
            self.queue.clear_wait(self.index);
        }
    }

    /// Retains a resource wake until its send attempt runs, including across
    /// an unrelated receive barrier. Ordinary pending work does not imply it.
    pub fn has_capacity(self) -> bool {
        self.queue.node(self.index).capacity.get()
    }

    pub fn wake(self) {
        self.queue.wake(self.index, self.queue.node(self.index));
    }
}

const _: () = {
    assert!(mem::size_of::<Queue<'static, KeyTag<0>>>() == 6 * mem::size_of::<u64>());
    assert!(mem::size_of::<Handle<'static, 'static, KeyTag<0>>>() == 2 * mem::size_of::<usize>());
};

pub(crate) struct Round<'a, 'w, 'd: 'w, ID, W, S, M, C = ()>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    queue: &'a Queue<'d, ID>,
    topology: Topology<'d, ID>,
    slab: &'a mut pool::Resident<'w, 'd, ID, W, S, M, C>,
    keys: pool::Keyspace<'d, ID>,
}

impl<'a, 'w, 'd: 'w, ID, W, S, M, C> Round<'a, 'w, 'd, ID, W, S, M, C>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    pub(crate) fn new<B, K, const IOV: usize, D, O>(
        pool: &'a mut pool::Connections<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C>,
    ) -> Option<(
        Self,
        &'a flight::raw::Slots<'d, ID>,
        &'a mut Storage<'d, ID, B, K, IOV, D, O>,
        &'a mut W::Runtime<'w, 'd, ID>,
        &'a Queue<'d, ID>,
    )>
    where
        B: data::raw::Payload<'d>,
        K: Copy,
        D: demand::Mode,
    {
        if matches!(pool.pending.status.get(), Status::Draining) {
            return None;
        }
        if pool.pending.has_waiting() && W::has_capacity(&pool.runtime) {
            pool.pending.release_send();
        }
        let topology @ Topology::Occupied(_) = pool.pending.topology.get() else {
            return None;
        };
        pool.pending.status.set(Status::Draining);
        pool.pending.topology.set(Topology::Empty);
        Some((
            Round {
                queue: &pool.pending,
                topology,
                slab: &mut pool.slab,
                keys: *pool.keys,
            },
            &pool.flights,
            &mut pool.egress,
            &mut pool.runtime,
            &pool.pending,
        ))
    }
    fn finish_claim(&mut self) {
        let Lock::Held(index) = self.queue.claimed.replace(Lock::Free) else {
            return;
        };
        self.queue.end_capacity(index);
        let node = self.queue.node(index);
        if matches!(node.state.replace(State::Idle), State::Awakened) {
            self.queue.enqueue(Detached { index, node });
        }
    }

    pub(crate) fn next(
        &mut self,
        work: maint::Work<'_, 'd>,
    ) -> Option<(
        tail::Slot<
            '_,
            ManuallyDrop<types::Entry<'w, 'd, ID, W, S>>,
            ID,
            <<M as input::Mode<W>>::Kind as input::Kind<W>>::Tail<'w, 'd>,
        >,
        recv::Borrow<
            '_,
            'd,
            ID,
            <<<W as wire::Spec>::Receive as Policy<W>>::Reserve as reserve::Kind<W>>::Store<
                <M as input::Mode<W>>::Storage,
            >,
            C,
        >,
    )> {
        self.finish_claim();
        let key = loop {
            let Topology::Occupied(Chain { head, tail }) = self.topology else {
                return None;
            };
            let permit = work.permit()?;
            let node = self.queue.node(head);
            self.topology = match node.next.replace(Next::End) {
                Next::End => Topology::Empty,
                Next::Slot(next) => Topology::Occupied(Chain { head: next, tail }),
            };
            drop(permit);
            let physical = unsafe { depot::raw::Proof::new((&self.slab.slab, head.lane())) };
            match table::Slab::current(physical) {
                Some(key) => {
                    node.state.set(State::Claimed);
                    self.queue.claimed.set(Lock::Held(head));
                    break key;
                }
                None => node.state.set(State::Idle),
            }
        };
        let tail::Table {
            slab,
            tail,
            storage,
        } = &mut *self.slab;
        // SAFETY: the unchanged exclusively borrowed slab supplied this initialized key.
        let entry = table::Slab::occupied(unsafe { depot::raw::Proof::new((slab, key.slot())) });
        let recv = unsafe { depot::raw::Proof::new((storage, self.keys.bind_table(key))) }.into();
        Some((tail::Slot { entry, tail }, recv))
    }
}

impl<'w, 'd: 'w, ID, W, S, M, C> Drop for Round<'_, 'w, 'd, ID, W, S, M, C>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    fn drop(&mut self) {
        self.finish_claim();
        if let Topology::Occupied(mut chain) = self.topology {
            if let Topology::Occupied(next) = self.queue.topology.get() {
                self.queue.node(chain.tail).next.set(Next::Slot(next.head));
                chain.tail = next.tail;
            }
            self.queue.topology.set(Topology::Occupied(chain));
        }
        self.queue.status.set(Status::Ready);
    }
}
