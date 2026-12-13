use std::{cell, marker, num};

use o3::{depot::queue::links, mem::Lease};

use crate::driver::schedule::{
    app, ready,
    ready::{Resident, Slots, Staged, node, state, state::State},
};

pub mod local;

/// One queued activation with the emitting node generation.
pub struct Wake<'d, I> {
    local: I,
    key: ready::Key<'d>,
}

impl<'d, I: local::Index> Wake<'d, I> {
    pub const fn local(&self) -> I {
        self.local
    }

    pub(super) fn identify(self, node: &ready::NodeKey<'d>) -> Option<ready::Key<'d>> {
        (self.key == node.key()).then_some(self.key)
    }
}

/// Driver-owned stable node-ready topology.
pub struct Endpoint<'d, I: local::Index> {
    owner: Lease<ready::TopologyKey<'d>>,
    local: marker::PhantomData<fn(I) -> I>,
}

impl<'d, I: local::Index> Endpoint<'d, I> {
    pub fn try_new(parent: node::Parent<'d>) -> Result<Self, node::Error> {
        let driver = parent.driver();
        let entries = &driver.ready().arena().entries;
        let key = match entries.pool.try_topology(&entries.slots) {
            Ok(key) => key,
            Err(error) => {
                return Err(node::Error::Capacity {
                    requested: num::NonZero::<usize>::MIN,
                    available: error.available(),
                });
            }
        };
        Ok(Self {
            owner: Lease::new(key, driver),
            local: marker::PhantomData,
        })
    }

    pub fn drain(&self) -> Option<Drain<'_, 'd, I>> {
        let side = self.topology().begin()?;
        Some(Drain {
            endpoint: self,
            side,
        })
    }

    pub fn peek(&self) -> Option<I> {
        Some(local::restore(self, self.topology().peek()?))
    }

    pub fn pop(&self) -> Option<I> {
        self.drain()?.pop().map(|wake| wake.local)
    }

    pub fn is_empty(&self) -> bool {
        self.topology().is_empty()
    }

    pub(in crate::driver::schedule::ready::node) fn key(&self) -> &ready::TopologyKey<'d> {
        self.owner.sink()
    }

    fn topology(&self) -> ready::Root<'_> {
        let arena = self.owner.item().ready().arena();
        ready::Root::get(&arena.entries.slots, self.owner.sink())
    }
}

/// Lazily driver-bound owner of one stable node-ready topology.
pub struct Slot<'d, I: local::Index> {
    endpoint: cell::OnceCell<Endpoint<'d, I>>,
}

impl<I: local::Index> Default for Slot<'_, I> {
    fn default() -> Self {
        Self::new()
    }
}

impl<'d, I: local::Index> Slot<'d, I> {
    pub const fn new() -> Self {
        Self {
            endpoint: cell::OnceCell::new(),
        }
    }

    pub(super) fn try_endpoint(
        &self,
        parent: node::Parent<'d>,
    ) -> Result<&Endpoint<'d, I>, node::Error> {
        match self.endpoint.get() {
            Some(endpoint) => Ok(endpoint),
            None => {
                let endpoint = Endpoint::try_new(parent)?;
                Ok(self.endpoint.get_or_init(|| endpoint))
            }
        }
    }

    pub fn drain(&self) -> Option<Drain<'_, 'd, I>> {
        self.endpoint.get()?.drain()
    }

    pub fn peek(&self) -> Option<I> {
        self.endpoint.get()?.peek()
    }

    pub fn pop(&self) -> Option<I> {
        self.endpoint.get()?.pop()
    }

    pub fn is_empty(&self) -> bool {
        self.endpoint.get().is_none_or(Endpoint::is_empty)
    }
}

const ACTIVE_MASK: u64 = 1 << 32;
const PAUSED_MASK: u64 = ACTIVE_MASK << 1;
const DRAINING_MASK: u64 = PAUSED_MASK << 1;
const CLOSED_MASK: u64 = 1 << 35;

#[derive(Clone, Copy)]
struct Lanes<'a>(Resident<'a, state::Topology>);

struct Queued<'a> {
    node: Resident<'a, state::Node>,
    side: state::Lane,
}

#[derive(Clone, Copy)]
pub(in crate::driver::schedule::ready) struct Root<'a> {
    slots: &'a Slots,
    lanes: Lanes<'a>,
}

impl<'a> Root<'a> {
    pub(in crate::driver::schedule::ready) fn detach(
        slots: &'a Slots,
        node: Resident<'a, state::Node>,
    ) -> Option<ready::ReservedKey<'a>> {
        let (root, lane) = State::load(node).membership();
        let lanes = Root::at(slots, root).lanes;
        if let Some(side) = lane {
            lanes.unlink(slots, side, node.link());
        }
        let root = lanes.0;
        let next = root.flags().wrapping_sub(1);
        root.set_flags(next);
        if next as u32 == 0 && next & CLOSED_MASK != 0 {
            let index = ready::FreeIndex::from_code(root.index);
            let key = ready::TopologyKey::new(index, root.generation());
            Some(root.unroot(key))
        } else {
            None
        }
    }

    fn new(slots: &'a Slots, root: Resident<'a, state::Topology>) -> Self {
        Self {
            slots,
            lanes: Lanes(root),
        }
    }

    pub(in crate::driver::schedule::ready) fn get(
        slots: &'a Slots,
        key: &ready::TopologyKey<'a>,
    ) -> Self {
        let root = slots.resident(key);
        Self::new(slots, root)
    }

    pub(in crate::driver::schedule::ready) fn at(
        slots: &'a Slots,
        index: ready::RootIndex,
    ) -> Self {
        let root = slots.resident(index);
        Self::new(slots, root)
    }

    pub(in crate::driver::schedule::ready) fn attach(
        self,
        staged: Staged<'a>,
    ) -> ready::NodeKey<'a> {
        self.lanes.attach(staged)
    }

    /// Queued nodes retain attachments until unlinking; zero count proves empty lanes.
    /// The shared u32 arena bounds the attachment count.
    pub(in crate::driver::schedule::ready) fn close(
        self,
        key: ready::TopologyKey<'a>,
    ) -> Option<ready::ReservedKey<'a>> {
        if self.lanes.0.flags() as u32 == 0 {
            Some(self.lanes.0.unroot(key))
        } else {
            self.lanes.close();
            None
        }
    }

    pub(in crate::driver::schedule::ready) fn activate(
        slots: &'a Slots,
        node: Resident<'a, state::Node>,
    ) -> Option<ready::Stored> {
        let vacant = State::load(node).vacant()?;
        let record = vacant.record();
        let root = Self::at(slots, record.topology());
        let side = Lanes::active(root.lanes.0.flags());
        let index = ready::NodeIndex::from_code(node.index);
        let mut links = root.lanes.0.links(side);
        vacant.queue(side);
        node.set_link(ready::Link {
            next: None,
            prev: links.prev,
        });
        if let Some(prev) = links.prev {
            let tail = root.slots.resident(prev);
            let mut link = tail.link();
            link.next = Some(index);
            tail.set_link(link);
        } else {
            links.next = Some(index);
        }
        links.prev = Some(index);
        root.lanes.0.set_links(side, links);
        Some(record.parent())
    }

    pub(in crate::driver::schedule::ready) fn begin(self) -> Option<state::Lane> {
        let root = self.lanes.0;
        let state = root.flags();
        if state & DRAINING_MASK != 0 {
            return None;
        }
        let side = Lanes::front(state);
        if state & PAUSED_MASK == 0 {
            self.lanes.head(side)?;
        }
        self.lanes.begin(state);
        Some(side)
    }

    pub(in crate::driver::schedule::ready) fn finish(self) {
        let state = self.lanes.0.flags();
        self.lanes.0.set_flags(state & !DRAINING_MASK);
    }

    pub(in crate::driver::schedule::ready) fn peek(self) -> Option<links::Index> {
        self.peek_side(Lanes::front(self.lanes.0.flags()))
    }

    pub(in crate::driver::schedule::ready) fn peek_side(
        self,
        side: state::Lane,
    ) -> Option<links::Index> {
        Some(State::load(self.head(side)?.node).record().local())
    }

    fn head(self, side: state::Lane) -> Option<Queued<'a>> {
        Some(Queued {
            node: self.slots.resident(self.lanes.head(side)?),
            side,
        })
    }

    pub(in crate::driver::schedule::ready) fn is_empty(self) -> bool {
        self.lanes.is_empty()
    }
}

impl Lanes<'_> {
    fn unlink(self, slots: &Slots, side: state::Lane, link: ready::Link) {
        let mut root = self.0.links(side);
        if let Some(prev) = link.prev {
            let prev = slots.resident(prev);
            let mut links = prev.link();
            links.next = link.next;
            prev.set_link(links);
        } else {
            root.next = link.next;
        }
        if let Some(next) = link.next {
            let next = slots.resident(next);
            let mut links = next.link();
            links.prev = link.prev;
            next.set_link(links);
        } else {
            root.prev = link.prev;
        }
        self.0.set_links(side, root);
        if root.next.is_none() {
            let root = self.0;
            let state = root.flags();
            if Lanes::active(state) != side {
                root.set_flags(state & !PAUSED_MASK);
            }
        }
    }

    fn begin(self, state: u64) {
        let next = if state & PAUSED_MASK != 0 {
            state | DRAINING_MASK
        } else {
            state ^ (ACTIVE_MASK | PAUSED_MASK | DRAINING_MASK)
        };
        self.0.set_flags(next);
    }

    /// The root and Staged own distinct slots, bounding the prior count below u32::MAX - 1.
    fn attach<'d>(self, staged: Staged<'d>) -> ready::NodeKey<'d> {
        let state = self.0.flags();
        self.0.set_flags(state + 1);
        staged.attach()
    }

    fn close(self) {
        let state = self.0.flags();
        self.0.set_flags(state | CLOSED_MASK);
    }

    fn head(self, side: state::Lane) -> Option<ready::NodeIndex> {
        self.0.links(side).next
    }

    fn active(state: u64) -> state::Lane {
        state::Lane::from_bit(state & ACTIVE_MASK != 0)
    }

    fn front(state: u64) -> state::Lane {
        Self::active(state ^ (state >> 1))
    }

    fn is_empty(self) -> bool {
        self.head(state::Lane::First).is_none() && self.head(state::Lane::Second).is_none()
    }
}

/// Exclusive drain of one stable lane. Node membership is resolved and consumed
/// within each operation, so cancelling a node cannot invalidate a retained head.
pub struct Drain<'queue, 'd, I: local::Index> {
    endpoint: &'queue Endpoint<'d, I>,
    side: state::Lane,
}

impl<'d, I: local::Index> Drain<'_, 'd, I> {
    pub fn peek(&self) -> Option<I> {
        Some(local::restore(
            self.endpoint,
            self.endpoint.topology().peek_side(self.side)?,
        ))
    }

    pub fn pop(&mut self) -> Option<Wake<'d, I>> {
        let root = self.endpoint.topology();
        Some(self.take(root, root.head(self.side)?))
    }

    fn take(&self, root: Root<'_>, Queued { node, side }: Queued<'_>) -> Wake<'d, I> {
        let (epoch, record) = State::load(node).dequeue();
        let key = ready::Key::from_index(node.index, epoch);
        root.lanes.unlink(root.slots, side, node.link());
        Wake {
            local: local::restore(self.endpoint, record.local()),
            key,
        }
    }
}

impl<I: local::Index> Drop for Drain<'_, '_, I> {
    fn drop(&mut self) {
        self.endpoint.topology().finish();
    }
}

impl<'d, I: local::Index> Drain<'_, 'd, I> {
    pub fn next<'turn>(
        &mut self,
        work: app::Work<'turn, 'd>,
    ) -> app::Next<'turn, 'd, Wake<'d, I>, I> {
        let topology = self.endpoint.topology();
        let Some(queued) = topology.head(self.side) else {
            return app::Next::Empty;
        };
        let Some(permit) = work.permit() else {
            return app::Next::Exhausted(local::restore(
                self.endpoint,
                State::load(queued.node).record().local(),
            ));
        };
        app::Next::Item(self.take(topology, queued), permit)
    }
}
