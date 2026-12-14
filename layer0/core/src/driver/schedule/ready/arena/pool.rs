use std::{cell, num};

use crate::driver::{
    route,
    schedule::ready::{self, Chain, key, node},
};

/// Counts terminate free chains; every tail retains its own nonzero index.
/// Splitting and restoring transfer the exact count with the corresponding links.
#[derive(Clone, Copy)]
#[repr(C)]
struct Available<T> {
    head: ready::FreeIndex,
    count: num::NonZero<u32>,
    tail: T,
}

#[repr(transparent)]
pub(in crate::driver::schedule::ready) struct Pool<T>(cell::Cell<Option<Available<T>>>);

impl<T: Copy> Pool<T> {
    pub(in crate::driver::schedule::ready) fn claim<'d>(
        &self,
        slots: &'d ready::Slots,
    ) -> Option<ready::ReservedKey<'d>> {
        let state = self.0.get()?;
        let (key, head) = slots.reserve(state.head);
        let rest = num::NonZero::new(state.count.get() - 1);
        self.0.set(rest.map(|count| Available {
            head,
            count,
            ..state
        }));
        Some(key)
    }

    pub(in crate::driver::schedule::ready) fn try_node<'d>(
        &self,
        slots: &'d ready::Slots,
    ) -> Result<ready::ReservedKey<'d>, node::Error> {
        self.claim(slots).ok_or(node::Error::Capacity {
            requested: num::NonZero::<usize>::MIN,
            available: 0,
        })
    }

    fn push<'d>(
        &self,
        slots: &'d ready::Slots,
        key: ready::ReservedKey<'d>,
        head: ready::FreeIndex,
        tail: T,
    ) {
        let (next, tail, count) = match self.0.get() {
            None => (head, tail, num::NonZero::<u32>::MIN),
            Some(old) => (old.head, old.tail, old.count.saturating_add(1)),
        };
        slots.publish(key, next);
        self.0.set(Some(Available { head, count, tail }));
    }
}

impl Pool<ready::FreeIndex> {
    pub(in crate::driver::schedule::ready) fn restore<'d>(
        &self,
        slots: &'d ready::Slots,
        key: ready::ReservedKey<'d>,
    ) {
        let index = ready::FreeIndex::from(key.key());
        self.push(slots, key, index, index);
    }
}

impl Pool<()> {
    pub(in crate::driver::schedule::ready) fn new(layout: ready::Layout) -> Self {
        Self(cell::Cell::new(layout.available().map(|(head, count)| {
            Available {
                head,
                count,
                tail: (),
            }
        })))
    }

    pub(in crate::driver::schedule::ready) fn try_dispatch<'d>(
        &'d self,
        slots: &'d ready::Slots,
        target: route::Token,
    ) -> Result<ready::DispatchKey<'d>, ready::Capacity> {
        let held = self.claim(slots).ok_or(ready::Capacity::new(0))?;
        Ok(slots.dispatch(held, target))
    }

    pub(in crate::driver::schedule::ready) fn try_take(
        &self,
        slots: &ready::Slots,
        count: num::NonZero<usize>,
    ) -> Result<Chain, node::Error> {
        let state = self.0.get();
        let Some(state) = state.filter(|state| count.get() <= state.count.get() as usize) else {
            return Err(node::Error::Capacity {
                requested: count,
                available: state.map_or(0, |state| state.count.get() as usize),
            });
        };
        let wanted = num::NonZero::<u32>::MIN.saturating_add((count.get() - 1) as u32);
        let mut tail = state.head;
        for _ in 1..wanted.get() {
            tail = slots.next(tail);
        }
        let head = slots.link(tail, tail);
        let rest = num::NonZero::new(state.count.get() - wanted.get());
        self.0.set(rest.map(|count| Available {
            head,
            count,
            tail: (),
        }));
        Ok(Pool(cell::Cell::new(Some(Available {
            head: state.head,
            tail,
            count: wanted,
        }))))
    }

    pub(in crate::driver::schedule::ready) fn free_node<'d>(
        &self,
        slots: &'d ready::Slots,
        key: ready::NodeKey<'d>,
    ) {
        let key::Detached { node, root } = key.detach(slots);
        self.recycle(slots, node);
        if let Some(root) = root {
            self.recycle(slots, root);
        }
    }

    pub(in crate::driver::schedule::ready) fn release_root<'d>(
        &self,
        slots: &'d ready::Slots,
        key: ready::TopologyKey<'d>,
    ) {
        if let Some(held) = ready::Root::get(slots, &key).close(key) {
            self.recycle(slots, held);
        }
    }

    pub(in crate::driver::schedule::ready) fn recycle<'d>(
        &self,
        slots: &'d ready::Slots,
        held: ready::ReservedKey<'d>,
    ) {
        if let Some(key) = held.renew() {
            let index = ready::FreeIndex::from(key.key());
            self.push(slots, key, index, ());
        }
    }

    pub(in crate::driver::schedule::ready) fn restore(&self, slots: &ready::Slots, chain: &Chain) {
        let Some(chain) = chain.0.take() else {
            return;
        };
        let (next, count) = match self.0.get() {
            None => (chain.tail, chain.count),
            Some(old) => (old.head, old.count.saturating_add(chain.count.get())),
        };
        slots.link(chain.tail, next);
        self.0.set(Some(Available {
            head: chain.head,
            count,
            tail: (),
        }));
    }
}

const _: () = {
    assert!(size_of::<ready::Pool>() == 2 * size_of::<u32>());
    assert!(size_of::<Option<Available<()>>>() == size_of::<Available<()>>());
    assert!(size_of::<Available<ready::FreeIndex>>() == 3 * size_of::<u32>());
    assert!(size_of::<Chain>() == size_of::<Available<ready::FreeIndex>>());
    assert!(std::mem::size_of::<Chain>() == 3 * std::mem::size_of::<u32>());
};
