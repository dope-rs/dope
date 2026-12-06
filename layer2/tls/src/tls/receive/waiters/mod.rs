use std::{mem, num::NonZero};

use o3::{
    alloc::{self, array},
    depot::queue::{
        indexed::lanes,
        links,
        tagged::{self, entry},
    },
};

use dope::core::driver::{receive::credit, route, route::table::conn};
use dope::manifold::network::wire::receive::reserve;

const LANES: usize = 2;
type Heads = [links::raw::Chain; LANES];
type Domain = tagged::Domain<Heads, conn::Capacity>;

use reserve::Resource;

mod sealed;

pub struct Blocked<'a, 'd, ID: route::Identity> {
    pub(in crate::tls) waiters: &'a mut Queue<'d, ID>,
    pub(in crate::tls) kind: Resource,
}

pub struct Registration<'a, 'd, ID: route::Identity> {
    slot: Vacant<'a, 'd, ID>,
    credit: credit::Pending<'d, ID>,
}

struct Vacant<'a, 'd, ID: route::Identity> {
    queue: &'a Queue<'d, ID>,
    node: &'a lanes::Value<credit::Held<'d, ID>>,
    index: links::Index,
    endpoint: NonZero<u32>,
}

pub(crate) struct Queue<'d, ID: route::Identity> {
    waiters: array::raw::Block<lanes::Value<credit::Held<'d, ID>>, Domain, Heads>,
}

impl<'d, ID: route::Identity> Queue<'d, ID> {
    pub(crate) fn try_new(capacity: conn::Capacity) -> Result<Self, alloc::Error> {
        Ok(Self {
            waiters: Domain::new(capacity).allocate()?,
        })
    }

    fn lane(&self, kind: Resource) -> (NonZero<u32>, &links::raw::Chain) {
        const SEND: NonZero<u32> = NonZero::<u32>::MIN.saturating_add(u32::MAX - 2);
        let [recv, send] = self.waiters.state();
        match kind {
            Resource::Recv => (NonZero::<u32>::MAX, recv),
            Resource::Send => (SEND, send),
        }
    }

    pub(in crate::tls) fn has_waiters(&self, kind: Resource) -> bool {
        self.lane(kind).1.first().is_some()
    }

    pub(in crate::tls) fn take(&mut self, kind: Resource) -> Option<credit::Held<'d, ID>> {
        Some(sealed::pop(self, kind)?.into_inner())
    }
}

impl<'a, 'd, ID: route::Identity> reserve::Wait<'d, ID> for Blocked<'a, 'd, ID> {
    type Registration = Registration<'a, 'd, ID>;

    fn register(
        self,
        credit: credit::Pending<'d, ID>,
    ) -> Result<Self::Registration, entry::Error<conn::Capacity>> {
        let queue = self.waiters;
        let index = links::Index::from(credit.id().slot().index());
        let Some(node) = queue.waiters.get(index.get()) else {
            return Err(entry::Error::Index {
                index: index.get(),
                capacity: queue.waiters.extent().capacity(),
            });
        };
        node.hook.check::<conn::Capacity>(index)?;
        Ok(Registration {
            slot: Vacant {
                queue,
                node,
                index,
                endpoint: queue.lane(self.kind).0,
            },
            credit,
        })
    }
}

impl<ID: route::Identity> reserve::Registration for Registration<'_, '_, ID> {
    fn commit(self) {
        sealed::push(self.slot, self.credit.claim());
    }
}

impl<'d, ID: route::Identity> reserve::Resources<'d, ID> for &mut Queue<'d, ID> {
    fn wake(self, kind: Resource) {
        if let Some(guard) = self.take(kind) {
            guard.retry();
        }
    }

    fn cancel(self, target: credit::Id<'d, ID>) {
        if let Some(held) = sealed::remove(self, target) {
            held.into_inner().cancel();
        }
    }
}

impl<ID: route::Identity> Drop for Queue<'_, ID> {
    fn drop(&mut self) {
        for kind in [Resource::Recv, Resource::Send] {
            while sealed::pop(self, kind).is_some() {}
        }
    }
}

const _: () = {
    assert!(
        mem::size_of::<Queue<'_, route::KeyTag<0>>>()
            == 2 * mem::size_of::<usize>() + LANES * 2 * mem::size_of::<u32>()
    );
};
