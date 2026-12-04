use o3::depot;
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

const RECV: usize = 0;
const HANDSHAKE_EGRESS: usize = 1;
const LANES: usize = 2;

use reserve::Resource;

const fn endpoint(resource: Resource) -> NonZero<u32> {
    match resource {
        Resource::Recv => NonZero::<u32>::MAX,
        Resource::Send => const { NonZero::<u32>::MIN.saturating_add(u32::MAX - 2) },
    }
}

pub struct Blocked<'a, 'd, ID: route::Identity> {
    pub(in crate::tls) waiters: &'a mut Queue<'d, ID>,
    pub(in crate::tls) kind: Resource,
}

pub struct Registration<'a, 'd, ID: route::Identity> {
    queue: &'a Queue<'d, ID>,
    node: &'a lanes::Value<credit::Held<'d, ID>>,
    index: links::Index,
    resource: Resource,
    credit: credit::Pending<'d, ID>,
}

pub(crate) struct Queue<'d, ID: route::Identity> {
    waiters: array::raw::Block<
        lanes::Value<credit::Held<'d, ID>>,
        tagged::Domain<[links::raw::Chain; LANES], conn::Capacity>,
        [links::raw::Chain; LANES],
    >,
}

impl<'d, ID: route::Identity> Queue<'d, ID> {
    pub(in crate::tls) fn has_waiters(&self, kind: Resource) -> bool {
        match kind {
            Resource::Recv => self.waiters.state()[RECV].first().is_some(),
            Resource::Send => self.waiters.state()[HANDSHAKE_EGRESS].first().is_some(),
        }
    }
}

impl<'a, 'd, ID: route::Identity> reserve::Wait<'d, ID> for Blocked<'a, 'd, ID> {
    type Registration = Registration<'a, 'd, ID>;

    fn register(
        self,
        credit: credit::Pending<'d, ID>,
    ) -> Result<Self::Registration, entry::Error<conn::Capacity>> {
        let queue = self.waiters;
        let target = credit.id();
        let index = target.slot().index();
        let capacity = queue.waiters.extent().capacity();
        if index.get() >= capacity.count().get() {
            return Err(entry::Error::Index {
                index: index.into_usize(),
                capacity,
            });
        }
        let index = links::Index::from(index);
        // SAFETY: the same Block's admitted capacity bounded this index.
        let node = unsafe { queue.waiters.get_unchecked(index.get()) };
        node.hook.check::<conn::Capacity>(index)?;
        Ok(Registration {
            queue,
            node,
            index,
            resource: self.kind,
            credit,
        })
    }
}

impl<ID: route::Identity> reserve::Registration for Registration<'_, '_, ID> {
    fn commit(self) {
        // SAFETY: register admitted this detached node and retained the original
        // exclusive queue loan. Its value is written before publishing the hook.
        unsafe {
            (*self.node.value.get()).write(self.credit.claim());
            self.node
                .hook
                .push::<false, _>(self.queue, endpoint(self.resource), self.index);
        }
    }
}

// SAFETY: this fixed Block retains every initialized hook and both original heads.
unsafe impl<ID: route::Identity> depot::raw::TagStore for Queue<'_, ID> {
    type Head = links::raw::Chain;
    type Heads = [links::raw::Chain; LANES];

    fn heads(&self) -> &Self::Heads {
        self.waiters.state()
    }

    unsafe fn hook(&self, index: links::Index) -> &tagged::raw::Hook {
        // SAFETY: the caller's index names an initialized node in this Block.
        &unsafe { self.waiters.get_unchecked(index.get()) }.hook
    }
}

impl<'d, ID: route::Identity> Queue<'d, ID> {
    pub(crate) fn try_new(capacity: conn::Capacity) -> Result<Self, alloc::Error> {
        let shape = tagged::Domain::<[links::raw::Chain; LANES], conn::Capacity>::new(capacity);
        let waiters = shape.allocate()?;
        Ok(Self { waiters })
    }

    pub(in crate::tls) fn take(&mut self, kind: Resource) -> Option<credit::Held<'d, ID>> {
        let endpoint = endpoint(kind);
        let lane = (u32::MAX - endpoint.get()) as usize;
        // SAFETY: Resource selects exactly one of this Block's two original heads.
        let head = unsafe { self.waiters.state().get_unchecked(lane) };
        let index = head.first()?;
        // SAFETY: the private front is initialized in this same exclusive root.
        let node = unsafe { self.waiters.get_unchecked(index.get()) };
        unsafe {
            node.hook.unlink_front(self, endpoint, index);
            Some((*node.value.get()).assume_init_read())
        }
    }
}

impl<'d, ID: route::Identity> reserve::Resources<'d, ID> for &mut Queue<'d, ID> {
    fn wake(self, kind: Resource) {
        if let Some(guard) = self.take(kind) {
            guard.retry();
        }
    }

    fn cancel(self, target: credit::Id<'d, ID>) {
        let index = target.slot().index();
        let Some(node) = self.waiters.get(index.into_usize()) else {
            return;
        };
        let index = links::Index::from(index);
        if !node.hook.is_linked(index) {
            return;
        }
        // SAFETY: linked membership retains this initialized Held until removal.
        if unsafe { (*node.value.get()).assume_init_ref() }.id() != target {
            return;
        }
        unsafe {
            node.hook.unlink(self, index);
            (*node.value.get()).assume_init_read().cancel();
        }
    }
}

impl<'d, ID: route::Identity> Drop for Queue<'d, ID> {
    fn drop(&mut self) {
        if mem::needs_drop::<credit::Held<'d, ID>>() {
            for lane in 0..LANES {
                // SAFETY: Domain admitted both endpoints disjoint from every node.
                let endpoint = unsafe { NonZero::new_unchecked(u32::MAX - lane as u32) };
                // SAFETY: this unchanged original head is within the fixed two-lane extent.
                let head = unsafe { self.waiters.state().get_unchecked(lane) };
                while let Some(index) = head.first() {
                    // SAFETY: this private front retains its initialized payload until unlink.
                    let node = unsafe { self.waiters.get_unchecked(index.get()) };
                    unsafe {
                        node.hook.unlink_front(self, endpoint, index);
                        (*node.value.get()).assume_init_drop();
                    }
                }
            }
        }
    }
}

const _: () = {
    assert!(
        mem::size_of::<Queue<'_, route::KeyTag<0>>>()
            == 2 * mem::size_of::<usize>() + LANES * 2 * mem::size_of::<u32>()
    );
};
