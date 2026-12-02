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

#[derive(Clone, Copy, Debug)]
pub(in crate::tls) enum Resource {
    Recv,
    HandshakeEgress,
}

impl Resource {
    const fn endpoint(self) -> NonZero<u32> {
        match self {
            Self::Recv => NonZero::<u32>::MAX,
            Self::HandshakeEgress => const { NonZero::<u32>::MIN.saturating_add(u32::MAX - 2) },
        }
    }
}

pub struct Registration<'a, 'd, ID: route::Identity> {
    queue: &'a mut Queue<'d, ID>,
    index: links::Index,
}

pub(crate) struct Queue<'d, ID: route::Identity> {
    waiters: array::raw::Block<
        lanes::Value<credit::Held<'d, ID>>,
        tagged::Domain<[links::raw::Chain; LANES], conn::Capacity>,
        [links::raw::Chain; LANES],
    >,
}

impl<'d, ID: route::Identity> Queue<'d, ID> {
    pub(in crate::tls) fn wake(&mut self, kind: Resource) {
        if let Some(guard) = self.take(kind) {
            guard.retry();
        }
    }

    pub(in crate::tls) fn has_waiters(&self, kind: Resource) -> bool {
        match kind {
            Resource::Recv => self.waiters.state()[RECV].first().is_some(),
            Resource::HandshakeEgress => self.waiters.state()[HANDSHAKE_EGRESS].first().is_some(),
        }
    }
}

impl<ID: route::Identity> reserve::Registration for Registration<'_, '_, ID> {
    fn commit(self) {
        mem::forget(self);
    }
}

mod raw {
    use o3::depot::raw::TagStore;

    use super::{
        LANES, NonZero, Queue, Registration, Resource, alloc, conn, credit, entry, links, mem,
        route, tagged,
    };

    // SAFETY: this fixed Block retains every initialized hook and both original heads.
    unsafe impl<ID: route::Identity> TagStore for Queue<'_, ID> {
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

        pub(in crate::tls) fn register(
            &mut self,
            kind: Resource,
            credit: credit::Pending<'d, ID>,
        ) -> Result<Registration<'_, 'd, ID>, entry::Error<conn::Capacity>> {
            let target = credit.id();
            let index = target.slot().index();
            let capacity = self.waiters.extent().capacity();
            if index.get() >= capacity.count().get() {
                return Err(entry::Error::Index {
                    index: index.into_usize(),
                    capacity,
                });
            }
            let index = links::Index::from(index);
            // SAFETY: the same Block's admitted capacity bounded this index.
            let node = unsafe { self.waiters.get_unchecked(index.get()) };
            node.hook.check::<conn::Capacity>(index)?;
            let guard = credit.claim();
            // SAFETY: the exclusive root retains this detached node through its one write.
            unsafe {
                (*node.value.get()).write(guard);
                node.hook.push::<false, _>(self, kind.endpoint(), index);
            }
            Ok(Registration { queue: self, index })
        }

        pub(in crate::tls) fn take(&mut self, kind: Resource) -> Option<credit::Held<'d, ID>> {
            let endpoint = kind.endpoint();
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

        pub(crate) fn cancel(&mut self, target: credit::Id<'d, ID>) {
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

    impl<ID: route::Identity> Drop for Registration<'_, '_, ID> {
        fn drop(&mut self) {
            // SAFETY: this original exclusive registration retains its linked initialized node.
            let node = unsafe { self.queue.waiters.get_unchecked(self.index.get()) };
            unsafe {
                node.hook.unlink(&*self.queue, self.index);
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
}

const _: () = {
    assert!(
        mem::size_of::<Queue<'_, route::KeyTag<0>>>()
            == 2 * mem::size_of::<usize>() + LANES * 2 * mem::size_of::<u32>()
    );
    assert!(
        mem::size_of::<Registration<'_, '_, route::KeyTag<0>>>() == 2 * mem::size_of::<usize>()
    );
};
