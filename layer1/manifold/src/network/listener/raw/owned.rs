use std::{cell::Cell, marker::PhantomData, mem::MaybeUninit, ops::ControlFlow, ptr::NonNull};

use crate::network::{conn::pool::Physical, listener::writer::memory};
use dope_core::driver::{
    self,
    route::{Identity, table},
    schedule::ready,
};
use dope_net::link::egress::data;
use o3::{
    alloc::{self, array},
    buffer::hold,
    depot::{
        self,
        arena::pool::{self, recycle},
        capacity,
        queue::links,
    },
};

pub(in crate::network::listener) struct Lease<T> {
    pub(in crate::network::listener) entry: NonNull<pool::raw::Entry<T>>,
}

pub struct Owned {
    pub(in crate::network::listener) slot: Lease<memory::Header>,
    pub(in crate::network::listener) len: memory::NonZero,
}

// SAFETY: the native owner retains this initialized header until release.
unsafe impl<'d> data::raw::Payload<'d> for Owned {
    type Position = ();
    type Cursor<'a>
        = &'a [u8]
    where
        Self: 'a;

    fn len(&self) -> usize {
        self.len.transfer().widen().get()
    }

    fn charge(&self) -> hold::Charge {
        hold::Charge::from_owner(self.len(), memory::WRITE_BUF_CAP)
    }

    fn retained(&self) -> usize {
        memory::WRITE_BUF_CAP
    }

    unsafe fn resume(&self, _: &mut Self::Position, offset: data::Offset) -> Self::Cursor<'_> {
        let header = self.slot.entry.cast::<memory::Header>();
        // SAFETY: the sole reservation retains the initialized prefix and resume admits its offset.
        unsafe {
            header
                .as_ref()
                .bytes
                .get_unchecked(offset.get()..self.len())
                .assume_init_ref()
        }
    }
}

struct Wait<'d, T> {
    key: Cell<MaybeUninit<ready::Retained<'d>>>,
    grant: Cell<MaybeUninit<Lease<T>>>,
}

pub(in crate::network::listener) struct Gate<'d, T, ID: Identity> {
    permits: array::raw::Block<depot::raw::Node<Wait<'d, T>>, capacity::Count, links::raw::Chain>,
    store: recycle::Store<T>,
    owner: driver::Reference<'d>,
    index: PhantomData<fn(Physical<'d, ID>) -> Physical<'d, ID>>,
}

pub(in crate::network::listener) struct Member<'a, 'd, T, ID: Identity> {
    gate: &'a Gate<'d, T, ID>,
    index: links::Index,
}

impl<'d, T, ID: Identity> Gate<'d, T, ID> {
    pub(in crate::network::listener) fn try_new(
        store: recycle::Store<T>,
        owner: driver::Reference<'d>,
        lanes: Option<table::Capacity>,
    ) -> Result<Self, alloc::Error> {
        let capacity = lanes.map_or(capacity::Count::new(0), |lanes| lanes.count());
        let permits = array::raw::Block::try_new(capacity, links::raw::Chain::new())?.init(|i| {
            let wait = Wait {
                key: Cell::new(MaybeUninit::uninit()),
                grant: Cell::new(MaybeUninit::uninit()),
            };
            depot::raw::Node::vacant(wait, i as u32, u32::MAX)
        });
        Ok(Self {
            permits,
            store,
            owner,
            index: PhantomData,
        })
    }

    pub(in crate::network::listener) fn member(
        &self,
        lane: Physical<'d, ID>,
    ) -> Option<Member<'_, 'd, T, ID>> {
        let index = links::Index::from(lane.lane().index());
        (index.get() < self.permits.len()).then_some(Member { gate: self, index })
    }

    pub(in crate::network::listener) fn cancel(
        &self,
        lane: Physical<'d, ID>,
        target: ready::Target<'d>,
    ) -> ControlFlow<()> {
        let Some(member) = self.member(lane) else {
            return ControlFlow::Break(());
        };
        let node = member.node();
        let linked = member.index.is_linked(node.hook());
        if (linked || node.hook().next_index() == Some(member.index))
            && unsafe { node.key.get().assume_init() } == target.key()
        {
            if linked {
                unsafe {
                    self.permits.state().detach_hook::<false, 0, _>(
                        self.permits.as_ref(),
                        member.index,
                        node.hook(),
                    )
                }
                .0
                .idle();
            } else if let Some(slot) = member.take(node) {
                self.wake(slot);
            }
        }
        ControlFlow::Continue(())
    }

    fn resume(&self, slot: Lease<T>) -> pool::raw::Unique<'_, T> {
        // SAFETY: the returned sole lease names this live pool and has no remaining native reader.
        unsafe { pool::raw::Unique::from_raw(slot.entry) }
    }

    pub(in crate::network::listener) fn wake(&self, slot: Lease<T>) {
        // SAFETY: the returned native reservation belongs to this gate.
        unsafe { self.recycle(self.resume(slot)) };
    }

    /// # Safety
    /// Only the issuing gate may retain this reservation for a waiting connection.
    pub(in crate::network::listener) unsafe fn recycle(&self, slot: pool::raw::Unique<'_, T>) {
        let queued = self.permits.state();
        while let Some(index) = queued.first() {
            // SAFETY: the FIFO head retains this initialized key through the synchronous ready update.
            let node = unsafe { self.permits.get_unchecked(index.get()) };
            let active = self
                .owner
                .ready()
                .try_activate(unsafe { node.key.get().assume_init() });
            let detached = unsafe {
                queued.detach_hook::<true, 0, _>(self.permits.as_ref(), index, node.hook())
            }
            .0;
            if active.is_ok() {
                node.grant.set(MaybeUninit::new(Lease {
                    entry: slot.into_raw(),
                }));
                detached.park();
                return;
            }
            detached.idle();
        }
    }
}

impl<'a, 'd, T, ID: Identity> Member<'a, 'd, T, ID> {
    fn node(&self) -> &depot::raw::Node<Wait<'d, T>> {
        // SAFETY: the member borrows the fixed block that admitted its index.
        unsafe { self.gate.permits.get_unchecked(self.index.get()) }
    }

    fn take(&self, node: &depot::raw::Node<Wait<'d, T>>) -> Option<Lease<T>> {
        node.hook().try_unpark(self.index)?;
        // SAFETY: the consumed parked hook owns the single initialized grant.
        Some(unsafe { (*node.grant.as_ptr()).assume_init_read() })
    }

    pub(in crate::network::listener) fn claim(
        self,
        target: ready::Target<'d>,
    ) -> Option<pool::raw::Unique<'a, T>> {
        let node = self.node();
        let key = target.key();
        let permits = &self.gate.permits;
        if self.index.is_linked(node.hook()) {
            // SAFETY: a linked node retains its initialized key.
            if unsafe { node.key.get().assume_init() } != key {
                node.key.set(MaybeUninit::new(key));
                unsafe {
                    permits
                        .state()
                        .rotate::<0, _>(permits.as_ref(), self.index, node.hook(), false)
                };
            }
        } else if let Some(slot) = self.take(node) {
            return Some(self.gate.resume(slot));
        } else if let Some(slot) = self.gate.store.take() {
            return Some(slot);
        } else {
            node.key.set(MaybeUninit::new(key));
            unsafe {
                permits
                    .state()
                    .link_back::<0, _>(permits.as_ref(), self.index, node.hook())
            };
        }
        None
    }
}
