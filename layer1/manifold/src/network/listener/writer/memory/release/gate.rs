use std::marker;
use std::ops::ControlFlow;

use crate::network::conn::pool::Physical;
use crate::network::listener::writer::memory::release::{Claim, Lease};
use dope_core::driver::{
    self,
    route::{Identity, table},
    schedule::ready,
};
use o3::{
    alloc::{self, array},
    depot::{
        self,
        arena::pool::{self, recycle},
        capacity,
        queue::links,
    },
};

pub(in crate::network::listener) struct Gate<'d, T, ID: Identity> {
    permits: array::raw::Block<
        depot::raw::StagedNode<ready::Retained<'d>, (), Lease<T>>,
        capacity::Count,
        links::raw::Chain,
    >,
    store: recycle::Store<T>,
    owner: driver::Reference<'d>,
    index: marker::PhantomData<fn(Physical<'d, ID>) -> Physical<'d, ID>>,
}

impl<'d, T, ID: Identity> Gate<'d, T, ID> {
    pub(in crate::network::listener) fn try_new(
        store: recycle::Store<T>,
        owner: driver::Reference<'d>,
        lanes: Option<table::Capacity>,
    ) -> Result<Self, alloc::Error> {
        let capacity = lanes.map_or(capacity::Count::new(0), |lanes| lanes.count());
        let permits = depot::raw::StagedNode::init(array::raw::Block::try_new(
            capacity,
            links::raw::Chain::new(),
        )?);
        Ok(Self {
            permits,
            store,
            owner,
            index: marker::PhantomData,
        })
    }

    pub(in crate::network::listener) fn member(
        &self,
        lane: Physical<'d, ID>,
    ) -> Option<(
        Physical<'d, ID>,
        &depot::raw::StagedNode<ready::Retained<'d>, (), Lease<T>>,
    )> {
        Some((lane, self.permits.get(lane.lane().index().get() as usize)?))
    }

    /// # Safety
    /// The member belongs to this Gate and its slot is exclusively held.
    pub(in crate::network::listener) unsafe fn claim(
        &self,
        (lane, node): (
            Physical<'d, ID>,
            &depot::raw::StagedNode<ready::Retained<'d>, (), Lease<T>>,
        ),
        target: ready::Target<'d>,
    ) -> Claim<Lease<T>> {
        use o3::depot::raw::Hooks as _;
        let index = links::Index::from(lane.lane().index());
        let key = target.key();
        let queued = self.permits.state();
        match node.phase.get() {
            depot::raw::StagedPhase::Vacant => match self.store.take() {
                Some(slot) => Claim::Acquired(Lease {
                    entry: slot.into_raw(),
                }),
                None => {
                    unsafe {
                        node.key_ptr().write(key);
                        node.queued_ptr().write(());
                    }
                    node.phase.set(depot::raw::StagedPhase::Queued);
                    unsafe { queued.link_back::<0, _>(self.permits.as_ref(), index, &node.hook) };
                    Claim::Waiting
                }
            },
            depot::raw::StagedPhase::Queued => {
                if unsafe { *node.key_ptr() } != key {
                    let detached = unsafe {
                        queued
                            .detach_hook::<false, 0, _>(self.permits.as_ref(), index, &node.hook)
                            .0
                    };
                    unsafe { node.key_ptr().write(key) };
                    unsafe { self.permits.push(detached, queued) };
                }
                Claim::Waiting
            }
            depot::raw::StagedPhase::Parked => {
                node.phase.set(depot::raw::StagedPhase::Vacant);
                Claim::Acquired(unsafe { node.parked_ptr().read() })
            }
        }
    }

    pub(in crate::network::listener) fn cancel(
        &self,
        lane: Physical<'d, ID>,
        target: ready::Target<'d>,
    ) -> ControlFlow<()> {
        let Some((lane, node)) = self.member(lane) else {
            return ControlFlow::Break(());
        };
        let index = links::Index::from(lane.lane().index());
        let key = target.key();
        let queued = self.permits.state();
        match node.phase.get() {
            depot::raw::StagedPhase::Vacant => {}
            depot::raw::StagedPhase::Queued if unsafe { *node.key_ptr() } == key => {
                let _ = unsafe {
                    queued.detach_hook::<false, 0, _>(self.permits.as_ref(), index, &node.hook)
                };
                node.phase.set(depot::raw::StagedPhase::Vacant);
            }
            depot::raw::StagedPhase::Parked if unsafe { *node.key_ptr() } == key => {
                node.phase.set(depot::raw::StagedPhase::Vacant);
                self.wake(unsafe { node.parked_ptr().read() });
            }
            depot::raw::StagedPhase::Queued | depot::raw::StagedPhase::Parked => {}
        }
        ControlFlow::Continue(())
    }

    pub(in crate::network::listener) fn wake(&self, slot: Lease<T>) {
        let queued = self.permits.state();
        loop {
            let Some(index) = queued.first() else {
                drop(unsafe { pool::raw::Unique::from_raw(slot.entry) });
                return;
            };
            // SAFETY: this FIFO contains only this Gate's admitted initialized members.
            let node = unsafe { self.permits.get_unchecked(index.get()) };
            let key = unsafe { *node.key_ptr() };
            match self.owner.ready().try_activate(key) {
                Ok(()) => {
                    let _ = unsafe {
                        queued.detach_hook::<true, 0, _>(self.permits.as_ref(), index, &node.hook)
                    };
                    unsafe { node.set_parked(slot) };
                    return;
                }
                Err(ready::Stale) => {
                    let _ = unsafe {
                        queued.detach_hook::<true, 0, _>(self.permits.as_ref(), index, &node.hook)
                    };
                    node.phase.set(depot::raw::StagedPhase::Vacant);
                }
            }
        }
    }
}
