use std::{num::NonZero, pin, task::Poll};

use o3::{
    alloc,
    depot::{arena::slab, capacity},
};

use crate::{
    abi, context,
    context::wake,
    core::driver::{
        self,
        schedule::{app, ready::task, ready::task::owner},
    },
    task::storage::{
        fixed::schedule::{
            queue,
            ready::{Global, owned},
        },
        scope::{self, Scope},
        slots,
    },
};

pub mod insert;
mod raw;

pub type Id<'s, 'd, D> = scope::Scoped<'s, 'd, D, Global>;

type Value<'d, F> = slots::Task<Live<'d, F>, <F as abi::Fiber<'d>>::Output>;
type Pool<'d, F, D> = slab::Pinned<Value<'d, F>, D, 1, true, 1, slab::storage::Lazy>;
type Entry<'a, 'd, F, D> = slab::Anchored<'a, Value<'d, F>, D, 1, true, 1, slab::storage::Lazy>;

#[must_use = "the completed slot remains occupied until discarded"]
pub struct Done<'a, 'd, F: abi::Fiber<'d>, D> {
    entry: Entry<'a, 'd, F, D>,
}

impl<'d, F: abi::Fiber<'d>, D> Done<'_, 'd, F, D> {
    pub fn get_mut(&mut self) -> &mut F::Output {
        // SAFETY: construction retained this exact completed entry exclusively.
        unsafe { slots::raw::Done::exact(self.entry.value()) }.into_mut()
    }

    pub fn discard(self) {
        self.entry.discard();
    }
}

#[derive(Debug)]
pub enum Error {
    Ready(alloc::Error),
    Tasks(alloc::Error),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WakeError {
    Inactive,
}

#[pin_project::pin_project]
struct Live<'d, F> {
    root: task::raw::Root<'d>,
    #[pin]
    fiber: F,
}

/// Pinned fibers whose sole identities retain their completed outputs.
#[pin_project::pin_project(!Unpin)]
pub struct Tasks<'d, F: abi::Fiber<'d>, D> {
    #[pin]
    slots: Pool<'d, F, D>,
    #[pin]
    ready: owned::Queue<'d, Source>,
}

impl<'d, F: abi::Fiber<'d>, D> Tasks<'d, F, D> {
    pub fn try_owned<'s>(
        brand: scope::Brand<'s>,
        capacity: NonZero<u32>,
        owners: owner::Capacity,
    ) -> Result<scope::Owned<'s, Self>, Error> {
        let count = capacity::Count::new(capacity.get());
        let ready = owned::Queue::try_new(count, owners).map_err(Error::Ready)?;
        let slots = Pool::try_new(count).map_err(Error::Tasks)?;
        Ok(scope::Owned::new(Self { slots, ready }, brand))
    }
}

impl<'s, 'a, 'd, F: abi::Fiber<'d>, D> Scope<'s, pin::Pin<&'a mut Tasks<'d, F, D>>> {
    pub fn try_insert(
        &mut self,
        fiber: F,
        parent: wake::RootWaker<'d>,
        owner: impl owner::Identity,
    ) -> Result<Id<'s, 'd, D>, insert::Error> {
        let this = self.source.as_mut().project();
        let vacant = this.slots.vacant().ok_or(insert::Error::Full)?;
        let index = Global::from_slot(vacant.index());
        let prepared = this
            .ready
            .into_ref()
            .rebind(identify(owner))
            .map_err(owner_error)
            .map_err(insert::Error::Owner)?;
        let wake: wake::Waker<'d> = parent.into();
        let admit = wake.0.try_admit().map_err(insert::Error::Admission)?;
        let (edge, prepared) = prepared
            .try_prepare(index, wake.0)
            .map_err(insert::Error::Topology)?;
        // SAFETY: admission and edge retain the same original parent.
        let root = unsafe { task::raw::Root::bind(admit, edge) };
        let _ = vacant.occupy(slots::Task::new(Live { root, fiber }));
        prepared.attach(index).enqueue();
        parent.wake();
        Ok(scope::Id::new(index).bind(self.proof))
    }

    pub fn access(&mut self, id: &Id<'s, 'd, D>) -> Option<(pin::Pin<&mut F>, wake::Waker<'d>)> {
        // SAFETY: this scoped non-Copy identity retains its occupied slot.
        let entry = unsafe { raw::entry(self.source.as_mut().project().slots, *id.key()) };
        let fields = entry.into_value().live()?.into_fiber().project();
        let wake = wake::Waker::from_parent(fields.root.poll().1);
        Some((fields.fiber, wake))
    }

    pub fn try_wake(&mut self, id: &Id<'s, 'd, D>) -> Result<(), WakeError> {
        // SAFETY: this scoped non-Copy identity retains its occupied slot.
        let entry = unsafe { raw::entry(self.source.as_mut().project().slots, *id.key()) };
        let live = entry.into_value().live().ok_or(WakeError::Inactive)?;
        wake::Waker::from_parent(live.into_fiber().root.poll().1).wake();
        Ok(())
    }

    pub fn poll(
        &mut self,
        owner: impl owner::Identity,
        work: app::Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> bool {
        let mut this = self.source.as_mut().project();
        let ready = this.ready.into_ref();
        for _ in (0..work.remaining().saturating_add(1)).map_while(|_| ready.sync()) {}
        let scope = owner::Scope::Exact(identify(owner));
        let mut polled = false;
        while let Some(lease) = work.lease() {
            let Some(dequeued) = ready.dequeue(scope) else {
                break;
            };
            let permit = lease.commit();
            // SAFETY: this queue's selected node retains its live occupied slot.
            let mut entry = unsafe { raw::entry(this.slots.as_mut(), dequeued.index()) };
            // SAFETY: completed tasks detach before the next selection.
            let mut live = unsafe { slots::raw::Live::exact(entry.value()) };
            let result = {
                let fields = live.fiber().project();
                let (parent, waker) = fields.root.poll();
                let mut context = ::core::pin::pin!(context::Context::from_waker(
                    wake::Waker::from_parent(waker),
                    wake::RootWaker::from(parent),
                    work,
                    &mut *driver,
                ));
                // SAFETY: this original slot owns completion and its issued permit.
                unsafe { context::raw::Live::new(fields.fiber).with(context.as_mut(), permit) }
            };
            polled = true;
            match result {
                Poll::Pending => dequeued.idle(),
                Poll::Ready(output) => {
                    live.complete(output);
                    dequeued.detach();
                }
            }
        }
        self.wake_next();
        polled
    }

    pub fn has_work_for(&self, owner: impl owner::Identity) -> bool {
        !matches!(
            self.source
                .as_ref()
                .project_ref()
                .ready
                .readiness(owner::Scope::Exact(identify(owner))),
            queue::Wake::Idle
        )
    }

    pub fn wake_next(&mut self) {
        let this = self.source.as_mut().project();
        if let Some((index, _)) = this.ready.into_ref().front(owner::Scope::Any) {
            // SAFETY: queue membership or ingress retains this same live slot.
            let entry = unsafe { raw::entry(this.slots, index) };
            // SAFETY: completed tasks have already detached their queue membership.
            let live = unsafe { slots::raw::Live::exact(entry.into_value()) };
            live.into_fiber().root.parent().wake();
        }
    }

    pub fn done(&mut self, id: Id<'s, 'd, D>) -> Result<Done<'_, 'd, F, D>, Id<'s, 'd, D>> {
        // SAFETY: consuming this identity retains the sole slot release authority.
        let mut entry = unsafe { raw::entry(self.source.as_mut().project().slots, *id.key()) };
        if entry.value().done().is_none() {
            return Err(id);
        }
        Ok(Done { entry })
    }

    pub fn discard(&mut self, id: Id<'s, 'd, D>) {
        let this = self.source.as_mut().project();
        let index = *id.key();
        // SAFETY: consuming this scoped identity retains the sole physical release authority.
        let mut entry = unsafe { raw::entry(this.slots, index) };
        if let Some(live) = entry.value().live() {
            this.ready.into_ref().detach(index);
            live.discard();
        }
        entry.discard();
        self.wake_next();
    }
}

#[derive(Clone, Copy)]
struct Source;

#[derive(Clone, Copy)]
struct Identity(owner::Lane, owner::Generation);

impl owner::Identity for Identity {
    fn parts(self) -> (owner::Lane, owner::Generation) {
        (self.0, self.1)
    }
}

impl owner::Source for Source {
    type Identity = Identity;
}

fn identify(key: impl owner::Identity) -> owner::Owner<Source> {
    let (lane, generation) = key.parts();
    owner::Owner::from(Identity(lane, generation))
}

fn owner_error(error: queue::OwnerError<Source>) -> owner::Error {
    match error {
        queue::OwnerError::Foreign { owner } => owner::Error::Foreign {
            lane: owner.lane(),
            generation: owner.generation(),
        },
        queue::OwnerError::Stale { owner, current } => owner::Error::Stale {
            lane: owner.lane(),
            generation: owner.generation(),
            current,
        },
    }
}
