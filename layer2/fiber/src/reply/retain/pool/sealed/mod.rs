pub(super) mod lease;
use crate::reply::{
    self, layout,
    retain::{
        self, Claim,
        grant::amounts,
        pool::{self, Lanes, LeaseEdge},
    },
    usage::{self, amount},
};
use o3::{
    alloc::{self, tail},
    depot::{self, index::Initialized},
    mem::{self, rc},
};
use std::{cell, marker::PhantomData, mem::size_of, num::NonZero, ops::ControlFlow};

/// Complete owner of reply credits, wake topology, and retained entry state.
pub(in crate::reply) struct Storage<'region> {
    storage: tail::raw::Block<Core<'region>, Resident, NonZero<u32>>,
}

impl<'region> Storage<'region> {
    pub(in crate::reply) fn try_new<const ONE: bool>(
        layout: layout::Layout<ONE>,
        lanes: Lanes<'region>,
    ) -> Result<Self, alloc::Error> {
        let memory = tail::Plan::try_new(layout.entries())?.try_allocate()?;
        let mut fill = memory.fill(Core {
            lanes,
            retiring: pool::raw::Queue::new(),
            released: pool::raw::Queue::new(),
            limit: layout.limit(),
        });
        loop {
            fill = match fill.next() {
                ControlFlow::Continue(vacant) => {
                    let entry = Resident::new(vacant.ordinal());
                    vacant.insert(entry)
                }
                ControlFlow::Break(storage) => return Ok(Self { storage }),
            };
        }
    }

    pub(in crate::reply) fn lanes(&self) -> &Lanes<'region> {
        &tail::raw::View::new(&self.storage).header().lanes
    }

    pub(in crate::reply) unsafe fn key(&self, index: reply::raw::Index) -> Key<'_, 'region> {
        unsafe { Key::new(tail::raw::View::new(&self.storage), index) }
    }

    pub(in crate::reply) fn pop_released(
        &self,
    ) -> Option<depot::raw::Proof<(reply::raw::Index, Key<'_, 'region>), Initialized<Released>>>
    {
        let view = tail::raw::View::new(&self.storage);
        let entry = unsafe { view.header().released.pop(view) }?;
        entry.1.state().settle();
        Some(unsafe { depot::raw::Proof::new(entry) })
    }

    pub(in crate::reply) fn defer(&self, retired: reply::raw::Retired) {
        let view = tail::raw::View::new(&self.storage);
        view.header()
            .retiring
            .push_retired(view.as_slice(), retired);
    }

    pub(in crate::reply) fn pop_retired(
        &self,
    ) -> Option<
        depot::raw::Proof<(reply::raw::Index, Key<'_, 'region>), Initialized<reply::raw::Retired>>,
    > {
        let view = tail::raw::View::new(&self.storage);
        Some(unsafe { depot::raw::Proof::new(view.header().retiring.pop(view)?) })
    }

    pub(in crate::reply) fn has_work(&self) -> bool {
        let core = tail::raw::View::new(&self.storage).header();
        !core.retiring.is_empty() || !core.released.is_empty() || core.lanes.has_pending()
    }
}

pub(super) struct Core<'region> {
    pub(super) lanes: Lanes<'region>,
    retiring: pool::raw::Queue,
    released: pool::raw::Queue,
    pub(super) limit: layout::Limit,
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::reply) struct Key<'arena, 'region> {
    resident: tail::raw::Resident<'arena, Core<'region>, Resident, NonZero<u32>>,
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::reply::retain) struct Active<'arena, 'region> {
    key: Key<'arena, 'region>,
}

pub(in crate::reply) enum Released {}

impl<'arena, 'region> Key<'arena, 'region> {
    pub(super) unsafe fn new(
        view: tail::raw::View<'arena, Core<'region>, Resident, NonZero<u32>>,
        index: reply::raw::Index,
    ) -> Self {
        Self {
            resident: unsafe { tail::raw::Resident::new(view, index.get() as u32) },
        }
    }

    pub(in crate::reply) fn bind(self, lane: reply::raw::LaneIndex) {
        self.state().lane.set(lane);
    }

    pub(in crate::reply) fn state(self) -> &'arena Resident {
        self.resident.get()
    }

    /// # Safety
    /// FIRST requires a vacant resident.
    unsafe fn activate<const FIRST: bool>(self) -> Active<'arena, 'region> {
        let state = self.state();
        if FIRST || state.is_vacant() {
            state.life.set(Life::Active);
        }
        Active { key: self }
    }

    pub(in crate::reply) fn cancel_entry(self) {
        let state = self.state();
        self.view()
            .header()
            .lanes
            .cancel_entry(state.lane(), state.index());
    }

    pub(in crate::reply) fn defer_retire(self) {
        let view = self.view();
        let state = self.state();
        view.header()
            .retiring
            .push(view.as_slice(), state.index(), state);
        view.header().lanes.wake(state.lane());
    }

    pub(super) fn view(self) -> tail::raw::View<'arena, Core<'region>, Resident, NonZero<u32>> {
        // SAFETY: Resident's immutable ordinal is exactly the one used to bind
        // this resident; the original allocation provenance and lifetime survive.
        unsafe { self.resident.view(self.state().index().get() as u32) }
    }

    fn return_data<A: mem::raw::Amount<3, usize>>(
        self,
        amount: A,
    ) -> tail::raw::View<'arena, Core<'region>, Resident, NonZero<u32>> {
        let view = self.view();
        // SAFETY: the returning edge consumes an outstanding charge from this resident's lane.
        unsafe {
            view.header()
                .lanes
                .credits
                .refund::<_, 0, true, false>(self.state().lane(), amount)
        };
        view
    }
}

impl<'arena, 'region> Active<'arena, 'region> {
    fn state(self) -> &'arena Resident {
        self.key.state()
    }

    unsafe fn try_hold<const FIRST: bool>(
        self,
        usage: usage::Usage,
    ) -> Result<retain::Held<'arena, 'region>, rc::Error> {
        let state = self.state();
        let values = if let Some(units) = NonZero::new(usage.values()) {
            unsafe { state.values.try_hold::<FIRST>() }?;
            Some((retain::Values::new(self), amounts::Units(units)))
        } else {
            None
        };
        let bytes = if let Some(units) = NonZero::new(usage.bytes().get()) {
            unsafe { state.bytes.try_hold::<FIRST>() }?;
            state.bytes.add::<FIRST>(amounts::Units(units));
            Some(retain::Bytes::new(self))
        } else {
            None
        };
        let values = values.map(|(owner, units)| {
            state.values.add::<FIRST>(units);
            owner
        });
        Ok(retain::Held { values, bytes })
    }

    pub(in crate::reply::retain) fn try_share(self) -> Result<Self, rc::Error> {
        self.state().bytes.try_retain()?;
        Ok(self)
    }

    pub(in crate::reply::retain) fn drop_bytes(self) {
        self.refund(self.state().bytes.take_last());
    }

    pub(in crate::reply::retain) fn drop_values(self) {
        self.refund(self.state().values.take_last());
    }

    fn refund<const BYTES: bool>(self, amount: Option<amounts::Units<BYTES>>) {
        let Some(amount) = amount else {
            return;
        };
        self.finish(self.key.return_data(amount));
    }

    fn finish(self, view: tail::raw::View<'arena, Core<'region>, Resident, NonZero<u32>>) {
        let state = self.state();
        if state.queue().is_continue() {
            view.header()
                .released
                .push(view.as_slice(), state.index(), state);
            view.header().lanes.wake(state.lane());
        }
    }

    fn release(self, view: tail::raw::View<'arena, Core<'region>, Resident, NonZero<u32>>) {
        if self.state().leases.release() == rc::Release::Last {
            self.finish(view);
        }
    }
}

const _: [(); size_of::<Storage<'_>>()] = [(); size_of::<usize>()];
const _: [(); size_of::<Key<'_, '_>>()] = [(); size_of::<usize>()];
const _: [(); size_of::<Option<Key<'_, '_>>>()] = [(); size_of::<usize>()];
const _: [(); size_of::<Active<'_, '_>>()] = [(); size_of::<usize>()];
const _: [(); size_of::<LeaseEdge<'_, '_, amounts::Failure>>()] = [(); size_of::<usize>()];
const _: [(); size_of::<Claim<'_, '_, amounts::Failure>>()] = [(); 3 * size_of::<usize>()];

impl<'arena, 'region> Key<'arena, 'region> {
    pub(in crate::reply::retain::pool) fn refund<
        const WAKE: bool,
        A: mem::raw::Amount<3, usize>,
    >(
        self,
        amount: A,
    ) {
        let view = self.return_data(amount);
        if WAKE {
            let state = self.state();
            view.header().lanes.wake_local(state.lane(), state.index());
        }
    }

    pub(in crate::reply) fn try_lease<A: mem::raw::Amount<3, usize>>(
        &self,
        amount: A,
    ) -> Result<Claim<'arena, 'region, A>, rc::Error> {
        let active = unsafe { self.activate::<false>() };
        unsafe { active.state().leases.try_hold::<false>() }?;
        Ok(mem::Lease::open(
            LeaseEdge {
                active,
                amount: PhantomData,
            },
            amount,
        ))
    }

    /// # Safety
    /// FIRST requires the first and only payload extracted from this live entry.
    pub(in crate::reply) unsafe fn try_hold<const FIRST: bool, A: amount::Amount>(
        self,
        amount: amounts::Failure<A>,
    ) -> Result<retain::Held<'arena, 'region>, rc::Error> {
        let usage = amount.usage();
        if usage == usage::Usage::ZERO {
            return Ok(retain::Held {
                bytes: None,
                values: None,
            });
        }
        unsafe { self.activate::<FIRST>().try_hold::<FIRST>(usage) }
    }
}

pub(in crate::reply) struct Resident {
    index: reply::raw::Index,
    lane: cell::Cell<reply::raw::LaneIndex>,
    life: cell::Cell<Life>,
    values: pool::raw::Edges<Option<amounts::Units<false>>>,
    bytes: pool::raw::Edges<Option<amounts::Units<true>>>,
    leases: pool::raw::Edges<()>,
    pub(in crate::reply::retain::pool) next: cell::Cell<u32>,
}

impl Resident {
    fn new(ordinal: u32) -> Self {
        Self {
            // SAFETY: Storage initializes these exact ordinals from its admitted layout extent.
            index: unsafe { depot::raw::Compact::from_raw(ordinal) },
            lane: cell::Cell::new(reply::raw::LaneIndex::ZERO),
            life: cell::Cell::new(Life::Vacant),
            values: pool::raw::Edges::new(None),
            bytes: pool::raw::Edges::new(None),
            leases: pool::raw::Edges::new(()),
            next: cell::Cell::new(u32::MAX),
        }
    }

    pub(in crate::reply::retain::pool) const fn index(&self) -> reply::raw::Index {
        self.index
    }

    pub(in crate::reply) fn lane(&self) -> reply::raw::LaneIndex {
        self.lane.get()
    }

    fn is_held(&self) -> bool {
        self.values.is_active() || self.bytes.is_active() || self.leases.is_active()
    }

    pub(in crate::reply) fn is_vacant(&self) -> bool {
        matches!(self.life.get(), Life::Vacant)
    }

    pub(in crate::reply) fn retire(&self) -> ControlFlow<()> {
        match self.life.get() {
            Life::Vacant => ControlFlow::Continue(()),
            Life::Queued => ControlFlow::Break(()),
            Life::Active | Life::Retired => {
                if self.is_held() {
                    self.life.set(Life::Retired);
                    ControlFlow::Break(())
                } else {
                    self.life.set(Life::Vacant);
                    ControlFlow::Continue(())
                }
            }
        }
    }

    fn queue(&self) -> ControlFlow<()> {
        if !matches!(self.life.get(), Life::Retired) || self.is_held() {
            return ControlFlow::Break(());
        }
        self.life.set(Life::Queued);
        ControlFlow::Continue(())
    }

    fn settle(&self) {
        self.life.set(Life::Vacant);
    }
}

#[derive(Clone, Copy)]
enum Life {
    Vacant,
    Active,
    Retired,
    Queued,
}

const _: [(); size_of::<Life>()] = [(); size_of::<u8>()];
const _: [(); size_of::<Resident>()] = [(); 7 * size_of::<usize>()];
