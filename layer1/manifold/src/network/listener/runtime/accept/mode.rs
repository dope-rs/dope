use crate::network::listener::runtime::accept;
use dope_core::driver::{
    self,
    life::{self, finish},
    retained::{
        accept::{Entry, Lane, Readiness, Slots},
        arm,
    },
    route::{self, Identity, indices},
};
use o3::{
    alloc::{self, array},
    base::num::{Step, bounded},
    depot::capacity,
};
use std::ops::ControlFlow;
use {
    dope_core::dope_sys::io::reactor::event::{Report, kind::Accept},
    o3::base::num::Epoch,
};

#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub(in crate::network::listener) struct LaneId(Epoch);

impl LaneId {
    const FIRST: Self = Self(Epoch::INITIAL);

    fn next(self) -> Option<Self> {
        self.0.next().and_then(Self::from_epoch)
    }

    const fn from_epoch(epoch: Epoch) -> Option<Self> {
        if epoch.get().get() - 1 > route::SLOT_MASK {
            None
        } else {
            Some(Self(epoch))
        }
    }

    const fn index(self) -> bounded::raw::U32<0, { route::SLOT_MASK as u32 }> {
        bounded::raw::U32::clamp((self.0.get().get() - 1) as usize)
    }
}

pub struct Lanes<'d, ID: Identity> {
    pub(in crate::network::listener) entries: Slots<'d, <ID as route::Materialize<Accept>>::With>,
    pub(in crate::network::listener) cursor: LaneId,
    pub(in crate::network::listener) accepting: bool,
}

pub(in crate::network::listener) struct Turn<'a, 'd, ID: Identity> {
    pub(in crate::network::listener) ordinal: LaneId,
    pub(in crate::network::listener) lane: Entry<'a, 'd, <ID as route::Materialize<Accept>>::With>,
    pub(in crate::network::listener) cursor: &'a mut LaneId,
}

impl<'d, ID: Identity> Lanes<'d, ID> {
    pub(in crate::network::listener) fn demand(&self, slots: capacity::Count) -> usize {
        slots
            .get()
            .min(self.entries.capacity())
            .saturating_sub(self.entries.active())
    }

    pub(super) fn resolve(&mut self, epoch: Epoch) -> Option<Turn<'_, 'd, ID>> {
        let index = usize::try_from(epoch.get().get() - 1).ok()?;
        let lane = self.entries.get_mut(index)?;
        Some(Turn {
            ordinal: LaneId(epoch),
            lane,
            cursor: &mut self.cursor,
        })
    }

    pub(in crate::network::listener) fn next(&mut self) -> Option<Turn<'_, 'd, ID>> {
        let ordinal = self.cursor;
        let cursor = match ordinal.next() {
            Some(next) if self.contains(next) => next,
            Some(_) | None => LaneId::FIRST,
        };
        self.cursor = cursor;
        let lane = self.entries.get_mut(ordinal.index().into_usize())?;
        Some(Turn {
            ordinal,
            lane,
            cursor: &mut self.cursor,
        })
    }

    fn contains(&self, ordinal: LaneId) -> bool {
        ordinal.index().into_usize() < self.entries.capacity()
    }
}

pub struct Multi<'d, ID: Identity> {
    pub(in crate::network::listener) arm: arm::State<'d, <ID as route::Materialize<Accept>>::With>,
    pub(in crate::network::listener) accepting: bool,
}

pub enum Mode<'d, ID: Identity> {
    Multishot(Multi<'d, ID>),
    Oneshot(Lanes<'d, ID>),
}

impl<'d, ID: Identity> Multi<'d, ID> {
    pub(super) fn new(
        routes: route::Space<'d, <ID as route::Materialize<Accept>>::With>,
        edge: indices::Edge,
    ) -> Self {
        Self {
            arm: arm::State::new(routes.bind(edge.slot(), Epoch::INITIAL)),
            accepting: true,
        }
    }
}

impl<'d, ID: Identity> Lanes<'d, ID> {
    pub(super) fn try_new(
        routes: route::Space<'d, <ID as route::Materialize<Accept>>::With>,
        edge: indices::Edge,
        cap: u16,
    ) -> Result<Self, alloc::Error> {
        let len = usize::from(cap);
        let mut cursor = LaneId::FIRST;
        let mut fill = array::raw::Fill::new(array::raw::Block::try_new(len, ())?);
        let lanes = loop {
            let vacant = match fill.next() {
                ControlFlow::Break(full) => break full.into_boxed(),
                ControlFlow::Continue(vacant) => vacant,
            };
            let lane = cursor;
            if let Some(next) = lane.next() {
                cursor = next;
            }
            fill = vacant.insert(Lane::new(routes.bind(edge.slot(), lane.0)));
        };
        Ok(Self {
            entries: Slots::new(lanes),
            cursor: LaneId::FIRST,
            accepting: true,
        })
    }
}

impl<'d, ID: Identity> accept::Control<'d, <ID as route::Materialize<Accept>>::With>
    for Multi<'d, ID>
{
    fn is_stopped(&self) -> bool {
        !self.accepting
    }

    fn is_active(&self) -> bool {
        self.arm.is_live()
    }

    fn stop(&mut self, driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>) {
        self.accepting = false;
        self.arm.stop(driver);
    }

    fn finish(&mut self, proof: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>) {
        self.arm.finish(proof);
        self.accepting = false;
    }

    fn multishot(
        &mut self,
    ) -> Option<&mut arm::State<'d, <ID as route::Materialize<Accept>>::With>> {
        Some(&mut self.arm)
    }

    fn progress(
        &self,
        room: capacity::Count,
        retry: bool,
        driver: driver::Reference<'d>,
    ) -> ControlFlow<(), bool> {
        if retry {
            self.arm.progress()?;
            return ControlFlow::Continue(false);
        }
        if self.arm.is_live() {
            return self.arm.progress();
        }
        if !self.accepting || room == capacity::Count::EMPTY {
            return ControlFlow::Continue(false);
        }
        Readiness::from(driver).progress()
    }
}

impl<'d, ID: Identity> accept::Control<'d, <ID as route::Materialize<Accept>>::With>
    for Lanes<'d, ID>
{
    fn is_stopped(&self) -> bool {
        !self.accepting
    }

    fn is_active(&self) -> bool {
        self.entries.active() != 0
    }

    fn stop(&mut self, driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>) {
        self.accepting = false;
        self.entries.stop(driver);
    }

    fn finish(&mut self, proof: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>) {
        self.entries.finish(proof);
        self.accepting = false;
    }

    fn multishot(
        &mut self,
    ) -> Option<&mut arm::State<'d, <ID as route::Materialize<Accept>>::With>> {
        None
    }

    fn progress(
        &self,
        room: capacity::Count,
        retry: bool,
        driver: driver::Reference<'d>,
    ) -> ControlFlow<(), bool> {
        if retry {
            return ControlFlow::Continue(false);
        }
        if !self.accepting {
            return self.entries.progress();
        }
        if self.demand(room) == 0 {
            return ControlFlow::Continue(self.entries.active() != 0);
        }
        Readiness::from(driver).progress()
    }
}

impl<'d, ID: Identity> accept::Control<'d, <ID as route::Materialize<Accept>>::With>
    for Mode<'d, ID>
{
    fn is_stopped(&self) -> bool {
        match self {
            Self::Multishot(multi) => multi.is_stopped(),
            Self::Oneshot(lanes) => lanes.is_stopped(),
        }
    }

    fn is_active(&self) -> bool {
        match self {
            Self::Multishot(multi) => multi.is_active(),
            Self::Oneshot(lanes) => lanes.is_active(),
        }
    }

    fn stop(&mut self, driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>) {
        match self {
            Self::Multishot(multi) => multi.stop(driver),
            Self::Oneshot(lanes) => lanes.stop(driver),
        }
    }

    fn finish(&mut self, proof: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>) {
        match self {
            Self::Multishot(multi) => multi.finish(proof),
            Self::Oneshot(lanes) => lanes.finish(proof),
        }
    }

    fn multishot(
        &mut self,
    ) -> Option<&mut arm::State<'d, <ID as route::Materialize<Accept>>::With>> {
        match self {
            Self::Multishot(multi) => multi.multishot(),
            Self::Oneshot(lanes) => lanes.multishot(),
        }
    }

    fn progress(
        &self,
        room: capacity::Count,
        retry: bool,
        driver: driver::Reference<'d>,
    ) -> ControlFlow<(), bool> {
        match self {
            Self::Multishot(multi) => multi.progress(room, retry, driver),
            Self::Oneshot(lanes) => lanes.progress(room, retry, driver),
        }
    }
}

const _: () = {
    assert!(route::SLOT_MASK >= u16::MAX as u64);
    assert!(std::mem::size_of::<LaneId>() == std::mem::size_of::<Epoch>());
    assert!(std::mem::size_of::<Option<LaneId>>() == std::mem::size_of::<Epoch>());
};
