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
    alloc,
    alloc::BoxSliceExt as _,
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

pub enum Mode<'d, ID: Identity> {
    Multishot {
        arm: arm::State<'d, <ID as route::Materialize<Accept>>::With>,
        accepting: bool,
    },
    Oneshot(Lanes<'d, ID>),
}

impl<'d, ID: Identity> Mode<'d, ID> {
    pub(super) fn multishot(
        routes: route::Space<'d, <ID as route::Materialize<Accept>>::With>,
        edge: indices::Edge,
    ) -> Self {
        Self::Multishot {
            arm: arm::State::new(routes.bind(edge.slot(), Epoch::INITIAL)),
            accepting: true,
        }
    }

    pub(super) fn try_oneshot(
        routes: route::Space<'d, <ID as route::Materialize<Accept>>::With>,
        edge: indices::Edge,
        cap: u16,
    ) -> Result<Self, alloc::Error> {
        let len = usize::from(cap);
        let mut cursor = LaneId::FIRST;
        let lanes = Box::try_init(len, || {
            let lane = cursor;
            if let Some(next) = lane.next() {
                cursor = next;
            }
            Lane::new(routes.bind(edge.slot(), lane.0))
        })?;
        Ok(Self::Oneshot(Lanes {
            entries: Slots::new(lanes),
            cursor: LaneId::FIRST,
            accepting: true,
        }))
    }
}

impl<'d, ID: Identity> accept::raw::Control<'d, <ID as route::Materialize<Accept>>::With>
    for Mode<'d, ID>
{
    fn is_stopped(&self) -> bool {
        match self {
            Self::Multishot {
                accepting: accept, ..
            } => !*accept,
            Self::Oneshot(lanes) => !lanes.accepting,
        }
    }

    fn is_active(&self) -> bool {
        match self {
            Self::Multishot { arm, .. } => arm.is_live(),
            Self::Oneshot(lanes) => lanes.entries.active() != 0,
        }
    }

    fn stop(&mut self, driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>) {
        match self {
            Self::Multishot {
                arm,
                accepting: accept,
            } => {
                *accept = false;
                arm.stop(driver);
            }
            Self::Oneshot(lanes) => {
                lanes.accepting = false;
                lanes.entries.stop(driver);
            }
        }
    }

    fn finish(&mut self, proof: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>) {
        match self {
            Self::Multishot {
                arm,
                accepting: accept,
            } => {
                arm.finish(proof);
                *accept = false;
            }
            Self::Oneshot(lanes) => {
                lanes.entries.finish(proof);
                lanes.accepting = false;
            }
        }
    }
    fn multishot(
        &mut self,
    ) -> Option<&mut arm::State<'d, <ID as route::Materialize<Accept>>::With>> {
        match self {
            Self::Multishot { arm, .. } => Some(arm),
            Self::Oneshot(_) => None,
        }
    }
    fn progress(
        &self,
        room: capacity::Count,
        retry: bool,
        driver: driver::Reference<'d>,
    ) -> ControlFlow<(), bool> {
        if retry {
            if let Self::Multishot { arm, .. } = self {
                arm.progress()?;
            }
            return ControlFlow::Continue(false);
        }
        match self {
            Self::Multishot {
                arm,
                accepting: open,
            } => {
                if arm.is_live() {
                    return arm.progress();
                }
                if !*open || room == capacity::Count::EMPTY {
                    return ControlFlow::Continue(false);
                }
            }
            Self::Oneshot(lanes) => {
                if !lanes.accepting {
                    return lanes.entries.progress();
                }
                if lanes.demand(room) == 0 {
                    return ControlFlow::Continue(lanes.entries.active() != 0);
                }
            }
        }
        Readiness::from(driver).progress()
    }
}

const _: () = {
    assert!(route::SLOT_MASK >= u16::MAX as u64);
    assert!(std::mem::size_of::<LaneId>() == std::mem::size_of::<Epoch>());
    assert!(std::mem::size_of::<Option<LaneId>>() == std::mem::size_of::<Epoch>());
};
