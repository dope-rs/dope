use dope_core::driver::{
    self,
    life::finish,
    retained::{
        accept::{Entry, Lane, Slots},
        arm,
    },
    route::{self, Identity, indices, kind::Accept},
};
use o3::{
    alloc,
    alloc::BoxSliceExt as _,
    base::num::bounded,
    depot::{arena::slab::external::Generation as _, capacity},
};

#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub(in crate::network::listener) struct LaneId(route::Epoch);

impl LaneId {
    const FIRST: Self = Self(route::Epoch::INITIAL);

    fn next(self) -> Option<Self> {
        self.0.next().and_then(Self::from_epoch)
    }

    const fn from_epoch(epoch: route::Epoch) -> Option<Self> {
        if epoch.get().get() - 1 > route::SLOT_MASK {
            None
        } else {
            Some(Self(epoch))
        }
    }

    const fn index(self) -> bounded::U32<0, { route::SLOT_MASK as u32 }> {
        bounded::U32::clamp((self.0.get().get() - 1) as usize)
    }
}

pub(in crate::network::listener) struct Lanes<'d, ID: Identity> {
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
            .min(self.entries.len())
            .saturating_sub(self.entries.active())
    }

    pub(super) fn resolve(&mut self, epoch: route::Epoch) -> Option<Turn<'_, 'd, ID>> {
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
        ordinal.index().into_usize() < self.entries.len()
    }
}

pub(in crate::network::listener) enum Mode<'d, ID: Identity> {
    Multishot {
        arm: arm::raw::State<'d, <ID as route::Materialize<Accept>>::With>,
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
            arm: arm::raw::State::new(routes.bind(edge.slot(), route::Epoch::INITIAL)),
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

    pub(in crate::network::listener) fn is_stopped(&self) -> bool {
        match self {
            Self::Multishot { accepting, .. } => !*accepting,
            Self::Oneshot(lanes) => !lanes.accepting,
        }
    }

    pub(super) fn in_flight(&self) -> usize {
        match self {
            Self::Multishot { arm, .. } => usize::from(arm.is_live()),
            Self::Oneshot(lanes) => lanes.entries.active(),
        }
    }

    pub(super) fn stop(&mut self, driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>) {
        match self {
            Self::Multishot { arm, accepting } => {
                *accepting = false;
                arm.stop(driver);
            }
            Self::Oneshot(lanes) => {
                lanes.accepting = false;
                lanes.entries.stop(driver);
            }
        }
    }

    pub(super) fn finish(&mut self, proof: &mut finish::Finish<'_, 'd, impl dope_core::io::Report>) {
        match self {
            Self::Multishot { arm, accepting } => {
                arm.finish(proof);
                *accepting = false;
            }
            Self::Oneshot(lanes) => {
                lanes.entries.finish(proof);
                lanes.accepting = false;
            }
        }
    }
}

const _: () = {
    assert!(route::SLOT_MASK >= u16::MAX as u64);
    assert!(std::mem::size_of::<LaneId>() == std::mem::size_of::<route::Epoch>());
    assert!(std::mem::size_of::<Option<LaneId>>() == std::mem::size_of::<route::Epoch>());
};
