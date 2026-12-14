use dope_core::driver::route::{
    Identity, indices,
    table::{self, conn::Capacity},
};
use dope_net::link::egress::data;

use crate::client::side::registry;

pub(in crate::client) enum Start {
    Started,
    InProgress,
}

#[derive(Clone, Copy)]
pub(super) enum Step {
    Intake,
    Lane(indices::SlotIndex),
}

#[derive(Clone, Copy)]
pub(super) enum Primary {
    Done,
    Lane(indices::SlotIndex),
}

pub(in crate::client) enum State {
    Open,
    Draining(Cursor),
    Done,
}

pub(in crate::client) struct Cursor {
    lane: Option<indices::SlotIndex>,
    next: Next,
}

#[derive(Clone, Copy)]
enum Next {
    Intake,
    Lane,
}

impl Cursor {
    fn take(&mut self, cap: Capacity) -> Option<indices::SlotIndex> {
        let lane = self.lane?;
        self.lane = table::Capacity::from(cap).next(lane);
        Some(lane)
    }
}

impl State {
    pub(in crate::client) const fn new() -> Self {
        Self::Open
    }

    pub(in crate::client) fn begin(&mut self) -> Start {
        if !matches!(self, Self::Open) {
            return Start::InProgress;
        }
        *self = Self::Draining(Cursor {
            lane: Some(indices::SlotIndex::ZERO),
            next: Next::Intake,
        });
        Start::Started
    }

    pub(in crate::client) const fn is_open(&self) -> bool {
        matches!(self, Self::Open)
    }

    pub(in crate::client) const fn is_draining(&self) -> bool {
        matches!(self, Self::Draining(_))
    }

    pub(super) fn step<'d, I: data::StableOwner<'d> + 'd, ID: Identity + 'd>(
        &mut self,
        registry: &registry::Table<'d, I, ID>,
        cap: Capacity,
    ) -> Option<Step> {
        let Self::Draining(cursor) = self else {
            return None;
        };
        if (matches!(cursor.next, Next::Intake) || cursor.lane.is_none())
            && let registry::Rejection::Settled = registry.reject()
        {
            cursor.next = Next::Lane;
            return Some(Step::Intake);
        }
        let Some(lane) = cursor.take(cap) else {
            *self = Self::Done;
            return None;
        };
        cursor.next = Next::Intake;
        Some(Step::Lane(lane))
    }

    pub(super) fn next_lane(&mut self, cap: Capacity) -> Option<Primary> {
        let Self::Draining(cursor) = self else {
            return None;
        };
        Some(match cursor.take(cap) {
            Some(lane) => Primary::Lane(lane),
            None => {
                *self = Self::Done;
                Primary::Done
            }
        })
    }
}

const _: () = assert!(
    std::mem::size_of::<Option<indices::SlotIndex>>() == std::mem::size_of::<indices::SlotIndex>()
);
const _: () = assert!(std::mem::size_of::<State>() == 2 * std::mem::size_of::<u32>());
