use std::{cell, mem};

use o3::base::num::Generation;

use crate::driver::schedule::ready::{self, Kind};

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum Lane {
    First,
    Second,
}

pub(super) struct State<'a> {
    cell: &'a cell::Cell<Kind>,
    epoch: Generation,
    record: ready::Record,
    lane: Option<Lane>,
}

#[must_use = "a vacant queue state must be queued or left vacant"]
pub(super) struct Vacant<'a>(State<'a>);

pub(in crate::driver::schedule::ready) enum Any {}
pub(super) enum Free {}
pub(super) enum Reserved {}
pub(super) enum Dispatch<const STREAM: bool> {}
pub(super) enum Node {}
pub(super) enum Topology {}

impl Lane {
    pub(super) const fn from_bit(second: bool) -> Self {
        if second { Self::Second } else { Self::First }
    }
}

impl<'a> State<'a> {
    pub(super) fn load(node: ready::Resident<'a, Node>) -> Self {
        let cell = node.state();
        let Kind::Node(lane, epoch, record) = cell.get() else {
            unreachable!("node")
        };
        Self {
            cell,
            epoch,
            record,
            lane,
        }
    }

    pub(super) const fn record(&self) -> ready::Record {
        self.record
    }

    pub(super) fn vacant(self) -> Option<Vacant<'a>> {
        self.lane.is_none().then_some(Vacant(self))
    }

    pub(super) fn membership(self) -> (ready::RootIndex, Option<Lane>) {
        (self.record.topology(), self.lane)
    }

    pub(super) fn dequeue(self) -> (Generation, ready::Record) {
        self.cell.set(Kind::Node(None, self.epoch, self.record));
        (self.epoch, self.record)
    }
}

impl Vacant<'_> {
    pub(super) const fn record(&self) -> ready::Record {
        self.0.record
    }

    pub(super) fn queue(self, lane: Lane) {
        let node = self.0;
        node.cell
            .set(Kind::Node(Some(lane), node.epoch, node.record));
    }
}

const _: () = {
    assert!(mem::size_of::<cell::Cell<Kind>>() == 3 * mem::size_of::<u64>());
    assert!(mem::align_of::<cell::Cell<Kind>>() == mem::align_of::<u64>());
};
