use crate::reply;
use crate::reply::retain::grant::payload;
use crate::reply::retain::pool::Life;
use o3::mem;
use o3::mem::rc;
use std::cell;
use std::mem::size_of;
pub(super) mod raw;

pub(in crate::reply) struct Resident {
    index: reply::raw::Index,
    pub(super) lane: cell::Cell<reply::raw::LaneIndex>,
    pub(in crate::reply::retain::pool) life: Life,
    pub(in crate::reply::retain::pool) values: raw::Axis<payload::Values>,
    pub(in crate::reply::retain::pool) bytes: raw::Axis<payload::Bytes>,
    pub(in crate::reply::retain::pool) leases: Refs,
    pub(in crate::reply::retain::pool) next: cell::Cell<u32>,
}

impl Resident {
    pub(in crate::reply::retain::pool) fn new(index: reply::raw::Index) -> Self {
        Self {
            index,
            lane: cell::Cell::new(reply::raw::LaneIndex::ZERO),
            life: Life::new(),
            values: raw::Axis::new(),
            bytes: raw::Axis::new(),
            leases: Refs::new(),
            next: cell::Cell::new(u32::MAX),
        }
    }

    pub(in crate::reply::retain::pool) const fn index(&self) -> reply::raw::Index {
        self.index
    }

    pub(in crate::reply) fn lane(&self) -> reply::raw::LaneIndex {
        self.lane.get()
    }

    pub(in crate::reply::retain::pool) fn is_active(&self) -> bool {
        self.values.is_active() || self.bytes.is_active() || self.leases.is_active()
    }
}

const _: [(); size_of::<Resident>()] = [(); 7 * size_of::<usize>()];

#[repr(transparent)]
pub(in crate::reply::retain::pool) struct Refs(mem::raw::Count);

// SAFETY: each embedded owner domain always projects its own unchanged count.
unsafe impl mem::raw::Edge for Refs {
    fn count(&self) -> &mem::raw::Count {
        &self.0
    }
}

impl Refs {
    const fn new() -> Self {
        Self(mem::raw::Count::empty())
    }

    fn is_active(&self) -> bool {
        !mem::raw::Edge::is_empty(self)
    }

    pub(in crate::reply::retain::pool) fn try_hold(&self) -> Result<(), rc::Error> {
        if self.is_active() {
            // SAFETY: this local nonempty domain retains an existing owner;
            // no user code or interleaving can release it during acquisition.
            unsafe { mem::raw::Edge::try_retain(self) }?;
        } else {
            // SAFETY: the owning entry controls this empty local domain until
            // the successful hold publishes its first retained edge.
            unsafe { mem::raw::Edge::activate(self) };
        }
        Ok(())
    }

    pub(in crate::reply::retain::pool) fn release(&self) -> rc::Release {
        // SAFETY: the matching value, byte, or lease owner returns one live edge.
        unsafe { mem::raw::Edge::release(self) }
    }
}

const _: [(); size_of::<Refs>()] = [(); size_of::<u32>()];
