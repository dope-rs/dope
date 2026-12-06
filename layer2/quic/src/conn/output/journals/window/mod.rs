use o3::alloc;
use std::mem;

use o3::alloc::array;
use o3::depot::capacity::{Count, Reason};

use crate::conn::life::options::capacity;
use crate::conn::{machine::storage, output::journals};
use crate::wire::packet::header;

pub(super) mod raw;
mod state;

#[repr(transparent)]
pub(in crate::conn::output) struct Window {
    block: array::raw::Block<mem::MaybeUninit<journals::Packet>, Count, state::State>,
}

impl Window {
    pub(in crate::conn::output::journals) const fn with_limit(
        limit: capacity::Capacity<capacity::Packet>,
    ) -> Self {
        Self::new(Count::new(limit.as_u32()))
    }

    const fn new(limit: Count) -> Self {
        Self {
            block: array::raw::Block::empty(
                alloc::raw::Empty::EMPTY,
                state::State {
                    head: Count::EMPTY,
                    len: Count::EMPTY,
                    limit,
                },
            ),
        }
    }

    pub(in crate::conn::output::journals) const fn limit(&self) -> usize {
        self.block.state().limit.get()
    }

    pub(in crate::conn::output::journals) const fn len(&self) -> usize {
        self.block.state().len.get()
    }

    pub(in crate::conn::output::journals) const fn resident(&self) -> usize {
        self.block.extent().get() * mem::size_of::<journals::Packet>()
    }

    pub(in crate::conn::output::journals) fn try_grow(
        &mut self,
        pn: header::Number,
    ) -> Result<raw::Growth<'_>, Reason> {
        if !self.has_room_for(pn.get(), 1) {
            return Err(Reason::Full);
        }
        let required = self.len() + 1;
        let resident = self.block.extent().get();
        let spare = if required <= resident {
            None
        } else {
            let plan =
                storage::Plan::geometric(resident, required, self.limit()).ok_or(Reason::Full)?;
            Some(
                array::raw::Block::try_new(Count::new(plan.capacity().get()), ())
                    .map_err(Reason::Allocation)?,
            )
        };
        Ok(raw::Growth {
            window: self,
            spare,
        })
    }

    pub(super) fn since(&self, pn: u64) -> impl Iterator<Item = &journals::Packet> {
        let (front, back) = raw::slices(self);
        let (run, tail) = match back.first() {
            Some(row) if row.pn.get() <= pn => (back, &[][..]),
            _ => (front, back),
        };
        let offset = run.partition_point(|row| row.pn.get() < pn);
        run.iter().skip(offset).chain(tail)
    }

    pub(super) fn has_room_for(&self, pn: u64, needed: usize) -> bool {
        if needed == 0 {
            return true;
        }
        if needed > self.limit() - self.len() || pn.checked_add((needed - 1) as u64).is_none() {
            return false;
        }
        self.values()
            .next_back()
            .is_none_or(|last| last.pn.get() < pn)
    }

    pub(super) fn values(&self) -> impl DoubleEndedIterator<Item = &journals::Packet> {
        let (front, back) = raw::slices(self);
        front.iter().chain(back)
    }

    pub(super) fn retain<const REVERSE: bool, R>(
        &mut self,
        total: &mut usize,
        visit: impl FnOnce(&mut raw::Scan<'_, REVERSE>) -> R,
    ) -> R {
        let mut scan = raw::Scan::new(self);
        let result = visit(&mut scan);
        scan.finish(total);
        result
    }
}

const _: () = {
    assert!(size_of::<Window>() == 3 * size_of::<usize>());
    assert!(!mem::needs_drop::<journals::Packet>());
};
