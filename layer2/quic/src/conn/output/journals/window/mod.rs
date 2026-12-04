use o3::alloc;
use std::{mem, slice};

use o3::alloc::array;
use o3::depot::capacity::{Count, Reason};

use crate::conn::life::options::capacity;
use crate::conn::{machine::storage, output::journals};
use crate::wire::packet::header;

mod growth;
mod state;

pub(in crate::conn::output::journals) use growth::Growth;

#[repr(transparent)]
pub(in crate::conn::output) struct Window {
    pub(in crate::conn::output::journals) block:
        array::raw::Block<mem::MaybeUninit<journals::Packet>, Count, state::State>,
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
    ) -> Result<Growth<'_>, Reason> {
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
        Ok(Growth {
            window: self,
            spare,
        })
    }

    pub(in crate::conn::output::journals) fn get(&self, pn: u64) -> Option<&journals::Packet> {
        let len = self.len();
        if len == 0 {
            return None;
        }
        let mut left = 0;
        let mut right = len;
        while left < right {
            let middle = left + (right - left) / 2;
            let physical = self
                .block
                .state()
                .physical(self.block.extent().get(), middle);
            let packet = unsafe { &*self.block.as_ptr().add(physical).cast::<journals::Packet>() };
            if packet.pn.get() < pn {
                left = middle + 1;
            } else {
                right = middle;
            }
        }
        if left == len {
            return None;
        }
        let physical = self.block.state().physical(self.block.extent().get(), left);
        let packet = unsafe { &*self.block.as_ptr().add(physical).cast::<journals::Packet>() };
        if packet.pn.get() == pn {
            Some(packet)
        } else {
            None
        }
    }

    pub(in crate::conn::output::journals) fn first(&self) -> Option<&journals::Packet> {
        if self.len() == 0 {
            return None;
        }
        let head = self.block.state().head.get();
        // SAFETY: this nonempty window retains its initialized head, and the
        // returned borrow prevents its removal or backing relocation.
        Some(unsafe { &*self.block.as_ptr().add(head).cast::<journals::Packet>() })
    }

    pub(in crate::conn::output::journals) fn has_room_for(&self, pn: u64, needed: usize) -> bool {
        if needed == 0 {
            return true;
        }
        if needed > self.limit() - self.len() || pn.checked_add((needed - 1) as u64).is_none() {
            return false;
        }
        let Some(last) = self.len().checked_sub(1) else {
            return true;
        };
        let physical = self.block.state().physical(self.block.extent().get(), last);
        unsafe {
            (*self.block.as_ptr().add(physical))
                .assume_init_ref()
                .pn
                .get()
                < pn
        }
    }

    pub(in crate::conn::output::journals) fn values(
        &self,
    ) -> impl Iterator<Item = &journals::Packet> {
        let (head, first, second) = self.block.state().split(self.block.extent().get());
        let pointer = self.block.as_ptr().cast::<journals::Packet>();
        let first = unsafe { slice::from_raw_parts(pointer.add(head), first) };
        let second = unsafe { slice::from_raw_parts(pointer, second) };
        first.iter().chain(second)
    }

    // SAFETY: offset is one original initialized row in this owner's lexical pass.
    pub(super) unsafe fn packet_at(&mut self, offset: usize) -> &mut journals::Packet {
        let physical = self
            .block
            .state()
            .physical(self.block.extent().get(), offset);
        unsafe {
            &mut *self
                .block
                .as_mut_ptr()
                .add(physical)
                .cast::<journals::Packet>()
        }
    }

    // SAFETY: holes count only removed rows already visited in this direction.
    pub(super) unsafe fn retain<const REVERSE: bool>(&mut self, offset: usize, holes: usize) {
        if holes == 0 {
            return;
        }
        let capacity = self.block.extent().get();
        let state = self.block.state();
        let source = state.physical(capacity, offset);
        let target = state.physical(
            capacity,
            if REVERSE {
                offset + holes
            } else {
                offset - holes
            },
        );
        let pointer = self.block.as_mut_ptr();
        unsafe {
            pointer
                .add(target)
                .copy_from_nonoverlapping(pointer.add(source), 1)
        };
    }

    // SAFETY: all removed rows are consumed; every survivor is in its final retained position.
    pub(super) unsafe fn finish<const REVERSE: bool>(
        &mut self,
        len: usize,
        edge: usize,
        holes: usize,
        total: &mut usize,
    ) {
        let removed = edge + holes;
        if removed == 0 {
            return;
        }
        *total -= removed;
        let advance = if REVERSE { holes } else { edge };
        let capacity = self.block.extent().get();
        let state = self.block.state_mut();
        state.len = Count::new((len - removed) as u32);
        if len == removed {
            state.head = Count::EMPTY;
        } else if advance != 0 {
            state.head = Count::new(state.physical(capacity, advance) as u32);
        }
    }
}

const _: () = {
    assert!(size_of::<Window>() == 3 * size_of::<usize>());
    assert!(!mem::needs_drop::<journals::Packet>());
};
