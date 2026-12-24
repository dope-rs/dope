use crate::{
    kernel,
    ring::{self, soft},
};
use std::cell;

const HEAD: usize = 64;

/// the kernel's side of an emulated ring, in its own memory
pub struct Rows {
    entries: ring::raw::Plane<ring::raw::Cell, ring::raw::Take>,
    returns: ring::raw::Plane<cell::Cell<ring::raw::Return>, ring::raw::Give>,
    memory: ring::raw::Memory,
}

const fn split(plan: &ring::Plan) -> usize {
    HEAD + plan.entries.bytes::<ring::raw::Cell>()
}

const fn size(plan: &ring::Plan) -> usize {
    split(plan) + plan.returns.bytes::<ring::raw::Return>()
}

impl Rows {
    pub fn open(plan: &ring::Plan) -> Result<(Self, ring::raw::Queues), kernel::Error> {
        Ok(Self::lay(ring::raw::Memory::reserve(size(plan))?, plan))
    }

    /// whether its memory fits this plan
    pub const fn fits(&self, plan: &ring::Plan) -> bool {
        self.memory.fits(size(plan))
    }

    /// reuses the memory of a finished ring of the same size
    pub fn again(self, plan: &ring::Plan) -> Result<(Self, ring::raw::Queues), kernel::Error> {
        if self.fits(plan) {
            Ok(Self::lay(self.memory, plan))
        } else {
            Self::open(plan)
        }
    }

    fn lay(memory: ring::raw::Memory, plan: &ring::Plan) -> (Self, ring::raw::Queues) {
        // SAFETY: four zeroed indices, then both arrays of rows, one plane per side
        let (give, entries, returns, take) = unsafe {
            let base = memory.base();
            base.write_bytes(0, HEAD);
            let [head, tail, first, last] = [0, 4, 8, 12].map(|at| base.add(at).cast());
            let (cells, rows) = (base.add(HEAD).cast(), base.add(split(plan)).cast());
            let (give, entries) = ring::raw::Plane::pair(cells, plan.entries, head, tail);
            let (returns, take) = ring::raw::Plane::pair(rows, plan.returns, first, last);
            (give, entries, returns, take)
        };
        let rows = Self {
            entries,
            returns,
            memory,
        };
        (rows, ring::raw::Queues::new(give, take))
    }

    pub fn answer(&mut self, row: ring::raw::Return) -> Result<(), ring::Full> {
        self.returns.answer(row)?;
        self.returns.publish();
        Ok(())
    }

    /// whether the driver has read every return
    pub fn is_read(&mut self) -> bool {
        self.returns.look();
        self.returns.held() == 0
    }
}

impl Iterator for Rows {
    type Item = soft::Taken;

    fn next(&mut self) -> Option<soft::Taken> {
        use crate::ring::soft::sealed::taken::Taken;
        self.entries.look();
        let value = self.entries.value();
        let entry = self.entries.next()?;
        self.entries.publish();
        Some(Taken::new(entry, value))
    }
}
