use crate::conn::output::journals;
use o3::{alloc::array, depot::capacity::Count};
use std::{mem, slice};

#[must_use]
pub(in crate::conn::output::journals) struct Growth<'a> {
    pub(super) window: &'a mut journals::Window,
    pub(super) spare: Option<array::raw::Block<mem::MaybeUninit<journals::Packet>, Count>>,
}

impl Growth<'_> {
    pub(in crate::conn::output::journals) fn commit(self) {
        let Self { window, spare } = self;
        let Some(spare) = spare else {
            return;
        };
        let (head, first, second) = window.block.state().split(window.block.extent().get());
        // SAFETY: try_grow retains this exact window and admits both disjoint runs.
        unsafe {
            window
                .block
                .relocate(spare, [(head, 0, first), (0, first, second)]);
        }
        window.block.state_mut().head = Count::EMPTY;
    }
}

const _: () = assert!(size_of::<Growth<'_>>() == 3 * size_of::<usize>());

/// # Safety
/// The frozen transmission holds one admitted vacant tail until the count is published.
pub(in crate::conn::output::journals) unsafe fn tail(
    window: &mut journals::Window,
    packet: journals::Packet,
) -> (&mut journals::Packet, &mut Count) {
    let capacity = window.block.extent().get();
    let state = window.block.state();
    let index = state.physical(capacity, state.len.get());
    let ptr = window.block.as_mut_ptr();
    // SAFETY: admission reserved this slot in the allocation, disjoint from its resident header.
    let row = unsafe { (*ptr.add(index)).write(packet) };
    (row, &mut window.block.state_mut().len)
}

pub(super) fn slices(window: &journals::Window) -> (&[journals::Packet], &[journals::Packet]) {
    let (head, first, second) = window.block.state().split(window.block.extent().get());
    let ptr = window.block.as_ptr().cast::<journals::Packet>();
    // SAFETY: these are the two initialized runs published by this window's owner.
    unsafe {
        (
            slice::from_raw_parts(ptr.add(head), first),
            slice::from_raw_parts(ptr, second),
        )
    }
}

pub(in crate::conn::output::journals) fn edge<const LAST: bool>(
    window: &journals::Window,
) -> Option<&journals::Packet> {
    let state = window.block.state();
    let last = state.len.get().checked_sub(1)?;
    let index = if LAST {
        state.physical(window.block.extent().get(), last)
    } else {
        state.head.get()
    };
    // SAFETY: both ends of the borrowed, nonempty window are initialized.
    Some(unsafe { (*window.block.as_ptr().add(index)).assume_init_ref() })
}

pub(in crate::conn::output::journals) struct Scan<'a, const REVERSE: bool> {
    window: &'a mut journals::Window,
    len: usize,
    step: usize,
    edge: usize,
    holes: usize,
}

pub(in crate::conn::output::journals) struct Row<'s, 'a, const REVERSE: bool> {
    scan: &'s mut Scan<'a, REVERSE>,
    packet: *mut mem::MaybeUninit<journals::Packet>,
}

impl<'a, const REVERSE: bool> Scan<'a, REVERSE> {
    pub(super) fn new(window: &'a mut journals::Window) -> Self {
        Self {
            len: window.len(),
            window,
            step: 0,
            edge: 0,
            holes: 0,
        }
    }

    pub(in crate::conn::output::journals) fn next(&mut self) -> Option<Row<'_, 'a, REVERSE>> {
        if self.step == self.len {
            return None;
        }
        let packet = self.slot(self.offset(self.step));
        Some(Row { scan: self, packet })
    }

    fn offset(&self, step: usize) -> usize {
        if REVERSE { self.len - 1 - step } else { step }
    }

    fn slot(&mut self, offset: usize) -> *mut mem::MaybeUninit<journals::Packet> {
        let capacity = self.window.block.extent().get();
        let index = self.window.block.state().physical(capacity, offset);
        // SAFETY: offset is an original row or the vacant destination of one of its survivors.
        unsafe { self.window.block.as_mut_ptr().add(index) }
    }

    fn keep(&mut self, packet: *mut mem::MaybeUninit<journals::Packet>, offset: usize) {
        let target = if REVERSE {
            offset + self.holes
        } else {
            offset - self.holes
        };
        let target = self.slot(target);
        // SAFETY: distinct original slots and an earlier removal give the sole retained position.
        unsafe { target.copy_from_nonoverlapping(packet, 1) };
    }

    pub(super) fn finish(mut self, total: &mut usize) {
        let kept = self.step - self.edge - self.holes;
        let pending = self.len - self.step;
        let compact = self.holes != 0 && kept < pending;
        if self.holes != 0 {
            if compact {
                for step in (self.edge..self.edge + kept).rev() {
                    let offset = self.offset(step) + if REVERSE { self.holes } else { 0 };
                    let target = if REVERSE {
                        offset - self.holes
                    } else {
                        offset + self.holes
                    };
                    let packet = self.slot(offset);
                    let target = self.slot(target);
                    // SAFETY: reverse iteration moves the packed survivors into the adjacent holes.
                    unsafe { target.copy_from_nonoverlapping(packet, 1) };
                }
            } else {
                for step in self.step..self.len {
                    let offset = self.offset(step);
                    let packet = self.slot(offset);
                    self.keep(packet, offset);
                }
            }
        }
        let removed = self.edge + self.holes;
        if removed == 0 {
            return;
        }
        *total -= removed;
        let advance = if compact {
            if REVERSE { 0 } else { removed }
        } else if REVERSE {
            self.holes
        } else {
            self.edge
        };
        let capacity = self.window.block.extent().get();
        let state = self.window.block.state_mut();
        state.len = Count::new((self.len - removed) as u32);
        if self.len == removed {
            state.head = Count::EMPTY;
        } else if advance != 0 {
            state.head = Count::new(state.physical(capacity, advance) as u32);
        }
    }
}

impl<'s, const REVERSE: bool> Row<'s, '_, REVERSE> {
    pub(in crate::conn::output::journals) fn packet(&mut self) -> &mut journals::Packet {
        // SAFETY: this Row exclusively borrows the cursor at an initialized, unvisited packet.
        unsafe { (*self.packet).assume_init_mut() }
    }

    pub(in crate::conn::output::journals) fn keep(self) {
        if self.scan.holes != 0 {
            self.scan
                .keep(self.packet, self.scan.offset(self.scan.step));
        }
        self.scan.step += 1;
    }

    pub(in crate::conn::output::journals) fn remove(self) -> &'s mut journals::Packet {
        if self.scan.step == self.scan.edge {
            self.scan.edge += 1;
        } else {
            self.scan.holes += 1;
        }
        self.scan.step += 1;
        // SAFETY: the exclusive row borrow lasts through removal and precedes any later compaction.
        unsafe { (*self.packet).assume_init_mut() }
    }
}
