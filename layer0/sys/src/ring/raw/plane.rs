use crate::ring;
use std::{cell, marker, ptr, sync::atomic};

/// one side of a queue: its rows and its two indices
pub struct Plane<T, S> {
    rows: ptr::NonNull<u8>,
    mask: u32,
    own: ring::raw::Index,
    far: ring::raw::Index,
    at: u32,
    end: u32,
    side: marker::PhantomData<(cell::Cell<T>, S)>,
}

impl<T, S: ring::raw::Side> Plane<T, S> {
    /// # Safety
    ///
    /// `depth` initialized rows, indices at zero, one side of a live ring, used by one thread
    pub unsafe fn new(
        rows: ptr::NonNull<T>,
        depth: ring::Depth,
        own: ring::raw::Index,
        far: ring::raw::Index,
    ) -> Self {
        Self {
            rows: rows.cast(),
            mask: depth.mask(),
            own,
            far,
            at: 0,
            end: if S::GIVES { depth.get().get() } else { 0 },
            side: marker::PhantomData,
        }
    }

    fn row(&self) -> &T {
        let at = (self.at & self.mask) as usize;
        // SAFETY: the depth mask selects one initialized cell of the live mapping
        unsafe { self.rows.cast::<T>().add(at).as_ref() }
    }

    pub(super) const fn step(&mut self) {
        self.at = self.at.wrapping_add(1);
    }

    pub fn look(&mut self) {
        let far = self.far.word().load(atomic::Ordering::Acquire);
        let free = if S::GIVES { self.mask + 1 } else { 0 };
        self.end = far.wrapping_add(free);
    }

    pub fn publish(&mut self) {
        self.own.word().store(self.at, atomic::Ordering::Release);
    }

    pub const fn room(&self) -> u32 {
        self.end.wrapping_sub(self.at)
    }
}

impl<T> Plane<T, ring::raw::Give> {
    /// # Safety
    ///
    /// exclusive initialized rows and two aligned indices at zero, live as long as both planes
    pub unsafe fn pair(
        rows: ptr::NonNull<T>,
        depth: ring::Depth,
        head: ptr::NonNull<atomic::AtomicU32>,
        tail: ptr::NonNull<atomic::AtomicU32>,
    ) -> (Self, Plane<T, ring::raw::Take>) {
        // SAFETY: the sole producer publishes tail and the sole consumer publishes head
        unsafe {
            let head = ring::raw::Index::new(head);
            let tail = ring::raw::Index::new(tail);
            (
                Self::new(rows, depth, tail, head),
                Plane::new(rows, depth, head, tail),
            )
        }
    }

    pub const fn held(&self) -> u32 {
        self.mask + 1 - self.room()
    }

    pub const fn taken(&mut self, count: u32) {
        self.end = self.end.wrapping_add(count);
    }
}

impl Iterator for Plane<ring::raw::Cell, ring::raw::Take> {
    type Item = ring::raw::Entry;

    fn next(&mut self) -> Option<ring::raw::Entry> {
        if self.room() == 0 {
            return None;
        }
        let entry = self.row().0.get();
        self.step();
        Some(entry)
    }
}

impl Plane<ring::raw::Cell, ring::raw::Take> {
    /// the address of the next entry's value, if that is a command with one
    pub fn value(&self) -> u64 {
        self.row().1.get()
    }
}

impl Plane<ring::raw::Cell, ring::raw::Give> {
    pub(super) fn undo(&mut self) -> Option<ring::raw::Entry> {
        if self.held() == 0 {
            return None;
        }
        self.at = self.at.wrapping_sub(1);
        Some(self.row().0.get())
    }

    pub fn push(&mut self, entry: ring::raw::Entry) {
        self.row().0.set(entry);
        self.step();
    }

    pub(super) fn value(&mut self, value: u64) {
        self.row().1.set(value);
    }
}

impl Plane<cell::Cell<ring::raw::Return>, ring::raw::Take> {
    pub(super) const fn count(&self) -> ring::raw::Count {
        ring::raw::Count {
            made: self.end,
            read: self.at,
        }
    }

    pub(super) fn front(&self) -> ring::raw::Return {
        self.row().get()
    }
}

impl Plane<cell::Cell<ring::raw::Return>, ring::raw::Give> {
    pub fn answer(&mut self, row: ring::raw::Return) -> Result<(), ring::Full> {
        if self.room() == 0 {
            self.look();
            if self.room() == 0 {
                return Err(ring::Full);
            }
        }
        self.row().set(row);
        self.step();
        Ok(())
    }
}
