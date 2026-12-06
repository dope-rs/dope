use crate::conn;
use std::{mem, ptr};

pub(in crate::conn::wire::crypto::tx) struct Space {
    pub(in crate::conn::wire::crypto::tx) bytes: Vec<u8>,
    pub(in crate::conn::wire::crypto::tx) stored: u64,
    reclaim: usize,
    pub(in crate::conn::wire::crypto::tx) next_unsent: u64,
}

impl Space {
    pub(in crate::conn::wire::crypto::tx) const fn new() -> Self {
        Self {
            bytes: Vec::new(),
            stored: 0,
            reclaim: 0,
            next_unsent: 0,
        }
    }

    /// Appends fit VarInt::MAX; reclaiming and compaction preserve their end.
    pub(in crate::conn::wire::crypto::tx) fn end_offset(&self) -> u64 {
        self.stored + self.bytes.len() as u64
    }

    pub(in crate::conn::wire::crypto::tx) fn index(&self, offset: u64) -> Option<usize> {
        let index = usize::try_from(offset.checked_sub(self.stored)?).ok()?;
        (index <= self.bytes.len()).then_some(index)
    }

    pub(in crate::conn::wire::crypto::tx) fn reclaim_to(
        &mut self,
        epoch: conn::Epoch,
        offset: u64,
    ) {
        let Some(index) = self.index(offset) else {
            return;
        };
        if index < self.reclaim {
            return;
        }
        self.reclaim = index;
        if index == self.bytes.len() {
            if epoch == conn::Epoch::Application {
                self.bytes = Vec::new();
            } else {
                self.bytes.clear();
            }
            self.stored = offset;
            self.reclaim = 0;
        }
    }

    pub(in crate::conn::wire::crypto::tx) fn take(&mut self) -> Vec<u8> {
        let end = self.end_offset();
        self.stored = end;
        self.reclaim = 0;
        self.next_unsent = end;
        mem::take(&mut self.bytes)
    }
    /// Retains the initialized prefix and reclaim index admitted by `index`;
    /// every shortening transition clears that index.
    pub(in crate::conn::wire::crypto::tx) fn compact(&mut self) {
        let start = self.reclaim;
        if start == 0 {
            return;
        }
        let len = self.bytes.len() - start;
        let bytes = self.bytes.as_mut_ptr();
        // SAFETY: reclaim retains this initialized prefix in the same exclusive allocation.
        unsafe {
            ptr::copy(bytes.add(start), bytes, len);
            self.bytes.set_len(len);
        }
        self.stored += start as u64;
        self.reclaim = 0;
    }
}
