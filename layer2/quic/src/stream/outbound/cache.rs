const SLOTS: usize = 2;
const BYTES: usize = 8 * 1024;

/// Tiny per-connection cache for copied convenience-send allocations.
/// Ownership-transfer sends remain excluded and release at their terminal boundary.
pub(crate) struct BufferCache {
    pub(crate) slots: [Option<Vec<u8>>; SLOTS],
}

impl BufferCache {
    pub(crate) const fn new() -> Self {
        Self {
            slots: [const { None }; SLOTS],
        }
    }

    pub(crate) fn recycle(&mut self, buffer: Vec<u8>) {
        let capacity = buffer.capacity();
        if capacity > BYTES || self.resident() + capacity > BYTES {
            return;
        }
        let Some(slot) = self.slots.iter_mut().find(|slot| slot.is_none()) else {
            return;
        };
        *slot = Some(buffer);
    }

    /// Evicts cached allocations until their complete logical capacity fits
    /// under `maximum`.
    pub(crate) fn trim_to(&mut self, maximum: usize) {
        let [first, second] = &mut self.slots;
        let left = first.as_ref().map_or(0, Vec::capacity);
        let right = second.as_ref().map_or(0, Vec::capacity);
        if left + right <= maximum {
            return;
        }
        let (largest, smallest, rest) = if left > right {
            (first, second, right)
        } else {
            (second, first, left)
        };
        *largest = None;
        if rest > maximum {
            *smallest = None;
        }
    }

    pub(crate) fn resident(&self) -> usize {
        self.slots.iter().flatten().map(Vec::capacity).sum()
    }
}

const _: () = assert!(BYTES <= usize::MAX / SLOTS);
const _: () =
    assert!(std::mem::size_of::<BufferCache>() == SLOTS * std::mem::size_of::<Option<Vec<u8>>>());
