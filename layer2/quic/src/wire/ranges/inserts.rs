use crate::stream;
use std::ops;

#[derive(Clone, Copy)]
pub(crate) struct Part {
    start: u64,
    compact: u32,
    from: u16,
    len: u16,
}

impl Part {
    pub(super) fn new(offset: u64, range: ops::Range<u64>, compact: u32) -> Self {
        Self {
            start: range.start,
            from: (range.start - offset) as u16,
            len: (range.end - range.start) as u16,
            compact,
        }
    }

    pub(crate) const fn start(self) -> u64 {
        self.start
    }

    pub(crate) fn end(self) -> u64 {
        self.start + u64::from(self.len)
    }

    pub(super) const fn range(self) -> ops::Range<usize> {
        self.from as usize..self.from as usize + self.len as usize
    }

    pub(super) const fn extent(self, layout: stream::Layout) -> stream::Extent {
        let from = match layout {
            stream::Layout::Full => self.from as u32,
            stream::Layout::Compact => self.compact,
        };
        stream::Extent::new(from, from + self.len as u32)
    }

    pub(super) const fn compact_end(self) -> u32 {
        self.compact + self.len as u32
    }
}

const _: () = {
    assert!(usize::BITS >= u32::BITS);
    assert!(crate::wire::ranges::MAX <= u32::MAX as usize / u16::MAX as usize);
    assert!(size_of::<Part>() == 2 * size_of::<u64>());
};
