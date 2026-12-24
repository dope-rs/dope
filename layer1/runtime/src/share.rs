use std::{num, ops};

/// the share of one worker
#[derive(Clone, Copy, Debug)]
pub struct Share {
    pub(super) index: usize,
    count: num::NonZeroUsize,
}

impl Share {
    pub const SINGLE: Self = Self::first(num::NonZeroUsize::MIN);

    pub const fn first(count: num::NonZeroUsize) -> Self {
        Self { index: 0, count }
    }

    pub fn all(count: num::NonZeroUsize) -> impl ExactSizeIterator<Item = Self> {
        (0..count.get()).map(move |index| Self { index, count })
    }

    pub fn of(self, total: usize) -> ops::Range<usize> {
        let (low, extra) = (total / self.count, total % self.count);
        let start = self.index * low + self.index.min(extra);
        start..start + low + usize::from(self.index < extra)
    }
}

impl From<Share> for (usize, num::NonZeroUsize) {
    fn from(share: Share) -> Self {
        (share.index, share.count)
    }
}
