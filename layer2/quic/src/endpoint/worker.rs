use crate::packet;
use std::num;

/// a worker's number and the worker count; the number leads every connection ID it issues
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Worker {
    number: u32,
    count: num::NonZeroU32,
}

impl Worker {
    pub const ONE: Self = Self {
        number: 0,
        count: num::NonZeroU32::MIN,
    };

    pub const fn new(number: u16, count: u16) -> Option<Self> {
        match num::NonZeroU32::new(count as u32) {
            Some(count) if (number as u32) < count.get() => Some(Self {
                number: number as u32,
                count,
            }),
            _ => None,
        }
    }

    pub(super) const fn id(self, random: u64) -> packet::Id {
        packet::Id::new(self.number, random)
    }

    pub(super) const fn is_mine(self, id: packet::Id) -> bool {
        id.worker() % self.count.get() == self.number
    }
}
