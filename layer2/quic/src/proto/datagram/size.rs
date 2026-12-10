use std::num;

use crate::proto::recovery::pmtud::BASE_PMTU;

/// Valid QUIC UDP payload capacity for one receive slot.
#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub(crate) struct Size<const MAX: u64 = { u16::MAX as u64 }>(num::NonZero<u16>);

impl<const MAX: u64> Size<MAX> {
    pub(crate) const MIN: Self = const {
        assert!(BASE_PMTU <= MAX && MAX <= u16::MAX as u64);
        Self(num::NonZero::<u16>::MIN.saturating_add(BASE_PMTU as u16 - 1))
    };

    pub(crate) const fn new(bytes: u64) -> Option<Self> {
        if bytes < Self::MIN.get() as u64 || bytes > MAX {
            return None;
        }
        Some(Self(Self::MIN.0.saturating_add((bytes - BASE_PMTU) as u16)))
    }

    pub(crate) fn cap(self, cap: Size) -> Self {
        Self(self.0.min(cap.0))
    }

    pub(crate) const fn get(self) -> u16 {
        self.0.get()
    }
}

impl<const MAX: u64> From<Size<MAX>> for num::NonZero<u16> {
    fn from(size: Size<MAX>) -> Self {
        size.0
    }
}

const _: () = assert!(std::mem::size_of::<Size>() == std::mem::size_of::<u16>());
const _: () = assert!(std::mem::size_of::<Option<Size>>() == std::mem::size_of::<Size>());
