use dope_net::link::egress::{Credit, Entries, Resident, Shortage};
use std::mem::size_of;

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub struct Amount(u64);

impl Amount {
    const SHIFT: u32 = u32::BITS;

    pub(crate) const ZERO: Self = Self(0);

    pub(crate) const fn new(entries: Entries, resident: Resident) -> Self {
        Self((entries.raw() as u64) << Self::SHIFT | resident.raw() as u64)
    }

    pub(crate) const fn from_raw(raw: [u32; 2]) -> Self {
        Self::new(Entries::new(raw[0]), Resident::new(raw[1]))
    }

    pub(crate) const fn entries(self) -> Entries {
        Entries::new((self.0 >> Self::SHIFT) as u32)
    }

    pub(crate) const fn resident(self) -> Resident {
        Resident::new(self.0 as u32)
    }

    pub(super) const fn components(self) -> [u32; 2] {
        [self.entries().raw(), self.resident().raw()]
    }

    pub(crate) const fn checked_sub(self, removed: Self) -> Result<Self, Shortage> {
        Ok(Self::new(
            match self.entries().checked_sub(removed.entries()) {
                Ok(entries) => entries,
                Err(cause) => return Err(Shortage::Entries(cause)),
            },
            match self.resident().checked_sub(removed.resident()) {
                Ok(resident) => resident,
                Err(cause) => return Err(Shortage::Resident(cause)),
            },
        ))
    }
}

impl From<Amount> for Credit {
    fn from(amount: Amount) -> Self {
        Self::new(amount.entries(), amount.resident())
    }
}

const _: () = assert!(size_of::<Amount>() == size_of::<u64>());
