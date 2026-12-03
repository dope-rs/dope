use std::mem::size_of;


#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub struct Amount(u64);

impl Amount {
    const SHIFT: u32 = u32::BITS;

    pub(in crate) const ZERO: Self = Self(0);

    pub(in crate) const fn new(
        entries: dope_net::link::egress::Entries,
        resident: dope_net::link::egress::Resident,
    ) -> Self {
        Self((entries.raw() as u64) << Self::SHIFT | resident.raw() as u64)
    }

    pub(in crate) const fn from_raw(raw: [u32; 2]) -> Self {
        Self::new(dope_net::link::egress::Entries::new(raw[0]), dope_net::link::egress::Resident::new(raw[1]))
    }

    pub(in crate) const fn raw(self) -> [u32; 2] {
        [(self.0 >> Self::SHIFT) as u32, self.0 as u32]
    }

    pub(in crate) const fn entries(self) -> dope_net::link::egress::Entries {
        dope_net::link::egress::Entries::new((self.0 >> Self::SHIFT) as u32)
    }

    pub(in crate) const fn resident(self) -> dope_net::link::egress::Resident {
        dope_net::link::egress::Resident::new(self.0 as u32)
    }

    pub(in crate) const fn checked_sub(
        self,
        removed: Self,
    ) -> Result<Self, dope_net::link::egress::Shortage> {
        Ok(Self::new(
            match self.entries().checked_sub(removed.entries()) {
                Ok(entries) => entries,
                Err(cause) => return Err(dope_net::link::egress::Shortage::Entries(cause)),
            },
            match self.resident().checked_sub(removed.resident()) {
                Ok(resident) => resident,
                Err(cause) => return Err(dope_net::link::egress::Shortage::Resident(cause)),
            },
        ))
    }

}

// SAFETY: both packed u32 components are immutable and cover the complete two-axis amount.
unsafe impl o3::mem::raw::Amount<2, u32> for Amount {
    fn get(self) -> [u32; 2] { self.raw() }
}

const _: () = assert!(size_of::<Amount>() == size_of::<u64>());

