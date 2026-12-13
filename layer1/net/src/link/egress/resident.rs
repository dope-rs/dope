use crate::link::egress::{self, lane};
use o3::buffer::segments::assembly::Overflow;

/// Exact resident-byte credit independent of metadata-entry credit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(transparent)]
pub struct Resident(u32);

impl Resident {
    pub const ZERO: Self = Self(0);

    pub const fn new(bytes: u32) -> Self {
        Self(bytes)
    }

    pub const fn into_raw(self) -> usize {
        self.0 as usize
    }

    pub const fn raw(self) -> u32 {
        self.0
    }

    pub const fn floor(self, lanes: lane::Capacity) -> Self {
        Self(self.0 / lanes.position().get())
    }

    pub const fn checked_add(self, added: Self) -> Result<Self, Overflow<Self>> {
        match self.0.checked_add(added.0) {
            Some(total) => Ok(Self(total)),
            None => Err(Overflow {
                current: self,
                added,
            }),
        }
    }
}

impl TryFrom<usize> for Resident {
    type Error = egress::ResidentOut;

    fn try_from(bytes: usize) -> Result<Self, Self::Error> {
        if bytes > u32::MAX as usize {
            return Err(egress::ResidentOut {
                actual: egress::ResidentSize::new(bytes),
            });
        }
        Ok(Self(bytes as u32))
    }
}
