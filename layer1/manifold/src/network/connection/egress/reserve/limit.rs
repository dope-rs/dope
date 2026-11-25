use dope_core::io::transfer;
use o3::buffer::{bytes::bounded::Overflow, storage};

use dope_net::link::egress::{Charge, Geometry, Resident, ResidentOut, Shortage};
use crate::network::connection::egress::NonEmpty;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Transfer(Overflow),
    Resident(ResidentOut),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mismatch {
    Credit(Shortage),
    Empty {
        actual: transfer::NonZero,
    },
    Exact {
        expected: transfer::NonZero,
        actual: transfer::NonZero,
    },
    Maximum {
        maximum: transfer::NonZero,
        actual: transfer::NonZero,
    },
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct Limit {
    wire: Wire,
    resident: Resident,
}

#[derive(Clone, Copy, Debug)]
#[repr(u8)]
enum Wire {
    Empty,
    Open,
}

impl Limit {
    pub(super) const EMPTY: Self = Self {
        wire: Wire::Empty,
        resident: Resident::ZERO,
    };

    pub(super) const fn bounded<const BYTES: usize>(resident: Resident) -> Self {
        const { assert!(BYTES != 0 && BYTES <= transfer::MAX_BYTES) }
        Self {
            wire: Wire::Open,
            resident,
        }
    }

    pub(super) const fn open(resident: Resident) -> Self {
        Self {
            wire: Wire::Open,
            resident,
        }
    }

    pub const fn at_most<const BYTES: usize, const RESIDENT: u32>() -> Self {
        Self::bounded::<BYTES>(Resident::new(RESIDENT))
    }

    pub(crate) const fn proven(geometry: Geometry) -> Self {
        Self {
            wire: Wire::Open,
            resident: geometry.resident(),
        }
    }

    pub fn try_exact(charge: Charge) -> Result<Self, Error> {
        match charge.try_geometry() {
            Ok(geometry) => Ok(Self::proven(geometry)),
            Err(dope_net::link::egress::load::Error::Empty(storage::Zero)) => Ok(Self::EMPTY),
            Err(dope_net::link::egress::load::Error::Transfer(cause)) => Err(Error::Transfer(cause)),
            Err(dope_net::link::egress::load::Error::Resident(cause)) => Err(Error::Resident(cause)),
        }
    }

    pub(super) const fn is_active(self) -> bool {
        !matches!(self.wire, Wire::Empty)
    }

    pub(crate) const fn resident(self) -> Resident {
        self.resident
    }

}

impl<B> From<&NonEmpty<B>> for Limit {
    fn from(load: &NonEmpty<B>) -> Self {
        Self::proven(load.geometry())
    }
}

const _: () = assert!(std::mem::size_of::<Limit>() == 2 * std::mem::size_of::<u32>());
