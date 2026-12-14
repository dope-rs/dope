use std::mem;

use dope_core::driver::route::table;

use crate::{
    ConfigError,
    network::datagram::plan::{Flights, Pending},
};

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(super) struct Count<const FLIGHT: bool>(table::Capacity);

impl<const FLIGHT: bool> Count<FLIGHT> {
    pub(super) const fn into_table(self) -> table::Capacity {
        self.0
    }
}

impl<const FLIGHT: bool> TryFrom<usize> for Count<FLIGHT> {
    type Error = ConfigError;

    fn try_from(actual: usize) -> Result<Self, ConfigError> {
        if actual == 0 {
            return Err(if FLIGHT {
                ConfigError::DatagramFlightZero
            } else {
                ConfigError::DatagramPendingZero
            });
        }
        match table::Capacity::try_from(actual) {
            Ok(cap) => Ok(Self(cap)),
            Err(cause) if FLIGHT => Err(ConfigError::DatagramFlightCapacity(cause)),
            Err(cause) => Err(ConfigError::DatagramPendingCapacity(cause)),
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Pending>() == mem::size_of::<table::Capacity>());
    assert!(mem::align_of::<Pending>() == mem::align_of::<table::Capacity>());
    assert!(mem::size_of::<Flights>() == mem::size_of::<table::Capacity>());
    assert!(mem::align_of::<Flights>() == mem::align_of::<table::Capacity>());
};
