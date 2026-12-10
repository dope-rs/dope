use std::net;

use dope::manifold::service::{self, address::Set};
use o3::depot::array;

use crate::query::family;

pub(crate) enum Addresses<const N: usize> {
    Four(Set<net::Ipv4Addr, N>),
    Six(Set<net::Ipv6Addr, N>),
}

impl<const N: usize> Addresses<N> {
    pub(crate) const VALID: () = {
        assert!(N != 0, "DNS address capacity must be nonzero");
        assert!(
            N <= service::MAX_ENDPOINTS,
            "DNS address capacity exceeds the service endpoint ceiling"
        );
    };

    pub(crate) fn new(version: family::Version) -> Self {
        let () = Self::VALID;
        match version {
            family::Version::Four => Self::Four(Set::default()),
            family::Version::Six => Self::Six(Set::default()),
        }
    }

    pub(crate) fn try_insert(
        &mut self,
        data: &[u8],
    ) -> Result<Result<(), array::Error>, family::Error> {
        match self {
            Self::Four(set) => Ok(set.try_insert(net::Ipv4Addr::from(
                family::Version::Four.octets::<4>(data)?,
            ))),
            Self::Six(set) => Ok(set.try_insert(net::Ipv6Addr::from(
                family::Version::Six.octets::<16>(data)?,
            ))),
        }
    }

    pub(crate) fn try_concat(
        &self,
        other: Option<&Self>,
    ) -> Result<Set<net::IpAddr, N>, array::Error> {
        match (self, other) {
            (Self::Four(set), None) => Set::try_join(Some(set), None),
            (Self::Six(set), None) => Set::try_join(None, Some(set)),
            (Self::Four(four), Some(Self::Six(six))) => Set::try_join(Some(four), Some(six)),
            _ => unreachable!("family"),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        match self {
            Self::Four(set) => set.as_slice().is_empty(),
            Self::Six(set) => set.as_slice().is_empty(),
        }
    }
}
