use std::net;

use crate::wire::records;

pub(crate) trait Address: Into<net::IpAddr> {
    const VERSION: Version;

    fn try_decode(data: &[u8]) -> Result<Self, Error>;
}

impl Address for net::Ipv4Addr {
    const VERSION: Version = Version::Four;

    fn try_decode(data: &[u8]) -> Result<Self, Error> {
        Version::Four.octets::<4>(data).map(Self::from)
    }
}

impl Address for net::Ipv6Addr {
    const VERSION: Version = Version::Six;

    fn try_decode(data: &[u8]) -> Result<Self, Error> {
        Version::Six.octets::<16>(data).map(Self::from)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Version {
    Four = 0,
    Six = 1,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Error {
    pub version: Version,
    pub actual: usize,
    pub expected: usize,
}

impl Version {
    pub(crate) const ALL: [Self; 2] = [Self::Four, Self::Six];
    pub(crate) const COUNT: usize = Self::ALL.len();

    pub(crate) const fn kind(self) -> records::Kind {
        match self {
            Self::Four => records::Kind::A,
            Self::Six => records::Kind::AAAA,
        }
    }

    pub(crate) fn octets<const N: usize>(self, data: &[u8]) -> Result<[u8; N], Error> {
        match data.try_into() {
            Ok(bytes) => Ok(bytes),
            Err(_) => Err(Error {
                version: self,
                actual: data.len(),
                expected: N,
            }),
        }
    }

    pub(crate) const fn from_bit(bit: u16) -> Self {
        if bit == 0 { Self::Four } else { Self::Six }
    }
}
