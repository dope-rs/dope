use crate::socket::{self, addr};
use o3::proof::range;
use std::{net, num};

type Len = range::Fitted<num::NonZeroU32, range::Degree<{ addr::V6 }>>;
const IPV4: Len = Len::fixed::<{ addr::V4 as u64 }>();
const IPV6: Len = Len::fixed::<{ addr::V6 as u64 }>();

/// an IPv4 or IPv6 address with its native length
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(C)]
pub struct Internet {
    bytes: [u8; addr::V6],
    len: Len,
}

impl Internet {
    pub fn parse(bytes: &[u8]) -> Result<Self, addr::Error> {
        use crate::socket::addr::CAPACITY;
        use o3::proof::{outcome::Dearth, range::Slice};
        match Slice::<CAPACITY>::try_new(bytes) {
            Ok(packet) => Self::packet(packet.bytes()),
            Err(Dearth { need, spare }) => Err(addr::Error::Storage {
                actual: need,
                capacity: spare,
            }),
        }
    }

    fn packet(bytes: &[u8]) -> Result<Self, addr::Error> {
        use crate::socket::addr::Inet;
        let (bytes, len) = match Inet::read(bytes)? {
            Inet::Four(v4) => {
                let mut raw = [0; addr::V6];
                raw[..8].copy_from_slice(&v4[..8]);
                (raw, IPV4)
            }
            Inet::Six(v6) => (*v6, IPV6),
        };
        Ok(Self::native(bytes, len))
    }

    fn native(mut bytes: [u8; addr::V6], len: Len) -> Self {
        if addr::FAMILY != 0 {
            bytes[0] = len.fit::<u8, range::Degree<{ addr::V6 }>>().get();
        }
        Self { bytes, len }
    }

    pub fn into_std(self) -> net::SocketAddr {
        if self.len == IPV4 {
            use crate::socket::addr::ipv4;
            ipv4(&self.bytes)
        } else {
            use crate::socket::addr::ipv6;
            ipv6(&self.bytes)
        }
    }

    pub fn as_addr(&self) -> socket::Addr<'_> {
        socket::Addr::new(&self.bytes, self.len)
    }

    pub fn domain(&self) -> socket::Domain {
        if self.len == IPV4 {
            socket::Domain::Inet4
        } else {
            socket::Domain::Inet6
        }
    }

    fn header(domain: socket::Domain, port: u16) -> [u8; addr::V6] {
        use crate::socket::addr::family;
        let mut bytes = family(domain);
        bytes[2..4].copy_from_slice(&port.to_be_bytes());
        bytes
    }

    fn v4(address: &net::SocketAddrV4) -> Self {
        let mut bytes = Self::header(socket::Domain::Inet4, address.port());
        bytes[4..8].copy_from_slice(&address.ip().octets());
        Self::native(bytes, IPV4)
    }

    fn v6(address: &net::SocketAddrV6) -> Self {
        let mut bytes = Self::header(socket::Domain::Inet6, address.port());
        bytes[4..8].copy_from_slice(&address.flowinfo().to_ne_bytes());
        bytes[8..24].copy_from_slice(&address.ip().octets());
        bytes[24..28].copy_from_slice(&address.scope_id().to_ne_bytes());
        Self::native(bytes, IPV6)
    }
}

impl From<&net::SocketAddr> for Internet {
    fn from(address: &net::SocketAddr) -> Self {
        match address {
            net::SocketAddr::V4(v) => Self::v4(v),
            net::SocketAddr::V6(v) => Self::v6(v),
        }
    }
}

const _: () = {
    use libc::{sockaddr_in, sockaddr_in6};
    use std::mem::offset_of;
    assert!(align_of::<Internet>() >= align_of::<sockaddr_in6>());
    assert!(offset_of!(sockaddr_in, sin_family) == addr::FAMILY);
    assert!(offset_of!(sockaddr_in6, sin6_family) == addr::FAMILY);
    assert!(offset_of!(sockaddr_in, sin_port) == 2);
    assert!(offset_of!(sockaddr_in, sin_addr) == 4);
    assert!(offset_of!(sockaddr_in6, sin6_port) == 2);
    assert!(offset_of!(sockaddr_in6, sin6_flowinfo) == 4);
    assert!(offset_of!(sockaddr_in6, sin6_addr) == 8);
    assert!(offset_of!(sockaddr_in6, sin6_scope_id) == 24);
    assert!(size_of::<Internet>() <= 32);
};
