use std::net;

/// an IPv4 address or an IPv6 /64
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct Peer(net::IpAddr);

impl From<net::IpAddr> for Peer {
    fn from(from: net::IpAddr) -> Self {
        use std::net::Ipv6Addr;
        Self(match from.to_canonical() {
            net::IpAddr::V6(ip) => Ipv6Addr::from_bits(ip.to_bits() >> 64 << 64).into(),
            ip => ip,
        })
    }
}
