/// IPv4 counts per address, mapped or not; IPv6 per /64
#[test]
fn family() {
    use dope_manifold::conn::Peer;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
    let peer = |ip: IpAddr| Peer::from(ip);
    let near = Ipv4Addr::new(1, 2, 3, 4);
    assert_eq!(peer(near.into()), peer(near.to_ipv6_mapped().into()));
    assert_ne!(peer(near.into()), peer(Ipv4Addr::LOCALHOST.into()));
    let far = |third, last| Ipv6Addr::new(0x2001, 0xdb8, 0, third, 0, 0, 9, last);
    assert_eq!(peer(far(0, 1).into()), peer(far(0, 2).into()));
    assert_ne!(peer(far(0, 1).into()), peer(far(1, 1).into()));
}
