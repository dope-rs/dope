use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

use dope_core::io::socket;
use socket::Prepared as _;

#[test]
fn internet_round_trip() {
    let addrs = [
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 7), 5353)),
        SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 5353, 17, 4)),
    ];
    for addr in addrs {
        assert_eq!(socket::Addr::from_std(addr).into_std(), Ok(addr));
    }
}

#[test]
fn stream_families() {
    let v4 = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 9);
    let v6 = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 9, 0, 0);
    let v4 = socket::Inet::from(&v4.into()).stream_spec();
    let v6 = socket::Inet::from(&v6.into()).stream_spec();
    assert!(v4 != v6);
}
