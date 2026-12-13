use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6};

use dope_quic::security::relay::{Key, Reject, Ticket};

#[test]
fn worker_key() {
    let key = Key::try_new().expect("worker entropy");
    let v4 = Ipv4Addr::new(192, 0, 2, 8);
    let v6 = Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 0x1234);
    for original in [
        SocketAddr::from((v4, 12_345)),
        SocketAddr::V6(SocketAddrV6::new(v6, 54_321, 0x1234, 7)),
        SocketAddr::V6(SocketAddrV6::new(v4.to_ipv6_mapped(), 12_345, 9, 11)),
    ] {
        let ticket = key.issue(u32::MAX, original);
        assert_eq!(ticket.as_bytes().len(), 31);
        assert_eq!(ticket.source_index(), u32::MAX);
        let parsed = Ticket::try_from(ticket.as_bytes()).expect("issued format");
        assert_eq!(parsed, ticket);
        assert_eq!(
            key.verify(&parsed, original.ip().to_canonical()),
            Ok(original)
        );
    }
    let rejected = Err(Reject::Authentication);
    let address = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 443, 7, 3));
    let ticket = key.issue(5, address);
    let mut bytes = *ticket.as_bytes();
    for offset in 1..Ticket::LEN {
        bytes[offset] ^= 1;
        let altered = Ticket::try_from(&bytes).expect("altered ticket");
        assert_eq!(key.verify(&altered, address.ip()), rejected);
        bytes[offset] ^= 1;
    }
    let other = Key::try_new().expect("independent worker entropy");
    assert_eq!(other.verify(&ticket, address.ip()), rejected);
    let changed = Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1);
    assert_eq!(key.verify(&ticket, changed.into()), rejected);
    let mut bytes = *key.issue(5, (v4, 443).into()).as_bytes();
    bytes[0] = 0x16;
    let mapped = Ticket::try_from(&bytes).expect("mapped IPv6 substitution");
    assert_eq!(key.verify(&mapped, v4.into()), rejected);

    for input in [&[][..], &[0; 32]] {
        assert_eq!(
            Ticket::try_from(input),
            Err(Reject::Length {
                actual: input.len()
            })
        );
    }
    let mut bytes = [0; Ticket::LEN];
    assert_eq!(Ticket::try_from(&bytes), Err(Reject::Marker(0)));
    bytes[0] = 0x14;
    bytes[10] = 7;
    bytes[14] = 3;
    assert_eq!(
        Ticket::try_from(&bytes),
        Err(Reject::Ipv4 {
            flowinfo: 7,
            scope_id: 3
        })
    );
    bytes[7..15].fill(0);
    let ticket = Ticket::try_from(&bytes).expect("well formed IPv4 ticket");
    let address = IpAddr::V6(Ipv6Addr::LOCALHOST);
    assert_eq!(
        key.verify(&ticket, address),
        Err(Reject::Source {
            marker: 0x14,
            address
        })
    );
}
