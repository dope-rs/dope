use dope_sys::socket::addr;
use std::net;

#[test]
fn inet() {
    use dope_sys::socket::Domain;
    let v4 = net::SocketAddrV4::new(net::Ipv4Addr::new(127, 0, 0, 7), 5353);
    let v6 = net::SocketAddrV6::new(net::Ipv6Addr::LOCALHOST, 5353, 17, 4);
    for (expected, domain) in [
        (net::SocketAddr::V4(v4), Domain::Inet4),
        (net::SocketAddr::V6(v6), Domain::Inet6),
    ] {
        let address = addr::Internet::from(&expected);
        assert_eq!(address.as_addr().into_std(), Ok(expected));
        assert_eq!(address.into_std(), expected);
        assert!(address.domain() == domain);
    }
}

#[test]
fn nul() {
    use dope_sys::socket::addr::{Path, Unix};
    use o3::proof::outcome::Dearth;

    let mut bytes = [b'x'; Unix::MAX + 1];
    assert!(matches!(
        Unix::native::<true>(&bytes),
        Err(Path::Length(Dearth { need, spare: Unix::MAX })) if need == bytes.len()
    ));
    let path = Unix::native::<false>(&bytes).expect("a name without its zero");
    assert_eq!(&path.as_addr().as_bytes()[addr::HEADER..], &bytes);
    bytes[Unix::MAX] = 0;
    let path = Unix::native::<true>(&bytes[..Unix::MAX]).expect("path and terminator fit");
    assert_eq!(&path.as_addr().as_bytes()[addr::HEADER..], &bytes);
    bytes[7] = 0;
    assert!(matches!(
        Unix::native::<true>(&bytes[..Unix::MAX]),
        Err(Path::Nul { offset: 7 })
    ));
}

#[test]
fn decode() {
    use dope_sys::socket::addr::CAPACITY;
    use libc::{AF_UNSPEC, sa_family_t, sockaddr_storage};
    use std::mem::offset_of;
    let mut buffer = [0xa5; CAPACITY + 2];
    let offset = usize::from((buffer.as_ptr() as usize).is_multiple_of(2));
    let bytes = &mut buffer[offset..][..=CAPACITY];
    let start = offset_of!(sockaddr_storage, ss_family);
    let family = AF_UNSPEC;
    bytes[start..addr::HEADER].copy_from_slice(&(family as sa_family_t).to_ne_bytes());
    check(
        bytes,
        Err(addr::Error::Storage {
            actual: bytes.len(),
            capacity: CAPACITY,
        }),
    );
    check(
        &bytes[..addr::HEADER],
        Err(addr::Error::Family {
            family,
            actual: addr::HEADER,
        }),
    );

    for expected in [
        net::SocketAddr::V4(net::SocketAddrV4::new(
            net::Ipv4Addr::new(192, 0, 2, 7),
            5353,
        )),
        net::SocketAddr::V6(net::SocketAddrV6::new(
            net::Ipv6Addr::new(0x2001, 0xdb8, 1, 2, 3, 4, 5, 6),
            9443,
            17,
            4,
        )),
    ] {
        use libc::AF_INET;
        use std::mem;
        let (family, required, port) = match expected {
            net::SocketAddr::V4(value) => {
                use libc::sockaddr_in;
                assert!(!bytes.as_ptr().cast::<sockaddr_in>().is_aligned());
                let ip = offset_of!(sockaddr_in, sin_addr);
                bytes[ip..ip + 4].copy_from_slice(&value.ip().octets());
                (
                    AF_INET,
                    mem::size_of::<sockaddr_in>(),
                    offset_of!(sockaddr_in, sin_port),
                )
            }
            net::SocketAddr::V6(value) => {
                use libc::{AF_INET6, sockaddr_in6};
                assert!(!bytes.as_ptr().cast::<sockaddr_in6>().is_aligned());
                let ip = offset_of!(sockaddr_in6, sin6_addr);
                bytes[ip..ip + 16].copy_from_slice(&value.ip().octets());
                let flow = offset_of!(sockaddr_in6, sin6_flowinfo);
                bytes[flow..flow + 4].copy_from_slice(&value.flowinfo().to_ne_bytes());
                let scope = offset_of!(sockaddr_in6, sin6_scope_id);
                bytes[scope..scope + 4].copy_from_slice(&value.scope_id().to_ne_bytes());
                (
                    AF_INET6,
                    mem::size_of::<sockaddr_in6>(),
                    offset_of!(sockaddr_in6, sin6_port),
                )
            }
        };
        bytes[start..addr::HEADER].copy_from_slice(&(family as sa_family_t).to_ne_bytes());
        bytes[port..port + 2].copy_from_slice(&expected.port().to_be_bytes());
        if family == AF_INET {
            for actual in [0, addr::HEADER - 1] {
                check(
                    &bytes[..actual],
                    Err(addr::Error::Header {
                        actual,
                        required: addr::HEADER,
                    }),
                );
            }
        }
        let short = addr::Error::Address {
            family,
            actual: required - 1,
            required,
        };
        for (actual, peer) in [
            (required, Ok(expected)),
            (CAPACITY, Ok(expected)),
            (required - 1, Err(short)),
        ] {
            check(&bytes[..actual], peer);
        }
    }
}

fn check(bytes: &[u8], expected: Result<net::SocketAddr, addr::Error>) {
    let address = addr::Internet::parse(bytes);
    assert_eq!(
        address,
        expected
            .as_ref()
            .map(addr::Internet::from)
            .map_err(Clone::clone)
    );
    assert_eq!(address.map(addr::Internet::into_std), expected);
}
