use std::{
    mem,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6},
    num::NonZero,
};

use addr::{Error, Internet, Storage};
use dope_sys::io::socket::{
    addr,
    route::selector::{Frame, PrefixError, PrefixPlan},
};
use o3::{base::cell::region, buffer::bytes::scope};

#[test]
fn prefix_borrows() {
    let plan = PrefixPlan::fixed::<31, 0xc0, 0x14, 0x16>();
    for first in [0x40, 0x80, 0xc0] {
        let packet = [first];
        region::Seed::scope(&mut (), |seed, ()| {
            let owner = scope::Owner::new(packet.as_slice(), seed);
            assert!(matches!(plan.try_parse(owner.view()), Ok(Frame::Direct)));
        });
        for tag in plan.tags() {
            let mut packet = [0xa5; 32];
            packet[0] = tag;
            packet[31] = first;
            let pointer = packet.as_ptr();
            let body = region::Seed::scope(&mut (), |seed, ()| {
                let owner = scope::Owner::new(packet.as_mut_slice(), seed);
                let Frame::Prefixed {
                    prefix,
                    remaining: tail,
                } = plan.try_parse(owner.view()).expect("valid prefix rejected")
                else {
                    panic!("prefix classified as direct");
                };
                assert_eq!(prefix.as_ptr(), pointer);
                assert_eq!(prefix.len(), 31);
                owner.project(tail)
            });
            assert_eq!(body.as_ptr(), pointer.wrapping_add(31));
            assert_eq!(body, &[first]);
        }
    }
    let mut packet = [0x14; 32];
    for actual in [0, 1, 30, 31] {
        let required = NonZero::new(if actual == 0 { 1 } else { 32 }).expect("nonzero extent");
        rejected(
            plan,
            &packet[..actual],
            PrefixError::Truncated { actual, required },
        );
    }
    rejected(plan, &[0x15], PrefixError::Unknown(0x15));
    for tag in plan.tags() {
        packet[31] = tag;
        rejected(plan, &packet, PrefixError::Nested(tag));
    }
    packet[31] = 0x15;
    rejected(plan, &packet, PrefixError::Inner(0x15));
}

fn rejected(plan: PrefixPlan, packet: &[u8], expected: PrefixError) {
    region::Seed::scope(&mut (), |seed, ()| {
        let owner = scope::Owner::new(packet, seed);
        assert_eq!(plan.try_parse(owner.view()).err(), Some(expected));
    });
}

#[test]
fn inet_raw() {
    let mut buffer = [0xa5; addr::CAPACITY + 2];
    let offset = usize::from((buffer.as_ptr() as usize).is_multiple_of(2));
    let bytes = &mut buffer[offset..][..=addr::CAPACITY];
    let mut storage = Storage::empty();
    let start = mem::offset_of!(libc::sockaddr_storage, ss_family);
    let header = addr::FAMILY_BYTES;
    let family = libc::AF_UNSPEC;
    bytes[start..header].copy_from_slice(&(family as libc::sa_family_t).to_ne_bytes());
    storage.output_mut().0.as_mut()[..header].copy_from_slice(&bytes[..header]);
    check(
        &mut storage,
        bytes,
        Err(Error::Storage {
            actual: bytes.len(),
            capacity: addr::CAPACITY,
        }),
    );
    check(
        &mut storage,
        &bytes[..header],
        Err(Error::Unsupported {
            family,
            actual: header,
        }),
    );

    for expected in [
        SocketAddr::from(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 7), 5353)),
        SocketAddr::from(SocketAddrV6::new(
            Ipv6Addr::new(0x2001, 0xdb8, 1, 2, 3, 4, 5, 6),
            9443,
            17,
            4,
        )),
    ] {
        let (family, required, port) = match expected {
            SocketAddr::V4(value) => {
                assert!(!bytes.as_ptr().cast::<libc::sockaddr_in>().is_aligned());
                let ip = mem::offset_of!(libc::sockaddr_in, sin_addr);
                bytes[ip..ip + 4].copy_from_slice(&value.ip().octets());
                (
                    libc::AF_INET,
                    mem::size_of::<libc::sockaddr_in>(),
                    mem::offset_of!(libc::sockaddr_in, sin_port),
                )
            }
            SocketAddr::V6(value) => {
                assert!(!bytes.as_ptr().cast::<libc::sockaddr_in6>().is_aligned());
                let ip = mem::offset_of!(libc::sockaddr_in6, sin6_addr);
                bytes[ip..ip + 16].copy_from_slice(&value.ip().octets());
                let flow = mem::offset_of!(libc::sockaddr_in6, sin6_flowinfo);
                bytes[flow..flow + 4].copy_from_slice(&value.flowinfo().to_ne_bytes());
                let scope = mem::offset_of!(libc::sockaddr_in6, sin6_scope_id);
                bytes[scope..scope + 4].copy_from_slice(&value.scope_id().to_ne_bytes());
                (
                    libc::AF_INET6,
                    mem::size_of::<libc::sockaddr_in6>(),
                    mem::offset_of!(libc::sockaddr_in6, sin6_port),
                )
            }
        };
        bytes[start..header].copy_from_slice(&(family as libc::sa_family_t).to_ne_bytes());
        bytes[port..port + 2].copy_from_slice(&expected.port().to_be_bytes());
        storage
            .output_mut()
            .0
            .as_mut()
            .copy_from_slice(&bytes[..addr::CAPACITY]);
        if family == libc::AF_INET {
            for actual in [0, header - 1] {
                check(
                    &mut storage,
                    &bytes[..actual],
                    Err(Error::Header {
                        actual,
                        required: header,
                    }),
                );
            }
        }
        for len in [required, addr::CAPACITY] {
            check(&mut storage, &bytes[..len], Ok(expected));
        }
        let actual = required - 1;
        check(
            &mut storage,
            &bytes[..actual],
            Err(Error::Address {
                family,
                actual,
                required,
            }),
        );
    }
}

fn check(storage: &mut Storage, bytes: &[u8], expected: Result<SocketAddr, Error>) {
    assert_eq!(Internet::try_parse(bytes), expected);
    *storage.output_mut().1 = bytes.len() as libc::socklen_t;
    assert_eq!(storage.to_std(), expected);
}
