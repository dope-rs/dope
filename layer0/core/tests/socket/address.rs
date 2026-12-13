use std::{
    ffi::OsStr,
    mem,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6},
    os::unix::ffi::OsStrExt as _,
    path::Path,
};

use dope_core::{
    Backend,
    dope_sys::io::socket::addr::{self, Error, PathError, Peer},
    io::socket,
};
use socket::Prepared as _;

#[test]
fn internet_round_trip() {
    let addrs = [
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 7), 5353)),
        SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 5353, 17, 4)),
    ];
    for addr in addrs {
        assert_eq!(socket::Inet::from(&addr).view().into_std(), Ok(addr));
    }
}

#[test]
fn stream_families() {
    let v4 = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 9);
    let v6 = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 9, 0, 0);
    let v4 = socket::Inet::from(&v4.into()).stream_spec();
    let v6 = socket::Inet::from(&v6.into()).stream_spec();
    assert!(v4 != v6);
    let unix = socket::Unix::from_path(Path::new("/tmp/dope-stream-spec"))
        .expect("bounded Unix address")
        .stream_spec();
    assert!(unix != v4);
    assert!(unix != v6);
}

#[test]
fn path_bounds() {
    const CAPACITY: usize =
        mem::size_of::<libc::sockaddr_un>() - mem::offset_of!(libc::sockaddr_un, sun_path);
    const MAXIMUM: usize = CAPACITY - <Backend as addr::Source>::UNIX_TERMINATED as usize;
    let long = [b'a'; MAXIMUM + 1];
    let path = |bytes| socket::Unix::from_path(Path::new(OsStr::from_bytes(bytes)));

    assert!(matches!(path(b""), Err(PathError::Empty)));
    assert!(matches!(
        path(&long),
        Err(PathError::Length { actual, maximum: MAXIMUM }) if actual == long.len()
    ));
    assert!(matches!(
        path(b"/tmp/dope\0suffix"),
        Err(PathError::Nul { offset: 9 })
    ));

    let full = path(&long[..MAXIMUM]).expect("native path limit");
    let short = path(&long[..MAXIMUM - 1]).expect("shorter path");
    assert!(full == path(&long[..MAXIMUM]).expect("same path"));
    assert!(full != short);
}

#[test]
fn unix_peers() {
    const MAX: usize = mem::size_of::<libc::sockaddr_un>();
    const N: usize = MAX - addr::FAMILY_BYTES;
    const ABSTRACT: bool = <Backend as addr::Source>::UNIX_ABSTRACT;
    let mut extended = [b'x'; N + 1];
    extended[N] = 0;
    let full = Peer::Path(&extended[..N]);
    let long = Err(Error::Storage {
        actual: MAX + 1,
        capacity: MAX,
    });
    for (name, expected) in [
        (&[][..], Ok(Peer::Unnamed)),
        (b"\xffp\0extra", Ok(Peer::Path(b"\xffp"))),
        (&extended[..N], Ok(full)),
        (&extended, if ABSTRACT { Ok(full) } else { long }),
        (&[b'x'; N + 1], long),
        (
            b"\0",
            Ok(if ABSTRACT {
                Peer::Abstract(b"")
            } else {
                Peer::Unnamed
            }),
        ),
        (
            b"\0a\0b\0",
            Ok(if ABSTRACT {
                Peer::Abstract(b"a\0b\0")
            } else {
                Peer::Unnamed
            }),
        ),
    ] {
        let mut storage = addr::Storage::empty();
        let (raw, len) = storage.output_mut();
        let (header, data) = raw.as_mut().split_at_mut(addr::FAMILY_BYTES);
        header[mem::offset_of!(libc::sockaddr_storage, ss_family)..]
            .copy_from_slice(&(libc::AF_UNIX as libc::sa_family_t).to_ne_bytes());
        data[..name.len()].copy_from_slice(name);
        *len = (addr::FAMILY_BYTES + name.len()) as libc::socklen_t;
        assert_eq!(storage.unix::<Backend>(), expected);
    }
}

#[test]
fn unix_errors() {
    let mut storage = addr::Storage::empty();
    let header = addr::FAMILY_BYTES;
    for (actual, error) in [
        (
            header - 1,
            Error::Header {
                actual: header - 1,
                required: header,
            },
        ),
        (
            header,
            Error::Unsupported {
                family: libc::AF_UNSPEC,
                actual: header,
            },
        ),
        (
            addr::CAPACITY + 1,
            Error::Storage {
                actual: addr::CAPACITY + 1,
                capacity: addr::CAPACITY,
            },
        ),
    ] {
        *storage.output_mut().1 = actual as libc::socklen_t;
        assert_eq!(storage.unix::<Backend>(), Err(error));
    }
}
