use std::{
    ffi::OsStr,
    mem,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6},
    os::unix::ffi::OsStrExt as _,
    path::Path,
};

use dope_core::{
    Backend,
    dope_sys::io::socket::addr::{self, PathError},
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
    let unix = socket::Unix::from_path(Path::new("/tmp/dope-stream-spec"))
        .expect("bounded Unix address")
        .stream_spec();
    assert!(unix != v4);
    assert!(unix != v6);
}

#[test]
fn path_bounds() {
    let capacity = mem::size_of::<libc::sockaddr_un>() - mem::offset_of!(libc::sockaddr_un, sun_path);
    let maximum = capacity - usize::from(<Backend as addr::Source>::UNIX_TERMINATED);
    let long = vec![b'a'; maximum + 1];
    let path = |bytes| socket::Unix::from_path(Path::new(OsStr::from_bytes(bytes)));

    assert!(matches!(path(b""), Err(PathError::Empty)));
    assert!(matches!(
        path(&long),
        Err(PathError::Length { actual, maximum: limit })
            if actual == maximum + 1 && limit == maximum
    ));
    assert!(matches!(
        path(b"/tmp/dope\0suffix"),
        Err(PathError::Nul { offset: 9 })
    ));

    let full = path(&long[..maximum]).expect("native path limit");
    let short = path(&long[..maximum - 1]).expect("shorter path");
    assert!(full == path(&long[..maximum]).expect("same path"));
    assert!(full != short);
}
