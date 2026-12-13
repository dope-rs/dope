use std::{io, net, os::fd::AsFd as _};

use dope_core::{Backend, Errno, io::socket};
use dope_sys::io::{fd::Fd as _, socket::Socket as _};
use dope_test::harness::Native as _;

#[test]
fn connect_retains_errno() {
    let pipe = io::pipe().expect("pipe");
    for ip in [
        net::IpAddr::V4(net::Ipv4Addr::LOCALHOST),
        net::IpAddr::V6(net::Ipv6Addr::LOCALHOST),
    ] {
        let address = socket::Inet::from(&net::SocketAddr::new(ip, 0));
        let result = address.try_connect(pipe.0.as_fd());
        assert_eq!(Backend::close_bad(), -1);
        assert!(matches!(result, Err(error) if error.code().get() == libc::ENOTSOCK));
    }
}

#[test]
fn connects_peer() {
    let listener = net::TcpListener::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("listener");
    let local = listener.local_addr().expect("address");
    let binding = socket::Listener::bind(local);
    assert_eq!(Backend::close_bad(), -1);
    assert!(matches!(
        binding,
        Err(socket::BindError::Bind(errno)) if errno.code().get() == libc::EADDRINUSE
    ));
    let address = socket::Inet::from(&local);
    let socket =
        Backend::try_open::<Errno>(libc::AF_INET, libc::SOCK_STREAM, 0).expect("socket creation");
    Backend::set::<{ libc::F_SETFD }, Errno>(socket.as_fd(), libc::FD_CLOEXEC)
        .expect("close on exec");
    address.try_connect(socket.as_fd()).expect("connect");
    let (peer, _) = listener.accept().expect("accepted peer");
    assert_eq!(
        Backend::send::<0, Errno>(socket.as_fd(), b"a").expect("send"),
        b"a"
    );
    let mut byte = [0];
    assert_eq!(
        Backend::recv::<0, Errno>(peer.as_fd(), &mut byte).expect("receive"),
        b"a"
    );
}
