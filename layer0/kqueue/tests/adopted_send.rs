pub mod common;

use std::{
    mem, net,
    os::fd::{AsFd as _, AsRawFd as _},
    ptr,
};

use dope_kqueue::Backend;
use dope_sys::{
    Errno,
    io::{
        reactor::retry,
        socket::{self, Prepare as _, Socket as _, msg, option::Source as _, raw::Open as _},
    },
};
use o3::buffer::bytes;

use crate::common::cancel::Context;

#[test]
fn adopted_send_error() {
    use retry::raw::Send as _;

    // SAFETY: this integration test executable runs only this case.
    assert_ne!(
        unsafe { libc::signal(libc::SIGPIPE, libc::SIG_DFL) },
        libc::SIG_ERR
    );
    let listener = net::TcpListener::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("listener");
    Backend::set_option::<Errno>(listener.as_fd(), libc::SOL_SOCKET, libc::SO_NOSIGPIPE, &0)
        .expect("unprepared listener");
    let _peer =
        net::TcpStream::connect(listener.local_addr().expect("address")).expect("prequeued peer");
    let listener = Backend::adopt(listener.into()).expect("adopt listener");
    let accepted = listener.accept(None).expect("accept prequeued peer");
    let mut enabled: libc::c_int = 1;
    let mut len = mem::size_of_val(&enabled) as libc::socklen_t;
    // SAFETY: the owned descriptor and complete scalar output outlive this query.
    assert_eq!(
        unsafe {
            libc::getsockopt(
                accepted.as_fd().as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_NOSIGPIPE,
                ptr::from_mut(&mut enabled).cast(),
                &mut len,
            )
        },
        0,
    );
    assert_eq!(enabled, 0);
    Backend::shutdown::<Errno>(accepted.as_fd(), socket::How::WRITE).expect("close send half");
    let input = [msg::Iovec::from_slice(b"x")];
    let mut message = msg::Header::new();
    message.bind(&input);
    type Data = <Backend as retry::Source>::Send<Context>;
    for data in [
        Data::bytes(bytes::Prefix::new(b"x")),
        Data::message(&message),
    ] {
        // SAFETY: the header and immutable input remain live through both synchronous attempts.
        assert!(matches!(
            unsafe { data.attempt(accepted.as_fd()) },
            retry::Attempt::Ready(Err(error)) if error.code().get() == libc::EPIPE
        ));
    }
}
