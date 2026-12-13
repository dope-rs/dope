use std::{mem::MaybeUninit, net, os::fd::AsFd as _};

use dope_kqueue::Backend;
use dope_kqueue::reactor::retry::Attempt;
use dope_sys::{
    Errno,
    io::socket::{self, Prepare as _, Socket as _, msg, option::Source as _},
};
use dope_test::harness::scenario::process::Child;
use o3::buffer::bytes::bounded::Value;

use crate::common::{cancel::Context, signal::Signals};

#[test]
fn adopt_epipe() {
    type Data = socket::Pending<()>;

    if !Child::try_run("reactor::write::adopt_epipe").expect("isolated process") {
        return;
    }
    Signals::default_pipe();
    let listener = net::TcpListener::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("listener");
    Backend::set_option::<Errno>(listener.as_fd(), libc::SOL_SOCKET, libc::SO_NOSIGPIPE, &0)
        .expect("unprepared listener");
    let _peer =
        net::TcpStream::connect(listener.local_addr().expect("address")).expect("prequeued peer");
    let listener = Backend::adopt(listener.into()).expect("adopt listener");
    let accepted = listener.accept(None).expect("accept prequeued peer");
    let enabled = Backend::get_option::<{ libc::SO_NOSIGPIPE }, Errno>(accepted.as_fd())
        .expect("accepted socket option");
    assert_eq!(enabled, 0);
    Backend::shutdown::<Errno>(accepted.as_fd(), socket::How::WRITE).expect("close send half");
    let mut header = MaybeUninit::uninit();
    let mut vector = MaybeUninit::uninit();
    let payload = Value::prefix(b"x");
    let message = msg::Builder::new(&mut header).finish(&mut vector, &payload);
    for data in [Data::bytes(payload), Data::message(message)] {
        assert!(matches!(
            Attempt::send::<&Context, _>(&data, accepted.as_fd()),
            Attempt::Ready(Err(error)) if error.code().get() == libc::EPIPE
        ));
    }
}
