use dope::socket::option;
use std::{net, os::fd};

mod address;
mod options;
mod told;

fn accept(options: &option::Set) -> (net::TcpStream, net::TcpStream) {
    use dope::socket::{Backlog, Door};
    use std::net::TcpListener;
    let door = Door {
        depth: Backlog::fixed::<8>(),
        options,
    };
    let (listener, local) = door.open(([127, 0, 0, 1], 0).into()).expect("listen");
    let peer = net::TcpStream::connect(local).expect("connect");
    let (stream, _) = TcpListener::from(listener).accept().expect("accept");
    (stream, peer)
}

fn read(file: &impl fd::AsFd, (level, name): (i32, i32)) -> i32 {
    use dope_sys::socket::option::Kind;
    Kind::read(file.as_fd(), level, name).expect("read stream option")
}
