use dope::socket::option;
use std::{net, os::fd};

mod address;
mod options;
mod told;

fn door(options: &option::Set) -> (net::TcpListener, net::SocketAddr) {
    use dope::socket::{Backlog, Door};
    let door = Door {
        depth: Backlog::fixed::<8>(),
        options,
    };
    let (file, local) = door.open(([127, 0, 0, 1], 0).into()).expect("listen");
    (file.into(), local)
}

fn accept(options: &option::Set) -> (net::TcpStream, net::TcpStream) {
    let (door, local) = door(options);
    let peer = net::TcpStream::connect(local).expect("connect");
    let (stream, _) = door.accept().expect("accept");
    (stream, peer)
}

fn read(file: &impl fd::AsFd, (level, name): (i32, i32)) -> i32 {
    use dope_sys::socket::option::Kind;
    Kind::read(file.as_fd(), level, name).expect("read stream option")
}

/// a flag that is set reads as any number but zero
fn is_on(file: &impl fd::AsFd, flag: (i32, i32)) -> bool {
    read(file, flag) != 0
}
