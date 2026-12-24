#[test]
fn record() {
    use dope_sys::{
        fd::{Read, Transfer},
        kernel::Error,
        socket::msg::Recv,
    };
    use std::os::{fd::AsFd as _, unix::net::UnixDatagram};

    let (read, write) = UnixDatagram::pair().expect("record pair");
    read.set_nonblocking(true).expect("immediate read");
    write.send(b"ok").expect("single record");
    assert_eq!(read.recv(&mut [0; 2]).expect("single record"), 2);
    let mut buf = [0];
    let Err(Transfer::Pending(cause)) = Read::read(read.as_fd(), &mut buf, None) else {
        panic!("expected pending read")
    };
    let message = Recv::recv::<0>(read.as_fd(), &mut buf.as_mut_slice(), None);
    assert_eq!(message, Err(cause));
    assert_eq!(cause, Error::EAGAIN);
}
