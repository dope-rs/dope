use dope_sys::{kernel, ring};

#[test]
fn outcomes() {
    use dope_sys::ring::{Inbound, Packet, Transfer};
    let pipe = kernel::Error::EPIPE;
    assert_eq!(Transfer::from(pipe), Transfer::Closed(pipe));
    assert_eq!(Packet::from(pipe), Packet::Failed(pipe));
    assert_eq!(Inbound::from(pipe), Inbound::Failed(pipe));
    let large = kernel::Error::EMSGSIZE;
    assert_eq!(Packet::from(large), Packet::Large(large));
    let device = kernel::Error::EIO;
    assert_eq!(Packet::from(device), Packet::Device(device));
    let empty = kernel::Error::ENOBUFS;
    assert_eq!(Inbound::from(empty), Inbound::Empty(empty));
    for error in [
        kernel::Error::EPROTO,
        kernel::Error::ENETUNREACH,
        kernel::Error::ECONNABORTED,
    ] {
        use dope_sys::socket::accept::Failure;
        assert_eq!(Failure::from(error), Failure::Retry(error));
    }
}

#[test]
fn row() {
    use libc::EPIPE;
    let row = |value| ring::raw::Return {
        word: 7,
        value,
        flags: 0,
    };
    assert_eq!(row(5).count(), Ok(5));
    assert_eq!(row(0).unit(), Ok(()));
    assert_eq!(row(-EPIPE).count(), Err(kernel::Error::EPIPE));
    use dope_sys::ring::raw::{Entry, RECV};
    let entry = Entry::new(RECV, 3);
    assert_eq!((entry.code, entry.file, entry.word), (27, 3, 0));
}

#[test]
fn selected() {
    let row = |flags| ring::raw::Return {
        word: 0,
        value: 2,
        flags,
    };
    assert_eq!(row(0x9876_0003).buffer(), Some(0x9876));
    assert_eq!(row(2).buffer(), None);
}
