use std::{mem::MaybeUninit, net, num, os::fd::AsFd as _, time};

use dope_sys::{
    Errno,
    io::socket::{gso, msg},
};
use dope_uring::Backend;
use gso::Mode as _;
use o3::buffer::bytes::bounded::Value;

type Control = <Backend as gso::Source>::Mode;

#[test]
fn segments_datagrams() {
    let receiver = net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("receive socket");
    receiver
        .set_read_timeout(Some(time::Duration::from_secs(2)))
        .expect("receive deadline");
    let sender = net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("send socket");
    sender
        .connect(receiver.local_addr().expect("receive address"))
        .expect("connect datagrams");
    let mut cap = Control::CAPABILITY.expect("native segmentation");
    let mut payload = [0; 2345];
    for (offset, byte) in payload.iter_mut().enumerate() {
        *byte = offset as u8;
    }
    let data = Value::prefix(&payload);
    for size in [1000, 600] {
        let size = num::NonZero::new(size).expect("nonzero segment size");
        let mut control = Control::control(cap, size);
        let mut header = MaybeUninit::uninit();
        let mut iov = MaybeUninit::uninit();
        let mut builder = msg::Builder::new(&mut header);
        builder.control(control.bytes());
        let sent = builder
            .finish(&mut iov, &data)
            .send::<Backend, Errno, 0>(sender.as_fd())
            .expect("segmented sendmsg");
        assert_eq!(sent.get() as usize, payload.len());
        for expected in payload.chunks(usize::from(size.get())) {
            let mut packet = [0; 2346];
            let received = receiver.recv(&mut packet).expect("segmented datagram");
            assert_eq!(&packet[..received], expected);
        }
        let (released, actual) = control.release();
        assert_eq!(actual, size);
        cap = released;
    }
}
