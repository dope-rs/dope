use std::{
    mem::MaybeUninit,
    net::{
        IpAddr::{V4, V6},
        Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket,
    },
    num::NonZero,
    os::fd::AsFd as _,
    time::Duration,
};

use dope_sys::{
    Errno,
    io::socket::{addr, gso, gso::Mode as _, msg, msg::source::Source as _},
};
use dope_uring::Backend;
use o3::buffer::bytes::bounded::Value;

type Control = <Backend as gso::Source>::Mode;

#[test]
fn retains_source_and_port() {
    let any4 = V4(Ipv4Addr::UNSPECIFIED);
    let any6 = V6(Ipv6Addr::UNSPECIFIED);
    let v4 = V4(Ipv4Addr::LOCALHOST);
    let v6 = V6(Ipv6Addr::LOCALHOST);
    let local = V4(Ipv4Addr::new(127, 0, 0, 2));
    let mapped = V6(Ipv4Addr::LOCALHOST.to_ipv6_mapped());
    let segments = [1200_u16, 900].map(NonZero::new);
    for (bind, peer, explicit) in [
        (any4, v4, None),
        (local, v4, None),
        (any6, v6, None),
        (v6, v6, None),
        (any6, mapped, None),
        (V6(Ipv4Addr::UNSPECIFIED.to_ipv6_mapped()), mapped, None),
        (any4, v4, Some(local)),
        (any6, v6, Some(v6)),
    ] {
        let receiver = UdpSocket::bind((peer, 0)).expect("receive socket");
        receiver
            .set_read_timeout(Some(Duration::from_secs(2)))
            .expect("receive deadline");
        let sender = UdpSocket::bind((bind, 0)).expect("send socket");
        let endpoint = sender.local_addr().expect("endpoint address");
        let peer = receiver.local_addr().expect("peer address");
        let origin = explicit.map_or(endpoint, |ip| SocketAddr::new(ip, endpoint.port()));
        let (selected, mut source) = Backend::source(origin, peer).expect("select source");
        let target = addr::Internet::from_std::<Backend>(&peer);
        let (bytes, sizes): (&[u8], &[_]) = match explicit {
            Some(_) => (&[0x71; 2401], &segments),
            None => (b"source", &[None]),
        };
        let data = Value::prefix(bytes);
        let mut cap = Control::CAPABILITY;
        for &size in sizes {
            let gso = size.map(|n| Control::control(cap.expect("native segmentation"), n));
            let control = Backend::compose(source, gso);
            let mut header = MaybeUninit::uninit();
            let mut iov = MaybeUninit::uninit();
            let mut builder = msg::Builder::new(&mut header);
            builder.name(target.as_addr());
            builder.control(control.as_ref());
            let sent = builder
                .finish(&mut iov, &data)
                .send::<Backend, Errno, 0>(sender.as_fd())
                .expect("sourced send");
            assert_eq!(sent.get() as usize, bytes.len());
            for expected in bytes.chunks(size.map_or(bytes.len(), |n| usize::from(n.get()))) {
                let mut packet = [0; 2402];
                let (length, actual) = receiver.recv_from(&mut packet).expect("receive packet");
                assert_eq!((&packet[..length], actual), (expected, selected.get()));
                assert_eq!(actual.port(), endpoint.port());
            }
            let (restored, gso) = Backend::release(control);
            assert_eq!(restored.as_ref(), source.as_ref());
            source = restored;
            let actual = gso.map(|control| {
                let (released, actual) = control.release();
                cap = Some(released);
                actual
            });
            assert_eq!(actual, size);
        }
    }
}
