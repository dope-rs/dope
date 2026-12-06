use std::{net, os::fd::AsFd as _, time};

use dope_kqueue::Backend;
use dope_sys::{
    Errno,
    io::socket::{self, addr, msg, msg::source::Source as _},
};

#[test]
fn sends_selected_source() {
    for (bind, ip) in [
        (
            net::IpAddr::V4(net::Ipv4Addr::UNSPECIFIED),
            net::IpAddr::V4(net::Ipv4Addr::LOCALHOST),
        ),
        (
            net::IpAddr::V4(net::Ipv4Addr::LOCALHOST),
            net::IpAddr::V4(net::Ipv4Addr::LOCALHOST),
        ),
        (
            net::IpAddr::V6(net::Ipv6Addr::UNSPECIFIED),
            net::IpAddr::V6(net::Ipv6Addr::LOCALHOST),
        ),
        (
            net::IpAddr::V6(net::Ipv6Addr::LOCALHOST),
            net::IpAddr::V6(net::Ipv6Addr::LOCALHOST),
        ),
        (
            net::IpAddr::V6(net::Ipv6Addr::UNSPECIFIED),
            net::IpAddr::V6(net::Ipv4Addr::LOCALHOST.to_ipv6_mapped()),
        ),
        (
            net::IpAddr::V6(net::Ipv4Addr::UNSPECIFIED.to_ipv6_mapped()),
            net::IpAddr::V6(net::Ipv4Addr::LOCALHOST.to_ipv6_mapped()),
        ),
    ] {
        let receiver = net::UdpSocket::bind(net::SocketAddr::new(ip, 0)).expect("receiver");
        receiver
            .set_read_timeout(Some(time::Duration::from_secs(1)))
            .expect("timeout");
        let bind = net::SocketAddr::new(bind, 0);
        let sender = net::UdpSocket::bind(bind).expect("sender");
        let peer = receiver.local_addr().expect("peer");
        let (selected, source) =
            Backend::source(sender.local_addr().expect("bind"), peer).expect("source selection");
        let control = Backend::compose(source, None);
        let address = addr::Internet::from_std::<Backend>(&peer);
        let bytes = [1u8];
        let input = [msg::Iovec::from_slice(&bytes)];
        let mut message = msg::Header::new();
        message.name(address.as_addr());
        message.bind(&input);
        message.control(control.as_ref());
        // SAFETY: the input, address and aligned control remain alive at their
        // initialized addresses until this synchronous send completes.
        unsafe { <Backend as socket::raw::Source>::sendmsg::<Errno>(sender.as_fd(), &message, 0) }
            .expect("send selected source");
        let mut output = [0u8];
        let (len, actual) = receiver.recv_from(&mut output).expect("datagram");
        assert_eq!(
            (len, output, actual.ip().to_canonical(), actual.port()),
            (
                1,
                bytes,
                selected.get().ip().to_canonical(),
                selected.get().port(),
            ),
        );
        let (restored, gso) = Backend::release(control);
        assert!(gso.is_none());
        assert_eq!(restored.as_ref(), source.as_ref());
    }
}

#[test]
fn local_uses_capacity() {
    let socket = net::TcpListener::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("listener");
    let expected = socket.local_addr().expect("bound address");
    let mut storage = addr::Storage::empty();
    *storage.output_mut().1 = 0;
    let view =
        addr::Addr::local::<Backend, Errno>(socket.as_fd(), &mut storage).expect("local address");
    assert_eq!(addr::Storage::from_addr(view).to_std(), Ok(expected));
}

#[test]
fn rejects_abstract_unix() {
    assert!(matches!(
        addr::Unix::from_name::<Backend>(b"name\0tail"),
        Err(addr::PathError::Unsupported)
    ));
}
