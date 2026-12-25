use dope::datagram;
use std::{net, num};

const V4: net::SocketAddr =
    net::SocketAddr::V4(net::SocketAddrV4::new(net::Ipv4Addr::LOCALHOST, 0));
const V6: net::SocketAddr =
    net::SocketAddr::V6(net::SocketAddrV6::new(net::Ipv6Addr::LOCALHOST, 0, 0, 0));

fn port(here: net::SocketAddr, count: u16, ahead: u8) -> (Vec<net::UdpSocket>, net::UdpSocket) {
    let count = num::NonZeroU16::new(count).expect("count");
    let port = datagram::Quic { count, ahead };
    let (files, at) = port.bind(here).expect("port");
    let sockets: Vec<_> = files.into_iter().map(net::UdpSocket::from).collect();
    for socket in &sockets {
        use std::time::Duration;
        assert_eq!(socket.local_addr().expect("address"), at);
        let wait = Some(Duration::from_secs(2));
        socket.set_read_timeout(wait).expect("timeout");
    }
    let client = net::UdpSocket::bind(here).expect("client");
    client.connect(at).expect("connect");
    (sockets, client)
}

fn quiet(sockets: &[net::UdpSocket]) {
    for socket in sockets {
        use std::io::ErrorKind;
        socket.set_nonblocking(true).expect("nonblocking");
        let more = socket.recv(&mut [0; 64]).map_err(|error| error.kind());
        assert_eq!(more, Err(ErrorKind::WouldBlock));
    }
}

/// each packet reaches the worker that its ID names; one socket hears all where the kernel steers none
#[test]
fn quic() {
    use dope_sys::socket::Prepare as _;
    for (here, count, ahead) in [
        (V4, 4, 0),
        (V4, 4, 31),
        (V4, 5, 31),
        (V6, 4, 31),
        (V4, 300, 0),
    ] {
        let (sockets, client) = port(here, count, ahead);
        let count = u32::from(count);
        use dope::native::Host;
        let lines = if Host::STEERS { count } else { 1 };
        assert_eq!(sockets.len(), lines as usize);
        for word in (0..count).chain(u32::MAX - count..=u32::MAX) {
            let mut fronts = vec![0];
            fronts.extend((ahead != 0).then_some(ahead));
            for front in fronts {
                for head in [&[0x43][..], &[0xc3, 0, 0, 0, 1, 8]] {
                    let mut bytes = vec![0x94; front.into()];
                    bytes.extend_from_slice(head);
                    bytes.extend_from_slice(&word.to_be_bytes());
                    bytes.extend_from_slice(b"rest of it");
                    client.send(&bytes).expect("send");
                    let mut got = [0; 64];
                    let socket = &sockets[(word % lines) as usize];
                    let len = socket.recv(&mut got).expect("the worker in the ID");
                    assert_eq!(got[..len], bytes);
                }
            }
        }
        quiet(&sockets);
    }
}

#[test]
fn short() {
    let (sockets, client) = port(V4, 4, 31);
    for (first, end) in [(0x40, 5), (0xc0, 10), (0x14, 36)] {
        for len in 0..end {
            let mut bytes = [0xff; 40];
            bytes[0] = first;
            bytes[31] = 0x40;
            client.send(&bytes[..len]).expect("send");
            let got = sockets[0].recv(&mut [0; 64]).expect("the first worker");
            assert_eq!(got, len);
        }
    }
    quiet(&sockets);
}

#[test]
fn alone() {
    let (sockets, client) = port(V4, 1, 31);
    client.send(&[0xff; 60]).expect("send");
    assert_eq!(sockets[0].recv(&mut [0; 64]).expect("the only one"), 60);
}

#[test]
fn taken() {
    for (first, second) in [(1, 1), (1, 4), (4, 1), (4, 4)] {
        use dope::socket::install::Error;
        let (sockets, _) = port(V4, first, 0);
        let count = num::NonZeroU16::new(second).expect("count");
        let second = datagram::Quic { count, ahead: 0 };
        let result = second.bind(sockets[0].local_addr().expect("address"));
        assert!(matches!(result, Err(Error::Bind(_))), "{first} {result:?}");
    }
}

/// above what a kernel sends at first, below its smallest loopback
#[test]
fn single() {
    const LONG: usize = 16_000;
    let (sockets, client) = port(V4, 1, 0);
    let at = client.local_addr().expect("address");
    let long = sockets[0].send_to(&[0; LONG], at);
    assert_eq!(long.expect("loopback takes it"), LONG);
}

/// four megabytes, or the most that the host allows
#[test]
fn room() {
    use dope_sys::socket::option::Kind;
    use libc::{SO_RCVBUF, SOL_SOCKET, c_int};
    use std::{fs::read_to_string, os::fd::AsFd as _};
    let (sockets, _) = port(V4, 1, 0);
    let size = Kind::read(sockets[0].as_fd(), SOL_SOCKET, SO_RCVBUF).expect("receive buffer size");
    let most = read_to_string("/proc/sys/net/core/rmem_max").ok();
    let most = most.map(|most| most.trim().parse().expect("number"));
    assert!(
        size >= most.map_or(4 << 20, |most: c_int| most.min(4 << 20)),
        "{size}"
    );
}
