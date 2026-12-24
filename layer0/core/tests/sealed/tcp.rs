use std::{io, net, os::fd::AsRawFd as _};

/// what the kernel holds of a socket: received and not read, sent and not taken
pub fn held(stream: &net::TcpStream) -> [u32; 2] {
    const SO_MEMINFO: libc::c_int = 55;
    let mut info = [0u32; 6];
    let mut size = size_of_val(&info) as libc::socklen_t;
    let fd = stream.as_raw_fd();
    // SAFETY: the first six counters of a socket fit into `info`, whose size is told
    let code = unsafe {
        use libc::SOL_SOCKET;
        libc::getsockopt(
            fd,
            SOL_SOCKET,
            SO_MEMINFO,
            info.as_mut_ptr().cast(),
            &mut size,
        )
    };
    assert_eq!((code, size as usize), (0, size_of_val(&info)));
    // memory that the socket has taken ahead is on neither side yet, so each has it
    let [come, _, _, _, ahead, gone] = info;
    [come + ahead, gone + ahead]
}

/// one send as an answer goes: never beside another in one packet of the kernel
pub fn send(stream: &net::TcpStream, bytes: &[u8]) -> io::Result<usize> {
    use libc::{MSG_DONTWAIT, MSG_EOR, MSG_NOSIGNAL};
    let flags = MSG_DONTWAIT | MSG_EOR | MSG_NOSIGNAL;
    // SAFETY: borrowed bytes that live through the call
    let sent = unsafe {
        libc::send(
            stream.as_raw_fd(),
            bytes.as_ptr().cast(),
            bytes.len(),
            flags,
        )
    };
    usize::try_from(sent).map_err(|_minus| io::Error::last_os_error())
}

/// has the kernel send a MiB into `stream`, whatever the other side has promised; only in a network of our own
pub fn burst(stream: &net::TcpStream) {
    use dope_sys::socket::option::Kind;
    use libc::IPPROTO_TCP;
    use std::os::fd::AsFd as _;
    const REPAIR: libc::c_int = 19;
    const WINDOW: libc::c_int = 29;
    let fd = stream.as_raw_fd();
    Kind::set(stream.as_fd(), IPPROTO_TCP, REPAIR, &[1]).expect("a network of our own");
    // the second word is what may be sent, the third the most that it ever was
    let mut window = [0u32; 5];
    let mut size = size_of_val(&window) as libc::socklen_t;
    // SAFETY: five words of ours, whose size is told
    let code = unsafe {
        libc::getsockopt(
            fd,
            IPPROTO_TCP,
            WINDOW,
            window.as_mut_ptr().cast(),
            &mut size,
        )
    };
    assert_eq!((code, size as usize), (0, size_of_val(&window)));
    (window[1], window[2]) = (1 << 20, 1 << 20);
    // SAFETY: the same five words, which are only read
    let code = unsafe {
        use libc::setsockopt;
        setsockopt(fd, IPPROTO_TCP, WINDOW, window.as_ptr().cast(), size)
    };
    assert_eq!(code, 0);
    Kind::set(stream.as_fd(), IPPROTO_TCP, REPAIR, &[-1]).expect("repaired");
}

/// starts the loopback of a new network, `wide` bytes a packet
pub fn up(wide: i32) {
    use libc::{IFF_RUNNING, IFF_UP, SIOCSIFFLAGS, SIOCSIFMTU, c_short, ifreq};
    use std::net::UdpSocket;
    let socket = UdpSocket::bind(("0.0.0.0", 0)).expect("a socket");
    // SAFETY: a request of plain numbers, for which nought is a value
    let mut ask: ifreq = unsafe {
        use std::mem::zeroed;
        zeroed()
    };
    for (to, &from) in ask.ifr_name.iter_mut().zip(b"lo") {
        use libc::c_char;
        *to = from as c_char;
    }
    let tell = |name, ask: &ifreq| {
        // SAFETY: a whole request that lives through the call
        let code = unsafe {
            use libc::ioctl;
            ioctl(socket.as_raw_fd(), name, ask)
        };
        assert_eq!(code, 0, "{}", io::Error::last_os_error());
    };
    ask.ifr_ifru.ifru_mtu = wide;
    tell(SIOCSIFMTU, &ask);
    ask.ifr_ifru.ifru_flags = (IFF_UP | IFF_RUNNING) as c_short;
    tell(SIOCSIFFLAGS, &ask);
}
