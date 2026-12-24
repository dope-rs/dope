use std::{io, net, os::fd::AsRawFd as _};

/// what the kernel holds of a socket: received and not read, sent and not taken
pub fn held(stream: &net::TcpStream) -> [u32; 2] {
    use libc::{c_int, socklen_t};
    const SO_MEMINFO: c_int = 55;
    let mut info = [0u32; 6];
    let mut size = size_of_val(&info) as socklen_t;
    let fd = stream.as_raw_fd();
    // SAFETY: the first six counters of a socket fit into `info`, whose size is told
    let code = unsafe {
        use libc::{SOL_SOCKET, getsockopt};
        getsockopt(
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
    use std::io::Error;
    usize::try_from(sent).map_err(|_minus| Error::last_os_error())
}
