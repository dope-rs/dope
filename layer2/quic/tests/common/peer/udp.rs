use crate::common::runtime::relay::SendError;
use dope_test::harness::peer::{Error, udp::Socket};
use std::net::SocketAddr;

pub(crate) fn recv<'a>(
    socket: &Socket<'_>,
    remote: SocketAddr,
    buffer: &'a mut [u8],
) -> Result<Option<&'a mut [u8]>, Error> {
    let packet = recv_from(socket, buffer)?;
    Ok(packet.map(|(wire, from)| {
        assert_eq!(from, remote);
        wire
    }))
}

pub(crate) fn recv_from<'a>(
    socket: &Socket<'_>,
    buffer: &'a mut [u8],
) -> Result<Option<(&'a mut [u8], SocketAddr)>, Error> {
    match socket.recv_from(buffer) {
        Ok((len, from)) => Ok(Some((&mut buffer[..len], from))),
        Err(Error::Syscall(error)) if error.is_block() => Ok(None),
        Err(error) => Err(error),
    }
}

pub(crate) fn send(socket: &Socket<'_>, remote: SocketAddr, bytes: &[u8]) -> Result<(), SendError> {
    let actual = socket.send_to(bytes, remote).map_err(SendError::Socket)?;
    if actual != bytes.len() {
        return Err(SendError::Partial {
            actual,
            expected: bytes.len(),
        });
    }
    Ok(())
}
