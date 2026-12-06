pub mod reentry;

use std::{
    io::{self, Write as _},
    num::NonZero,
};

use rustls::Connection;

use dope::core::dope_sys::io::socket::addr;
use dope_test::harness::peer;

#[derive(Debug)]
pub enum Error {
    Peer(peer::Error),
    Socket(addr::Error),
    Io(io::Error),
    Config(dope_tls::Error),
    Tls(rustls::Error),
    Certificate(rcgen::Error),
    Handshake,
    Closed,
    ReadZero,
    WriteZero,
    FlightLimit,
    DataAfterClose,
    Close(NonZero<usize>),
}

pub(crate) fn output(tls: &mut Connection) -> Result<Vec<u8>, Error> {
    let mut wire = Vec::new();
    while tls.wants_write() {
        if tls.write_tls(&mut wire).map_err(Error::Io)? == 0 {
            return Err(Error::WriteZero);
        }
    }
    Ok(wire)
}

pub(super) fn seal(tls: &mut Connection, body: &[u8]) -> Result<Vec<u8>, Error> {
    tls.writer().write_all(body).map_err(Error::Io)?;
    output(tls)
}

pub(crate) fn input(tls: &mut Connection, mut input: &[u8]) -> Result<(), Error> {
    while !input.is_empty() {
        if tls.read_tls(&mut input).map_err(Error::Io)? == 0 {
            return Err(Error::ReadZero);
        }
        tls.process_new_packets().map_err(Error::Tls)?;
    }
    Ok(())
}

pub(crate) fn write(tls: &mut Connection, socket: &peer::Stream<'_>) -> Result<(), Error> {
    socket.write_all(&output(tls)?).map_err(Error::Peer)
}

pub(crate) fn read(tls: &mut Connection, socket: &peer::Stream<'_>) -> Result<(), Error> {
    let mut bytes = [0; 16 * 1024];
    let count = socket.read(&mut bytes).map_err(Error::Peer)?;
    if count == 0 {
        tls.read_tls(&mut &[][..]).map_err(Error::Io)?;
        return Err(Error::Closed);
    }
    input(tls, &bytes[..count])
}
