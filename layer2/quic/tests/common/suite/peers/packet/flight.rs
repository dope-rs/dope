use crate::common::suite::peers::packet::receive_open;
use crate::common::{peer::udp, runtime, suite::peers::packet::Session};
use dope::core::executor::drive::clock::{Bound, Span};
use dope_quic::conn::id;
use dope_test::harness::peer::{Error, udp::Socket};
use std::net::SocketAddr;

pub(crate) struct Flight<'s, 'd> {
    pub socket: &'s Socket<'s>,
    pub address: SocketAddr,
    pub remote: SocketAddr,
    pub bound: Bound<Span>,
    pub handle: id::Handle<id::Driver<'d>, 0>,
    pub peer: &'s mut Session,
}

impl Flight<'_, '_> {
    pub(crate) fn output<'a>(&self, buffer: &'a mut [u8]) -> Result<Option<&'a mut [u8]>, Error> {
        let Some((wire, from)) = udp::recv_from(self.socket, buffer)? else {
            return Ok(None);
        };
        if from == self.address {
            return Ok(None);
        }
        assert_eq!(from, self.remote);
        Ok(Some(wire))
    }

    pub(crate) fn number(&mut self, buffer: &mut [u8]) -> Result<Option<u64>, runtime::Error> {
        let Some((wire, from)) =
            udp::recv_from(self.socket, buffer).map_err(runtime::Error::Socket)?
        else {
            return Ok(None);
        };
        if from == self.address {
            udp::send(self.socket, self.remote, wire).map_err(runtime::Error::Relay)?;
            return Ok(None);
        }
        assert_eq!(from, self.remote);
        let packet = receive_open(self.peer, wire, self.socket, self.remote)
            .map_err(runtime::Error::Peer)?;
        Ok(packet.map(|packet| packet.number().get()))
    }
}
