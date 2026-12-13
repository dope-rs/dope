use crate::common::scenario::case::Connector;
use dope_test::harness::{GUARD, peer};
use std::{net::SocketAddr, time::Duration};

pub mod clean;
mod eof;
pub use eof::Eof;
pub mod failure;
pub mod plain;
pub mod queued;

pub struct Peer<'a>(peer::TcpAcceptor<'a>);

impl<'a> Peer<'a> {
    pub fn bind() -> Result<(Self, SocketAddr), peer::Error> {
        let peer = peer::TcpAcceptor::bind(([127, 0, 0, 1], 0).into())?;
        let addr = peer.local_addr()?;
        Ok((Self(peer), addr))
    }

    pub fn connector(address: SocketAddr) -> Connector<1> {
        Connector::new(
            address,
            Duration::from_millis(10),
            Duration::from_millis(50),
        )
    }

    pub fn accept(&self) -> Result<peer::Stream<'a>, peer::Error> {
        let stream = self.0.accept_in(Some(GUARD))?;
        stream.set_nodelay(true)?;
        stream.read_wait(Some(GUARD))?;
        stream.write_wait(Some(GUARD))?;
        Ok(stream)
    }
}
