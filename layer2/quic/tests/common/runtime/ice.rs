use crate::common::suite::peers::tls::Auth;
use dope::manifold::network::datagram::send::Outcome;
use dope_quic::runtime::endpoint::{Idle, owner::Owned, udp};
use o3::{
    buffer::{pool::borrowed::Frozen, storage::Tagged},
    depot::queue::ring,
};
use std::{net::SocketAddr, ops::ControlFlow};

type ResultQueue = ring::Pool<(u8, Outcome)>;

pub struct Discovery<'r> {
    pub received: [Option<SocketAddr>; 3],
    pub duplicates: usize,
    results: &'r ResultQueue,
}

impl<'r> Discovery<'r> {
    pub fn new(results: &'r ResultQueue) -> Self {
        Self {
            received: [None; 3],
            duplicates: 0,
            results,
        }
    }

    pub fn packet(
        &self,
        key: u8,
        buffer: Vec<u8>,
    ) -> Result<Tagged<Vec<u8>, udp::Receipt<'r, u8>>, ring::Full> {
        let slot = self.results.try_reserve()?;
        Ok(Tagged::new(buffer, udp::Receipt { key, slot }))
    }
}

impl<'r> udp::Protocol for Discovery<'r> {
    type Buffer = Vec<u8>;
    type Receipt = udp::Receipt<'r, u8>;

    fn receive(&mut self, peer: SocketAddr, bytes: &[u8]) -> ControlFlow<()> {
        let [0, kind @ 1..=3] = bytes else {
            return ControlFlow::Continue(());
        };
        let slot = &mut self.received[usize::from(*kind - 1)];
        if slot.is_some() {
            self.duplicates += 1;
        } else {
            *slot = Some(peer);
        }
        ControlFlow::Break(())
    }
}

type Port<'d, const ID: u8> =
    crate::Host<'d, ID, Auth<'d, ID>, Vec<u8>, Idle, Owned, Frozen<'d>, Discovery<'d>>;

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct Peers<'d> {
    #[pin]
    #[app(control)]
    pub first: crate::Host<'d, 0, Auth<'d, 0>>,
    #[pin]
    #[app(control)]
    pub client: Port<'d, 1>,
    #[pin]
    #[app(control)]
    pub second: Port<'d, 2>,
}
