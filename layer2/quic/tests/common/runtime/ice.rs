use crate::common::suite::peers::tls::Auth;
use dope::manifold::network::datagram::send::Outcome;
use dope_quic::{
    proto::datagram::Sealed,
    runtime::endpoint::{Endpoint, Idle, Native, owner::Owned, udp},
};
use o3::depot::queue::ring;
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
    ) -> Result<udp::Packet<Vec<u8>, udp::Receipt<'r, u8>>, ring::Full> {
        Ok(udp::Packet {
            buffer,
            receipt: udp::Receipt {
                key,
                slot: self.results.try_reserve()?,
            },
        })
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

type Port<'d, 'r, const ID: u8> = Endpoint<
    'd,
    ID,
    Auth<'d, ID>,
    Vec<u8>,
    Idle,
    Owned,
    Native<'d, ID, Auth<'d, ID>, Vec<u8>, Sealed<'d>, Discovery<'r>>,
>;

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct Peers<'d, 'r> {
    #[pin]
    #[app(control)]
    pub first: Endpoint<'d, 0, Auth<'d, 0>>,
    #[pin]
    #[app(control)]
    pub client: Port<'d, 'r, 1>,
    #[pin]
    #[app(control)]
    pub second: Port<'d, 'r, 2>,
}
