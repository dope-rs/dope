use crate::runtime::mux::handler::Observe;
use dope::manifold::network::datagram::send;
use o3::{
    buffer::{self, storage::inline},
    depot::queue::ring,
};
use std::{convert::Infallible, net::SocketAddr, ops::ControlFlow};

/// Classifies a borrowed datagram before QUIC parsing or application buffering.
pub trait Protocol {
    type Buffer: buffer::raw::Source + buffer::Residency;
    type Receipt: Observe<send::Outcome>;

    /// Return Continue to pass the original packet and receive lease to QUIC.
    fn receive(&mut self, peer: SocketAddr, bytes: &[u8]) -> ControlFlow<()>;
}

pub struct Off;

impl Protocol for Off {
    type Buffer = inline::Bytes<0>;
    type Receipt = Infallible;

    fn receive(&mut self, _: SocketAddr, _: &[u8]) -> ControlFlow<()> {
        ControlFlow::Continue(())
    }
}

pub struct Receipt<'r, K> {
    pub key: K,
    pub slot: ring::Permit<'r, (K, send::Outcome)>,
}

impl<K> Observe<send::Outcome> for Receipt<'_, K> {
    fn observe(self, outcome: send::Outcome) {
        self.slot.push_back((self.key, outcome));
    }
}
