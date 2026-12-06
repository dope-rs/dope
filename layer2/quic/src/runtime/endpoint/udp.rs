use crate::runtime::mux::handler::Observe;
use dope::manifold::network::datagram::send;
use o3::{buffer, depot::queue::ring};
use std::{convert::Infallible, net::SocketAddr, ops::ControlFlow};

/// Classifies a borrowed datagram before QUIC parsing or application buffering.
pub trait Protocol {
    type Buffer: buffer::raw::Source + buffer::Residency;
    type Receipt: Observe<send::Outcome>;

    /// Return Continue to pass the original packet and receive lease to QUIC.
    fn receive(&mut self, peer: SocketAddr, bytes: &[u8]) -> ControlFlow<()>;
}

pub struct Off;

#[derive(Debug)]
pub enum NoBuffer {}

impl AsRef<[u8]> for NoBuffer {
    fn as_ref(&self) -> &[u8] {
        match *self {}
    }
}

impl buffer::Residency for NoBuffer {
    fn resident(&self) -> usize {
        match *self {}
    }
}

impl Protocol for Off {
    type Buffer = NoBuffer;
    type Receipt = Infallible;

    fn receive(&mut self, _: SocketAddr, _: &[u8]) -> ControlFlow<()> {
        ControlFlow::Continue(())
    }
}

#[derive(Debug)]
pub struct Packet<B, R> {
    pub buffer: B,
    pub receipt: R,
}

pub(super) type Outgoing<U> = Packet<<U as Protocol>::Buffer, <U as Protocol>::Receipt>;

impl<B: AsRef<[u8]>, R> AsRef<[u8]> for Packet<B, R> {
    fn as_ref(&self) -> &[u8] {
        self.buffer.as_ref()
    }
}

impl<B: buffer::Residency, R> buffer::Residency for Packet<B, R> {
    fn resident(&self) -> usize {
        self.buffer.resident()
    }
}

pub struct Receipt<'r, K> {
    pub key: K,
    pub slot: ring::Lease<'r, (K, send::Outcome)>,
}

impl<K> Observe<send::Outcome> for Receipt<'_, K> {
    fn observe(self, outcome: send::Outcome) {
        self.slot.push_back((self.key, outcome));
    }
}
