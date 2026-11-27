use std::net;

use dope_core::driver::{route::Identity, schedule::clock};
use o3::buffer::resident;

use crate::network::datagram::{packet, send, send::kernel};

pub(in crate::network::datagram) struct Retained<'d, B> {
    pub(in crate::network::datagram) value: kernel::Payload<'d, B>,
    charge: Option<resident::Charge<'d>>,
}

impl<'d, B> Retained<'d, B> {
    pub(in crate::network::datagram) const fn new(
        value: kernel::Payload<'d, B>,
        charge: Option<resident::Charge<'d>>,
    ) -> Self {
        Self { value, charge }
    }

    pub(in crate::network::datagram) fn retire<'turn, ID: Identity>(
        self,
        owner: send::Owner<'d, ID>,
        addr: net::SocketAddr,
        outcome: send::Outcome,
        at: clock::Moment<'d>,
    ) -> send::Settlement<'turn, 'd, ID, B> {
        drop(self.charge);
        let payload = match self.value {
            kernel::Payload::Owned(payload) => send::Payload::Owned(payload),
            kernel::Payload::Buffer(payload) => send::Payload::Buffer(payload),
            kernel::Payload::Packet(payload) => send::Payload::Packet(packet::Packet::new(payload)),
        };
        send::Settlement::new(owner, addr, outcome, payload, at)
    }
}
