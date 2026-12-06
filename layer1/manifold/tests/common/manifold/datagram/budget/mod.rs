pub mod capacity;
pub mod shutdown;

use dope_manifold::network::datagram::packet;
use dope_test::harness::signals::{Gate, LocalGateRef};

pub struct Receive<'d> {
    pub retained: Option<super::Retained<'d>>,
    pub capacity: usize,
    pub done: Gate,
}

pub struct Backlog<'a, 'd> {
    pub packets: packet::Backlog<'d>,
    pub received: LocalGateRef<'a>,
    pub cleared: LocalGateRef<'a>,
}
