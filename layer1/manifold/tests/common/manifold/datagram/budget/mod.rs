pub mod capacity;
pub mod shutdown;

use dope_manifold::network::datagram::packet;
use dope_test::harness::signals::{Gate, LocalGateRef};

pub struct Receive<'d, const ID: u8 = 0> {
    pub retained: Option<super::Retained<'d, ID>>,
    pub capacity: usize,
    pub done: Gate,
}

pub struct Backlog<'a, 'd, const ID: u8 = 0> {
    pub packets: packet::Backlog<'d, crate::common::Path<ID>>,
    pub received: LocalGateRef<'a>,
    pub cleared: LocalGateRef<'a>,
}
