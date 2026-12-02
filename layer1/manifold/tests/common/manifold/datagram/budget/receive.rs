use o3::mem;
use dope_manifold::network::datagram::packet;
use dope_test::harness::signals::{Gate, LocalGateRef};
use o3::buffer::{
    bytes::bounded,
    storage::{Shared, provided},
};

pub struct Receive<'d> {
    pub retained: Option<bounded::Value<Shared<Option<mem::raw::Owner<provided::raw::Registration<'d, ()>>>>>>,
    pub capacity: usize,
    pub done: Gate,
}

pub struct Backlog<'a, 'd> {
    pub packets: packet::Backlog<'d>,
    pub received: LocalGateRef<'a>,
    pub cleared: LocalGateRef<'a>,
}
