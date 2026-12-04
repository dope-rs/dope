pub mod capacity;
pub mod shutdown;

use {
    dope_manifold::network::datagram::packet,
    dope_test::harness::signals::{Gate, LocalGateRef},
    o3::{
        buffer::{
            bytes::bounded,
            storage::{Shared, provided},
        },
        mem,
    },
};

pub struct Receive<'d> {
    pub retained: Option<
        bounded::Value<Shared<Option<mem::raw::Owner<provided::raw::Registration<'d, ()>>>>>,
    >,
    pub capacity: usize,
    pub done: Gate,
}

pub struct Backlog<'a, 'd> {
    pub packets: packet::Backlog<'d>,
    pub received: LocalGateRef<'a>,
    pub cleared: LocalGateRef<'a>,
}
