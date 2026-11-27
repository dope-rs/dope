use std::net;

use dope_test::harness::signals::Gate;
use o3::buffer::storage::NonEmpty;

pub enum Stage {
    Initial(Vec<u8>, NonEmpty<Vec<u8>>),
    Waiting(NonEmpty<Vec<u8>>),
    Done,
}

pub struct Capacity {
    pub addr: net::SocketAddr,
    pub(crate) stage: Stage,
    pub released: Gate,
    pub received: Gate,
}
