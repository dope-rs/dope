use o3::mem;
use dope_core::io::datagram::ReceiveError;
use dope_test::harness::signals::Gate;
use o3::buffer::{
    bytes::bounded,
    storage::{Shared, provided},
};

pub struct Expected<'p> {
    pub gate: Gate,
    pub payload: &'p [u8],
    pub failure: Option<ReceiveError>,
}

pub struct Exhaustion<'d> {
    pub retained: Option<bounded::Value<Shared<Option<mem::raw::Owner<provided::raw::Registration<'d, ()>>>>>>,
    pub done: Gate,
}
