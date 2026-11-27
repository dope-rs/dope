use dope_core::io::datagram::ReceiveError;
use dope_test::harness::signals::Gate;
use o3::buffer::{
    bytes::bounded,
    storage::{Shared, provided::Account},
};

pub struct Expected<'p> {
    pub gate: Gate,
    pub payload: &'p [u8],
    pub failure: Option<ReceiveError>,
}

pub struct Exhaustion<'d> {
    pub retained: Option<bounded::Value<Shared<Option<Account<'d, ()>>>>>,
    pub done: Gate,
}
