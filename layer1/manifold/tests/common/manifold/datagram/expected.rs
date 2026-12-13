use dope_core::io::datagram::ReceiveError;
use dope_test::harness::signals::Gate;

pub struct Expected<'p> {
    pub gate: Gate,
    pub payload: &'p [u8],
    pub failure: Option<ReceiveError>,
}

pub struct Exhaustion<'d, const ID: u8 = 0> {
    pub retained: Option<super::Retained<'d, ID>>,
    pub done: Gate,
}

pub enum Check {
    Payload,
    Recycle,
    Budget,
}
