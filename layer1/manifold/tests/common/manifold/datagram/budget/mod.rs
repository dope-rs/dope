pub mod capacity;
pub mod shutdown;

use dope_test::harness::signals::Gate;

pub struct Receive<'d, const ID: u8 = 0> {
    pub retained: Option<super::Retained<'d, ID>>,
    pub capacity: usize,
    pub done: Gate,
}
