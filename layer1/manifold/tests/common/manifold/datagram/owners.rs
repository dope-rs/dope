use {
    dope_core::{
        dope_sys::io::reactor::event::kind,
        driver::{
            route::{self, KeyTag},
            schedule::clock,
        },
        io::datagram::ReceiveError,
    },
    dope_manifold::network::datagram::send::{Outcome, owners},
    dope_test::harness::signals::{Gate, Progress as _},
    o3::buffer::bytes::bounded,
    std::{cell::Cell, collections::VecDeque, net, rc::Rc},
};

pub struct Event {
    pub addr: net::SocketAddr,
    pub outcome: Outcome,
    pub payload: bounded::Value<Vec<u8>>,
}

type Flight<'d, const ID: u8> =
    route::Operation<'d, <KeyTag<ID> as route::Materialize<kind::Send>>::With, kind::Send>;

#[derive(Default)]
pub struct Owners<'d, const ID: u8 = 0> {
    pub(crate) queued: Option<owners::Queued<'d, KeyTag<ID>>>,
    pub(crate) flight: Option<Flight<'d, ID>>,
}

pub struct FailingSend<'d, const ID: u8 = 0> {
    pub addr: net::SocketAddr,
    pub(crate) pending: VecDeque<Vec<u8>>,
    pub(crate) active: Owners<'d, ID>,
    pub prior: Owners<'d, ID>,
    pub accepted: Option<clock::Moment<'d>>,
    pub settled: Gate,
    pub received: Gate,
    pub events: Rc<Cell<Vec<Event>>>,
}

pub struct Sequence<'a, 'd, const ID: u8> {
    pub last: bool,
    pub addr: net::SocketAddr,
    pub queued: &'a mut Vec<owners::Queued<'d, KeyTag<ID>>>,
    pub flights: &'a mut Vec<Flight<'d, ID>>,
    pub received: &'a Cell<Vec<Result<net::SocketAddr, ReceiveError>>>,
    pub current: Owners<'d, ID>,
    pub settled: Gate,
}

impl<const ID: u8> Sequence<'_, '_, ID> {
    pub(crate) fn is_ready(&self) -> bool {
        self.current.queued.is_none() && self.current.flight.is_none() && self.settled.hits() < 2
    }
}
