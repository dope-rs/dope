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
    dope_test::harness::signals::Gate,
    o3::buffer::bytes::bounded,
    std::{cell::Cell, collections::VecDeque, net, rc::Rc},
};

pub struct Event {
    pub addr: net::SocketAddr,
    pub outcome: Outcome,
    pub payload: bounded::Value<Vec<u8>>,
}

pub struct Owners<'d> {
    pub(crate) queued: Option<owners::Queued<'d, KeyTag<0>>>,
    pub(crate) flight: Option<
        route::Operation<'d, <KeyTag<0> as route::Materialize<kind::Send>>::With, kind::Send>,
    >,
}

pub struct FailingSend<'d> {
    pub addr: net::SocketAddr,
    pub(crate) pending: VecDeque<Vec<u8>>,
    pub(crate) active: Owners<'d>,
    pub prior: Owners<'d>,
    pub accepted: Option<clock::Moment<'d>>,
    pub settled: Gate,
    pub received: Gate,
    pub events: Rc<Cell<Vec<Event>>>,
}

pub struct Reinstall<'a, 'd> {
    pub addr: net::SocketAddr,
    pub queued: &'a mut Vec<owners::Queued<'d, KeyTag<0>>>,
    pub flights: &'a mut Vec<
        route::Operation<'d, <KeyTag<0> as route::Materialize<kind::Send>>::With, kind::Send>,
    >,
    pub received: &'a Cell<Vec<Result<net::SocketAddr, ReceiveError>>>,
    pub current: Owners<'d>,
    pub settled: Gate,
}
