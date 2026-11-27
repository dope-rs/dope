use std::{cell::Cell, collections::VecDeque, net, rc::Rc};

use dope_core::{
    driver::{route::KeyTag, schedule::clock},
    io::datagram::ReceiveError,
};
use dope_manifold::network::datagram::send::{Outcome, owners};
use dope_test::harness::signals::Gate;
use o3::buffer::bytes::bounded;

pub struct Event {
    pub addr: net::SocketAddr,
    pub outcome: Outcome,
    pub payload: Option<bounded::Value<Vec<u8>>>,
}

pub struct Owners<'d> {
    pub(crate) queued: Option<owners::Queued<'d, KeyTag<0>>>,
    pub(crate) flight: Option<owners::Flight<'d, KeyTag<0>>>,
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

pub struct Reinstallation<'a, 'd> {
    pub addr: net::SocketAddr,
    pub queued: &'a mut Vec<owners::Queued<'d, KeyTag<0>>>,
    pub flights: &'a mut Vec<owners::Flight<'d, KeyTag<0>>>,
    pub received: &'a Cell<Vec<Result<net::SocketAddr, ReceiveError>>>,
    pub current: Owners<'d>,
    pub settled: Gate,
}
