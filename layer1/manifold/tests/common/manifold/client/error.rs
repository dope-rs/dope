use dope_manifold::client::attempt;
use dope_manifold::network::connection::egress;
use dope_manifold::network::connection::egress::reserve::exact;
use dope_manifold::network::connection::pool::change::opening;

use crate::common::manifold::client::{
    connect, finish, kind, probe, send, side, switch, switch::decode,
};

#[derive(Debug)]
pub enum Error {
    Connect(attempt::ConnectFault),
    Exhaust(opening::Exhaustion),
    Open(opening::Exhaustion),
    Receive(dope_core::Errno),
    Truncated(crate::common::contract::codec::errors::Truncated),
    Enqueue(dope_net::link::egress::Rejection),
    Admit(exact::Failure),
    Decode(decode::Error),
    Send(send::Error),
    Finish(finish::Error),
    Probe(probe::Error),
    Connection(connect::Error),
    Switch(switch::Error),
    Kind(kind::Error),
    Side(side::Error),
}

impl From<connect::Error> for Error {
    fn from(cause: connect::Error) -> Self {
        Self::Connection(cause)
    }
}
