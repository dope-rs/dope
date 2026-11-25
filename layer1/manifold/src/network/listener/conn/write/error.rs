use crate::network::connection::egress::reserve::error;

use crate::network::listener::conn::write;

#[derive(Debug)]
pub enum Admission {
    Deferred(write::Deferred),
    Closed,
    Rejected(write::Reject),
}

#[derive(Debug)]
pub enum Cause {
    Payload(dope_net::link::egress::load::Error),
    Wire(dope_net::link::egress::WireError),
    Values { cause: error::Cause },
}
