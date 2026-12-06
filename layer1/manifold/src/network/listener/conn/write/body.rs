use crate::network::conn::egress::{self, reserve::exact};
use crate::network::listener::conn::write;

pub enum Error {
    Deferred(write::Deferred),
    Closed,
    Unavailable(exact::Failure),
    Rejected(egress::Reject),
}
