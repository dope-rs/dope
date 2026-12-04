use crate::network::{conn::egress, listener::conn::write};

#[derive(Debug)]
pub enum Admission {
    Deferred(write::Deferred),
    Closed,
    Rejected(egress::Reject),
}
