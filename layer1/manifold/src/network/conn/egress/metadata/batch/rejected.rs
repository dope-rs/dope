use crate::network::conn::egress;
use dope_net::link::egress::Rejection;

#[must_use]
#[derive(Debug)]
pub struct Rejected<T> {
    pub load: egress::NonEmpty<T>,
    pub reason: Rejection,
}
