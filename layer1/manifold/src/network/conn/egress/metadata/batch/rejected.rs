use crate::network::conn::egress;

#[must_use]
#[derive(Debug)]
pub struct Rejected<T> {
    pub load: egress::NonEmpty<T>,
    pub reason: dope_net::link::egress::Rejection,
}
