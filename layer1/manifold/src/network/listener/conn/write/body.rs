use crate::network::conn::egress::{self, reserve::exact};
use crate::network::listener::conn::write;

pub(in crate::network::listener) type Slot<'body, S, G, K> =
    o3::mem::slot::Occupied<'body, (egress::NonEmpty<S, G>, K)>;
pub(in crate::network::listener) type Admission<'body, S, G, K> =
    Result<(), o3::mem::Rejected<Slot<'body, S, G, K>, Error>>;

pub enum Error {
    Deferred(write::Deferred),
    Closed,
    Unavailable(exact::Failure),
    Rejected(egress::Reject),
}
