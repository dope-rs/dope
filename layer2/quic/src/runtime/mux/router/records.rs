use crate::wire::packet::cid;

pub(in crate::runtime) enum AddressProof {
    Unvalidated,
    Retry { odcid: cid::Id },
    NewToken,
}
