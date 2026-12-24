use crate::packet;

/// connection IDs in the transport parameters (RFC 9000, 18.2)
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Ids {
    pub(crate) first: Option<packet::Cid>,
    pub(crate) own: Option<packet::Cid>,
    pub(crate) retry: Option<packet::Cid>,
    pub(crate) reset: Option<[u8; 16]>,
    pub(crate) most: u64,
}
