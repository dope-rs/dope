use crate::common::rfc;

/// connection IDs in the transport parameters
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Ids {
    pub(crate) first: Option<rfc::Cid>,
    pub(crate) own: Option<rfc::Cid>,
    pub(crate) retry: Option<rfc::Cid>,
    pub(crate) reset: Option<[u8; 16]>,
    /// active_connection_id_limit
    pub(crate) most: u64,
}
