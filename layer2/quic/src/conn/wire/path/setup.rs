use crate::conn::life::{options, tls::clients};
use crate::runtime::routing;
use crate::security::secrets;
use crate::wire::packet::cid;

pub(in crate::conn) struct Setup<'a> {
    pub identities: Identities,
    pub tokens: Tokens,
    pub stateless_reset_secret: Option<secrets::Reset>,
    pub options: options::Identity<'a>,
}

pub(in crate::conn) struct Identities {
    pub local_cid: cid::Id,
    pub original_dcid: cid::Id,
    pub peer_cid: cid::Id,
    pub peer_first_scid: Option<cid::Id>,
}

pub(in crate::conn) enum Tokens {
    Client {
        initial: Vec<u8>,
        shard: Option<routing::Shard>,
        auth: Option<clients::Authority>,
    },
    Server(Option<NewToken>),
}

pub(in crate::conn) enum NewToken {
    Queued,
    Issued([u8; secrets::Address::WIRE_LEN]),
}
