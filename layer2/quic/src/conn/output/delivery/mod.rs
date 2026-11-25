mod states;

pub(in crate::conn) use crate::conn::wire::crypto::tx::Key as CryptoKey;
pub(in crate::conn) use states::{Control, Crypto};

pub(in crate::conn) type StreamKey =
    crate::conn::machine::storage::Key<crate::conn::stream::state::transmit::log::NodeTag>;
