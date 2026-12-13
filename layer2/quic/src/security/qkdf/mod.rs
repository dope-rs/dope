use crate::security::crypto::error;
use rustls::{Side, crypto::aws_lc_rs::cipher_suite, quic};

use crate::{security::crypto, wire::packet::kind};
use crypto::op;

mod boundary;
pub mod origin;

pub(crate) use boundary::Boundary;

/// A sealed sender-origin marker for key provenance.
pub trait KeyOrigin: Boundary {}
impl KeyOrigin for origin::Local {}
impl KeyOrigin for origin::Peer {}

/// Both Initial directions admitted by one absolute-to-relative role mapping.
pub(crate) struct Pair {
    pub(crate) local: crypto::Key<kind::Initial, origin::Local, op::Seal>,
    pub(crate) peer: crypto::Key<kind::Initial, origin::Peer, op::Open>,
}

impl Pair {
    pub(crate) fn try_new(dcid: &[u8], side: Side) -> Result<Self, error::Error> {
        let suite = cipher_suite::TLS13_AES_128_GCM_SHA256
            .tls13()
            .and_then(|suite| suite.quic_suite())
            .ok_or(error::Error::InitialSuite)?;
        let keys = suite.keys(dcid, side, quic::Version::V1);
        Ok(Self {
            local: crypto::Key::try_new(keys.local)?,
            peer: crypto::Key::try_new(keys.remote)?,
        })
    }
}
