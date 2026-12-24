use crate::packet;
use dope_tls::{aws_lc_rs::error, crypto};

/// key for stateless reset tokens (RFC 9000, 10.3)
pub struct Reset(crypto::Key);

impl Reset {
    /// the same `secret` and `host` give the same tokens after a restart
    pub fn new(secret: &[u8], host: &str) -> Result<Self, error::Unspecified> {
        use dope_tls::{
            crypto::{Prk, Sha256},
            zeroize::Zeroizing,
        };
        let key = Prk::try_extract(host.as_bytes(), secret)?;
        let mut bytes = Zeroizing::new([0; 32]);
        key.try_expand(b"dope quic reset", &mut bytes)?;
        Ok(Self(Sha256::hmac().try_key(&bytes[..])?))
    }

    pub(super) fn token(&self, id: packet::Id) -> [u8; 16] {
        use dope_tls::crypto::Slot;
        let mut slot = Slot::EMPTY;
        let mut mac = self.0.start(&mut slot);
        mac.update(&id.bytes());
        *mac.prefix()
    }
}
