use crate::packet;
use aws_lc_rs::{error, hmac};
use dope_manifold::io::layer;
use std::path;

/// key for stateless reset tokens (RFC 9000, 10.3)
#[derive(Clone)]
pub struct Reset(hmac::Key);

impl Reset {
    /// the same `secret` and `host` give the same tokens after a restart
    pub fn new(secret: &[u8], host: &str) -> Result<Self, error::Unspecified> {
        use aws_lc_rs::{
            hkdf::{HKDF_SHA256, Salt},
            hmac::HMAC_SHA256,
        };
        let salt = Salt::new(HKDF_SHA256, host.as_bytes());
        let key = salt.extract(secret);
        Ok(Self(key.expand(&[b"dope quic reset"], HMAC_SHA256)?.into()))
    }

    /// the same out of the file that holds the key of a certificate
    pub fn read(key: &path::Path, host: &str) -> Result<Self, layer::Refused> {
        use dope_tls::{
            Invalid,
            rustls::pki_types::{PrivateKeyDer, pem::PemObject as _},
        };
        let secret =
            PrivateKeyDer::from_pem_file(key).map_err(|cause| Invalid::File(key.into(), cause))?;
        Self::new(secret.secret_der(), host).map_err(layer::Refused::new)
    }

    pub(super) fn token(&self, id: packet::Id) -> [u8; 16] {
        use aws_lc_rs::hmac::sign;
        sign(&self.0, &id.bytes()).as_ref().as_chunks().0[0]
    }
}
