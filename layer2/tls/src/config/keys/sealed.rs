use std::{ptr, sync::Arc};

use rustls::{
    CertificateError, Error, InconsistentKeys, crypto::aws_lc_rs::sign,
    pki_types::PrivatePkcs8KeyDer, sign::SigningKey,
};

use crate::config::keys::SPKI;

/// RFC 8410 Ed25519 PKCS#8 PrivateKeyInfo prefix.
const PKCS8: [u8; 16] = [
    0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20,
];

pub(super) fn try_load(seed: &[u8; 32]) -> Result<(Arc<dyn SigningKey>, [u8; 32]), crate::Error> {
    let mut encoded = [0; PKCS8.len() + 32];
    encoded[..PKCS8.len()].copy_from_slice(&PKCS8);
    encoded[PKCS8.len()..].copy_from_slice(seed);
    let result = sign::any_eddsa_type(&PrivatePkcs8KeyDer::from(encoded.as_slice()));
    // SAFETY: the native key no longer borrows this live, exclusive DER array.
    unsafe { ptr::write_volatile(&raw mut encoded, [0; PKCS8.len() + 32]) };
    let key = result?;
    let spki = key
        .public_key()
        .ok_or_else(|| Error::InconsistentKeys(InconsistentKeys::Unknown))?;
    let public = spki
        .as_ref()
        .strip_prefix(&SPKI)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(|| Error::InvalidCertificate(CertificateError::BadEncoding))?;
    drop(spki);
    Ok((key, public))
}
