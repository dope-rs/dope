use rustls::{crypto, sign};
use std::{error, fmt, path};

#[derive(Debug)]
struct Apart {
    cert: path::PathBuf,
    key: path::PathBuf,
    error: rustls::Error,
}

impl fmt::Display for Apart {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        use rustls::InconsistentKeys;
        let cert = self.cert.display();
        let key = self.key.display();
        match self.error {
            rustls::Error::InconsistentKeys(InconsistentKeys::KeyMismatch) => {
                write!(out, "{key} does not belong to {cert}")
            }
            _ => write!(out, "Cannot load {cert} and {key} ({})", self.error),
        }
    }
}

impl error::Error for Apart {}

/// loads a certificate chain and its key from PEM files
pub(crate) fn load(
    cert: &path::Path,
    key: &path::Path,
    provider: &crypto::CryptoProvider,
) -> Result<sign::CertifiedKey, crate::Invalid> {
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
    let chain = CertificateDer::pem_file_iter(cert)
        .and_then(|items| items.collect::<Result<Vec<_>, _>>())
        .map_err(|e| crate::Invalid::File(cert.into(), e))?;
    if chain.is_empty() {
        return Err(crate::Invalid::Empty(cert.into()));
    }
    let der = PrivateKeyDer::from_pem_file(key).map_err(|e| crate::Invalid::File(key.into(), e))?;
    sign::CertifiedKey::from_der(chain, der, provider).map_err(|error| {
        use std::sync::Arc;
        let cause = Apart {
            cert: cert.into(),
            key: key.into(),
            error,
        };
        crate::Invalid::Tls(rustls::OtherError(Arc::new(cause)).into())
    })
}
