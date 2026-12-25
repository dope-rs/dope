use std::path;

/// the certificates in `file`: one in DER, or any number in PEM
pub(super) fn read(file: &path::Path) -> Result<rustls::RootCertStore, crate::Invalid> {
    use rustls::pki_types::{
        CertificateDer,
        pem::{Error, PemObject},
    };
    use std::fs;
    let mut store = rustls::RootCertStore::empty();
    let bytes = fs::read(file).map_err(|e| crate::Invalid::File(file.into(), Error::Io(e)))?;
    if bytes.first() == Some(&0x30) {
        store.add(CertificateDer::from(bytes))?;
        return Ok(store);
    }
    for item in CertificateDer::pem_slice_iter(&bytes) {
        store.add(item.map_err(|e| crate::Invalid::File(file.into(), e))?)?;
    }
    if store.is_empty() {
        return Err(crate::Invalid::Empty(file.into()));
    }
    Ok(store)
}
