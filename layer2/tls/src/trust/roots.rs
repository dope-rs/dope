use std::path;

/// adds the certificates in `file`: one in DER, or any number in PEM
pub(super) fn add(
    store: &mut rustls::RootCertStore,
    file: &path::Path,
) -> Result<(), crate::Invalid> {
    use rustls::pki_types::{
        CertificateDer,
        pem::{Error, PemObject},
    };
    use std::fs::read;
    let bytes = read(file).map_err(|e| crate::Invalid::File(file.into(), Error::Io(e)))?;
    if bytes.first() == Some(&0x30) {
        store.add(CertificateDer::from(bytes))?;
        return Ok(());
    }
    let known = store.len();
    for item in CertificateDer::pem_slice_iter(&bytes) {
        store.add(item.map_err(|e| crate::Invalid::File(file.into(), e))?)?;
    }
    if store.len() == known {
        return Err(crate::Invalid::Empty(file.into()));
    }
    Ok(())
}
