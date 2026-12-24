use dope_manifold::io::layer;
use rustls::pki_types::pem;
use std::{error, fmt, path};

/// unusable files or settings
#[derive(Debug)]
pub enum Invalid {
    File(path::PathBuf, pem::Error),
    Empty(path::PathBuf),
    Tls(rustls::Error),
}

impl From<rustls::Error> for Invalid {
    fn from(error: rustls::Error) -> Self {
        Self::Tls(error)
    }
}

impl From<Invalid> for layer::Refused {
    fn from(cause: Invalid) -> Self {
        Self::new(cause)
    }
}

impl fmt::Display for Invalid {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::File(file, error) => write!(out, "Cannot read {} ({error}).", file.display()),
            Self::Empty(file) => write!(out, "{} contains no certificates.", file.display()),
            Self::Tls(rustls::Error::Other(error)) => write!(out, "{error}."),
            Self::Tls(error) => write!(out, "TLS configuration failed ({error})."),
        }
    }
}

impl error::Error for Invalid {}
