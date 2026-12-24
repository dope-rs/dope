use crate::codec;
use dope_tls::rustls;

/// why a connection failed
#[derive(Debug)]
pub enum Error {
    /// a transport error, and the frame type that caused it or 0
    Wire(codec::Code, u8),
    /// a TLS error, and the alert sent to the peer
    Tls(rustls::Error, u8),
}

impl Error {
    pub const fn code(&self) -> u16 {
        match self {
            Self::Wire(code, _) => *code as u16,
            Self::Tls(_, alert) => 0x100 | *alert as u16,
        }
    }
}

impl From<codec::Code> for Error {
    fn from(code: codec::Code) -> Self {
        Self::Wire(code, 0)
    }
}
