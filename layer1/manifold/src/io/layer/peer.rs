//! whom a client wants to meet

use std::path;

pub struct Peer<'a> {
    /// its name or its address, as its certificate has it
    pub name: &'a str,
    pub trust: Trust<'a>,
    /// the files of our own certificate and of its key
    pub identity: Option<(&'a path::Path, &'a path::Path)>,
    pub alpn: &'a [&'a [u8]],
    pub ask: Option<Ask>,
}

/// what has to be right in its certificate; signed by whom browsers know, or by those in the file alone
pub enum Trust<'a> {
    /// who signed it, and the name
    Full(Option<&'a path::Path>),
    /// who signed it
    Chain(Option<&'a path::Path>),
    /// nothing
    Any,
}

/// words in the clear in front of TLS, as in PostgreSQL's SSLRequest
#[derive(Clone, Copy)]
pub struct Ask {
    pub words: &'static [u8],
    /// the peer's word for TLS
    pub yes: u8,
    /// its word for going on in the clear, `None` if that will not do
    pub no: Option<u8>,
}
