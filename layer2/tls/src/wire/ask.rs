/// cleartext request before TLS, as in PostgreSQL's SSLRequest
#[derive(Clone, Copy)]
pub struct Ask {
    pub(crate) words: &'static [u8],
    pub(crate) yes: u8,
    pub(crate) no: Option<u8>,
}
