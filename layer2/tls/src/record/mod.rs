mod come;
mod go;
mod key;

pub(crate) use come::{Come, Next};
pub(crate) use go::{Go, Page};
pub(crate) use key::{Open, Seal};

/// record type `handshake`
pub(crate) const SHAKE: u8 = 22;
/// record type `application_data`, the highest one
pub(crate) const DATA: u8 = 23;

pub(crate) const HEAD: usize = 5;
pub(crate) const PLAIN: usize = 1 << 14;
/// explicit nonce of TLS 1.2 GCM
pub(crate) const LEAD: usize = 8;
pub(crate) const TAG: usize = 16;
/// largest overhead of a record after its header
pub(crate) const TAIL: usize = LEAD + TAG;
pub(crate) const MOST: usize = HEAD + PLAIN + 256;
pub(crate) const ALERT: usize = HEAD + 2 + TAIL;
pub(crate) const RENEW: usize = HEAD + 5 + TAIL;
/// space kept free for the record's own overhead and one alert
pub(crate) const MARGIN: usize = HEAD + TAIL + ALERT;

/// a protocol violation, and the alert to send
pub(crate) struct Breach(Box<(Option<rustls::AlertDescription>, rustls::Error)>);

impl Breach {
    #[cold]
    pub(crate) fn new(
        say: impl Into<Option<rustls::AlertDescription>>,
        cause: impl Into<rustls::Error>,
    ) -> Self {
        Self(Box::new((say.into(), cause.into())))
    }

    pub(crate) fn open(self) -> (Option<rustls::AlertDescription>, rustls::Error) {
        *self.0
    }
}

pub(crate) struct Record<'a> {
    pub(crate) kind: u8,
    pub(crate) body: &'a [u8],
    pub(crate) bytes: &'a [u8],
}

pub(crate) fn whole(bytes: &[u8]) -> Option<Record<'_>> {
    let &[kind, major, _, a, b] = bytes.first_chunk()?;
    let len = u16::from_be_bytes([a, b]) as usize;
    let bytes = if !(20..=DATA).contains(&kind) || major != 3 || len == 0 || len > PLAIN + 2048 {
        &bytes[..HEAD]
    } else {
        bytes.get(..HEAD + len)?
    };
    Some(Record {
        kind,
        body: &bytes[HEAD..],
        bytes,
    })
}
