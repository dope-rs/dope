use rustls::unbuffered;

/// most bytes kept of a message of the handshake that has not come whole
pub(crate) const KEPT: usize = 0xffff;

/// record type `handshake`
pub(crate) const SHAKE: u8 = 22;
/// record type `application_data`
pub(crate) const DATA: u8 = 23;
/// record type `heartbeat`, the highest one that rustls knows
const BEAT: u8 = 24;

pub(crate) const HEAD: usize = 5;
/// most text of a record
pub(crate) const PLAIN: usize = 1 << 14;
pub(crate) const TAG: usize = 16;
/// largest overhead of a record after its header, with the explicit nonce of TLS 1.2
pub(crate) const TAIL: usize = 8 + TAG;
pub(crate) const MOST: usize = HEAD + PLAIN + 256;
const ALERT: usize = HEAD + 2 + TAIL;
/// a KeyUpdate
pub(crate) const RENEW: usize = HEAD + 5 + TAIL;
/// kept free behind the records of a turn: for one alert and one KeyUpdate
pub(crate) const REST: usize = ALERT + RENEW;
/// `REST` and the overhead of the record in front of it
pub(crate) const MARGIN: usize = HEAD + TAIL + REST;

pub(crate) struct Record<'a> {
    pub(crate) kind: u8,
    pub(crate) body: &'a [u8],
    pub(crate) bytes: &'a [u8],
}

/// puts what rustls wants to send behind `output`
pub(crate) fn encode<D>(data: &mut unbuffered::EncodeTlsData<'_, D>, output: &mut Vec<u8>) {
    use dope_sys::kernel::raw::Native;
    use rustls::unbuffered::EncodeError;
    let Err(EncodeError::InsufficientSize(size)) = data.encode(&mut []) else {
        Native::invalid(format_args!("TLS encoded length"))
    };
    let at = output.len();
    output.resize(at + size.required_size, 0);
    if !matches!(data.encode(&mut output[at..]), Ok(n) if n == size.required_size) {
        Native::invalid(format_args!("TLS encode"))
    }
}

/// the first record once it is complete, and only its header if that is malformed
pub(crate) fn whole(bytes: &[u8]) -> Option<Record<'_>> {
    let &[kind, major, _, a, b] = bytes.first_chunk()?;
    let len = u16::from_be_bytes([a, b]) as usize;
    let bytes = if !(20..=BEAT).contains(&kind) || major != 3 || len == 0 || len > PLAIN + 2048 {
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
