use std::io;

/// a frame of a request stream
#[derive(Debug, Eq, PartialEq)]
pub struct Frame {
    pub kind: u64,
    pub body: Vec<u8>,
}

/// a response, read from a whole stream
#[derive(Debug, Eq, PartialEq)]
pub struct Answer {
    pub status: u16,
    /// the body, one part per DATA frame
    pub parts: Vec<Vec<u8>>,
}

impl Frame {
    /// an encoded frame
    pub fn wire(kind: u8, body: &[u8]) -> Vec<u8> {
        let size = match body.len() as u32 {
            size @ ..0x40 => vec![size as u8],
            size @ ..0x4000 => (0x4000 | size as u16).to_be_bytes().into(),
            size => (0x8000_0000 | size).to_be_bytes().into(),
        };
        [&[kind], &size[..], body].concat()
    }

    /// a literal header field
    pub fn field(name: &str, value: &str) -> Vec<u8> {
        let front = match name.len() as u8 {
            size @ ..7 => vec![0x20 | size],
            size => vec![0x27, size - 7],
        };
        let size = [value.len() as u8];
        [&front, name.as_bytes(), &size, value.as_bytes()].concat()
    }

    /// a HEADERS frame, `verb` is a static table index
    pub fn head(verb: u8, path: &str, fields: &[u8]) -> Vec<u8> {
        let front = [0, 0, 0xc0 | verb, 0xd7, 0x51, path.len() as u8];
        Self::wire(1, &[&front, path.as_bytes(), b"\x50\x01a", fields].concat())
    }

    pub fn read(peer: &mut impl io::Read) -> io::Result<Self> {
        let kind = number(peer)?;
        let mut body = vec![0; number(peer)? as usize];
        peer.read_exact(&mut body)?;
        Ok(Self { kind, body })
    }
}

impl Answer {
    /// skips interim (1xx) responses
    pub fn read(mut bytes: &[u8]) -> io::Result<Self> {
        let status = loop {
            match status(&Frame::read(&mut bytes)?)? {
                100..200 => {}
                status => break status,
            }
        };
        let mut parts = Vec::new();
        while !bytes.is_empty() {
            let frame = Frame::read(&mut bytes)?;
            if frame.kind != 0 {
                use std::io::ErrorKind;
                return Err(ErrorKind::InvalidData.into());
            }
            parts.push(frame.body);
        }
        Ok(Self { status, parts })
    }
}

/// a variable-length integer
fn number(peer: &mut impl io::Read) -> io::Result<u64> {
    let mut bytes = [0; 8];
    peer.read_exact(&mut bytes[..1])?;
    let size = 1 << (bytes[0] >> 6);
    bytes[0] &= 63;
    peer.read_exact(&mut bytes[1..size])?;
    Ok(u64::from_be_bytes(bytes) >> (64 - 8 * size))
}

fn status(head: &Frame) -> io::Result<u16> {
    const NEAR: [u16; 5] = [103, 200, 304, 404, 503];
    const FAR: [u16; 9] = [100, 204, 206, 302, 400, 403, 421, 425, 500];
    match (head.kind, &head.body[..]) {
        (1, [0, 0, row @ 0xd8..0xdd, ..]) => Ok(NEAR[usize::from(row - 0xd8)]),
        (1, [0, 0, 0xff, row @ ..9, ..]) => Ok(FAR[usize::from(*row)]),
        (1, [0, 0, 0x5f, 10, 3, digits @ ..]) => {
            let digits = digits.iter().take(3).map(|digit| u16::from(*digit) & 15);
            Ok(digits.fold(0, |number, digit| 10 * number + digit))
        }
        _ => {
            use std::io::Error;
            Err(Error::other(format!("no status in {head:?}")))
        }
    }
}
