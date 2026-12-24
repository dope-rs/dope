use std::io;

/// a message head, empty line included
#[derive(Clone, Debug)]
pub struct Head(pub String);

impl Head {
    pub fn read(peer: &mut impl io::Read) -> io::Result<Self> {
        Self::until(peer, "\r\n\r\n").map(Self)
    }

    /// reads up to and including `end`, not a byte more
    pub fn until(peer: &mut impl io::Read, end: &str) -> io::Result<String> {
        let mut text = Vec::new();
        while !text.ends_with(end.as_bytes()) {
            let mut byte = [0];
            peer.read_exact(&mut byte)?;
            text.extend(byte);
        }
        String::from_utf8(text).map_err(io::Error::other)
    }

    /// the value of a field, which must not repeat
    pub fn field(&self, name: &str) -> Option<&str> {
        let lines = self.0.lines().filter_map(|line| line.split_once(':'));
        let mut found = lines.filter(|(known, _value)| known.eq_ignore_ascii_case(name));
        let (_, value) = found.next()?;
        assert!(found.next().is_none(), "{name} twice in {self:?}");
        Some(value.trim())
    }
}

/// an HTTP/1.1 response
#[derive(Debug)]
pub struct Answer {
    pub status: u16,
    pub head: Head,
    pub body: Vec<u8>,
}

impl Answer {
    /// `line` is a verb and a path, `fields` are whole lines
    pub fn ask(
        peer: &mut (impl io::Read + io::Write),
        line: &str,
        fields: &str,
    ) -> io::Result<Self> {
        let head = format!("{line} HTTP/1.1\r\nHost: a\r\n{fields}\r\n");
        peer.write_all(head.as_bytes())?;
        Self::read(peer, line.starts_with("HEAD "))
    }

    /// like `ask`, with a body and its Content-Length
    pub fn send(
        peer: &mut (impl io::Read + io::Write),
        line: &str,
        fields: &str,
        body: &[u8],
    ) -> io::Result<Self> {
        let size = body.len();
        let head = format!("{line} HTTP/1.1\r\nHost: a\r\nContent-Length: {size}\r\n{fields}\r\n");
        peer.write_all(head.as_bytes())?;
        peer.write_all(body)?;
        Self::read(peer, false)
    }

    /// a chunked body in chunks of `step` bytes
    pub fn chunks(body: &[u8], step: usize) -> Vec<u8> {
        let mut wire = Vec::new();
        for part in body.chunks(step) {
            wire.extend(format!("{:x}\r\n", part.len()).as_bytes());
            wire.extend(part);
            wire.extend(b"\r\n");
        }
        wire.extend(b"0\r\n\r\n");
        wire
    }

    /// `is_bare`: a response to HEAD, without a body
    pub fn read(peer: &mut impl io::Read, is_bare: bool) -> io::Result<Self> {
        let head = Head::read(peer)?;
        let status = head.0.split(' ').nth(1).unwrap_or_default().parse();
        let status = status.map_err(|_letters| io::Error::other(head.0.clone()))?;
        let mut body = Vec::new();
        if is_bare || matches!(status, 100..200 | 204 | 304) {
            return Ok(Self { status, head, body });
        }
        if head.field("transfer-encoding") == Some("chunked") {
            while chunk(peer, &mut body)? != 0 {}
        } else if let Some(size) = head.field("content-length") {
            body.resize(size.parse().map_err(io::Error::other)?, 0);
            peer.read_exact(&mut body)?;
        } else {
            peer.read_to_end(&mut body)?;
        }
        Ok(Self { status, head, body })
    }

    /// the last response on a connection
    pub fn last(mut peer: impl io::Read) -> io::Result<Self> {
        let answer = Self::read(&mut peer, false)?;
        let mut rest = Vec::new();
        peer.read_to_end(&mut rest)?;
        assert!(rest.is_empty(), "{} behind it", rest.escape_ascii());
        Ok(answer)
    }

    /// asserts status and body
    #[track_caller]
    pub fn check(&self, status: u16, body: &[u8]) {
        let [said, body] = [&self.body, body].map(String::from_utf8_lossy);
        assert_eq!((self.status, said), (status, body), "{:?}", self.head);
    }
}

fn chunk(peer: &mut impl io::Read, body: &mut Vec<u8>) -> io::Result<usize> {
    let line = Head::until(peer, "\r\n")?;
    let size = usize::from_str_radix(line.trim_end(), 16).map_err(io::Error::other)?;
    let start = body.len();
    body.resize(start + size + 2, 0);
    peer.read_exact(&mut body[start..])?;
    if body.split_off(start + size) != b"\r\n" {
        use std::io::ErrorKind;
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(size)
}
