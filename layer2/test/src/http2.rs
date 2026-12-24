use std::{io, net};

/// an HTTP/2 client that works frame by frame
pub struct Peer(pub net::TcpStream);

/// a frame: type, flags, stream and payload
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Frame {
    pub kind: u8,
    pub bits: u8,
    pub id: u32,
    pub body: Vec<u8>,
}

impl Peer {
    pub const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

    /// a new connection to `addr`
    pub fn dial(addr: net::SocketAddr) -> io::Result<Self> {
        use crate::Server;
        Self::open(Server::reach(addr)?)
    }

    /// exchanges settings
    pub fn open(wire: net::TcpStream) -> io::Result<Self> {
        use std::io::Write as _;
        let mut peer = Self(wire);
        peer.0.write_all(Self::PREFACE)?;
        peer.send(4, 0, 0, b"")?;
        peer.take(4, 0, 0)?;
        peer.take(8, 0, 0)?;
        peer.take(4, 1, 0)?;
        peer.send(4, 1, 0, b"")?;
        Ok(peer)
    }

    pub fn frame(kind: u8, bits: u8, id: u32, body: &[u8]) -> Vec<u8> {
        let [_, a, b, c] = (body.len() as u32).to_be_bytes();
        let [d, e, f, g] = id.to_be_bytes();
        [&[a, b, c, kind, bits, d, e, f, g], body].concat()
    }

    /// a literal header field
    pub fn field(name: &str, value: &str) -> Vec<u8> {
        let (name, value) = (name.as_bytes(), value.as_bytes());
        [&[0, name.len() as u8], name, &[value.len() as u8], value].concat()
    }

    /// a HEADERS frame, `method` is a static table index
    pub fn head(id: u32, method: u8, path: &str, fields: &[u8], is_last: bool) -> Vec<u8> {
        let start = [0x80 | method, 0x86, 1, 1, b'a', 4, path.len() as u8];
        let block = [&start, path.as_bytes(), fields].concat();
        Self::frame(1, 4 | u8::from(is_last), id, &block)
    }

    /// the status at the start of a response head
    pub fn status(head: &[u8]) -> io::Result<u16> {
        const ROWS: [u16; 7] = [200, 204, 206, 304, 400, 404, 500];
        match head {
            [row @ 0x88..=0x8e, ..] => Ok(ROWS[usize::from(row - 0x88)]),
            [0x08 | 0x48, 3, digits @ ..] => {
                let digits = digits.iter().take(3).map(|digit| u16::from(*digit) & 15);
                Ok(digits.fold(0, |number, digit| 10 * number + digit))
            }
            _ => Err(io::Error::other(format!("no status in {head:?}"))),
        }
    }

    pub fn send(&mut self, kind: u8, bits: u8, id: u32, body: &[u8]) -> io::Result<()> {
        use std::io::Write as _;
        self.0.write_all(&Self::frame(kind, bits, id, body))
    }

    pub fn get(&mut self, id: u32, path: &str) -> io::Result<()> {
        use std::io::Write as _;
        self.0.write_all(&Self::head(id, 2, path, b"", true))
    }

    /// cancels a stream
    pub fn reset(&mut self, id: u32) -> io::Result<()> {
        self.send(3, 0, id, &8u32.to_be_bytes())
    }

    /// waits until the server has read everything sent
    pub fn ping(&mut self) -> io::Result<()> {
        self.send(6, 0, 0, b"barrier!")?;
        assert_eq!(self.take(6, 1, 0)?, b"barrier!");
        Ok(())
    }

    /// expects a 200 head and `body` in the next two frames
    pub fn answer(&mut self, id: u32, body: &[u8]) -> io::Result<()> {
        let head = self.take(1, 4, id)?;
        assert!(head.starts_with(&[0x88]), "{head:?}");
        assert_eq!(self.take(0, 1, id)?, body);
        Ok(())
    }

    pub fn read(&mut self) -> io::Result<Frame> {
        use std::io::ErrorKind;
        self.more()?.ok_or(ErrorKind::UnexpectedEof.into())
    }

    /// the next frame, `None` at the end of the connection
    pub fn more(&mut self) -> io::Result<Option<Frame>> {
        use std::io::{Read as _, copy};
        let mut head = [0; 9];
        if copy(&mut self.0.by_ref().take(1), &mut &mut head[..1])? == 0 {
            return Ok(None);
        }
        self.0.read_exact(&mut head[1..])?;
        let [a, b, c, kind, bits, d, e, f, g] = head;
        let mut body = vec![0; u32::from_be_bytes([0, a, b, c]) as usize];
        self.0.read_exact(&mut body)?;
        let id = u32::from_be_bytes([d, e, f, g]);
        Ok(Some(Frame {
            kind,
            bits,
            id,
            body,
        }))
    }

    /// the payload of the next frame, which must match
    #[track_caller]
    pub fn take(&mut self, kind: u8, bits: u8, id: u32) -> io::Result<Vec<u8>> {
        let frame = self.read()?;
        if (frame.kind, frame.bits, frame.id) != (kind, bits, id) {
            use std::panic::Location;
            let place = Location::caller();
            let cause = format!("{place}: {frame:?} is no {kind}, {bits}, {id}");
            return Err(io::Error::other(cause));
        }
        Ok(frame.body)
    }
}
