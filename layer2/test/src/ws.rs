use std::io;

/// request fields of a WebSocket handshake, with the example key of RFC 6455
pub const LINK: &str = "Upgrade: websocket\r\nConnection: Upgrade\r\n";
pub const VERSION: &str = "Sec-WebSocket-Version: 13\r\n";
pub const KEY: &str = "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n";

/// the server's reply to that key
pub const ACCEPT: &str = "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=";

/// a frame: first byte, payload and client mask
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Frame {
    pub code: u8,
    pub body: Vec<u8>,
    pub mask: Option<[u8; 4]>,
}

impl Frame {
    pub fn wire(code: u8, body: &[u8], mask: Option<[u8; 4]>) -> Vec<u8> {
        let mark = u8::from(mask.is_some()) << 7;
        let mut wire = vec![code];
        match body.len() {
            size @ 0..=125 => wire.push(mark | size as u8),
            size @ 126..=65535 => {
                wire.push(mark | 126);
                wire.extend((size as u16).to_be_bytes());
            }
            size => {
                wire.push(mark | 127);
                wire.extend((size as u64).to_be_bytes());
            }
        }
        wire.extend(mask.iter().flatten());
        wire.extend(masked(body, mask));
        wire
    }

    pub fn read(peer: &mut impl io::Read) -> io::Result<Self> {
        let mut head = [0; 2];
        peer.read_exact(&mut head)?;
        let [code, size] = head;
        let mut long = [0; 8];
        let from = match size & 127 {
            126 => 6,
            127 => 0,
            size => {
                long[7] = size;
                8
            }
        };
        peer.read_exact(&mut long[from..])?;
        let mask = if size & 128 == 0 {
            None
        } else {
            let mut mask = [0; 4];
            peer.read_exact(&mut mask)?;
            Some(mask)
        };
        let mut body = vec![0; u64::from_be_bytes(long) as usize];
        peer.read_exact(&mut body)?;
        let body = masked(&body, mask).collect();
        Ok(Self { code, body, mask })
    }
}

fn masked(body: &[u8], mask: Option<[u8; 4]>) -> impl Iterator<Item = u8> {
    let mask = mask.unwrap_or_default();
    body.iter()
        .enumerate()
        .map(move |(at, byte)| byte ^ mask[at % 4])
}
