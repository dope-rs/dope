use crate::{record, server::line};
use dope::timer;
use dope_manifold::io;

const MOST: usize = 0xffff;

pub(crate) struct Hello<'d, S: crate::Side<'d>> {
    /// taken on the first error
    side: Option<S>,
    pub(crate) conn: S::Conn,
    place: Option<line::Place<'d>>,
    front: Front,
    input: Vec<u8>,
    output: Vec<u8>,
    pub(crate) due: timer::Due,
    end: Option<Result<(), rustls::Error>>,
}

/// header of the current handshake message, and bytes received of it
struct Front {
    bytes: [u8; 4],
    got: usize,
}

impl<'d, S: crate::Side<'d>> Hello<'d, S> {
    pub(crate) fn new(side: S, now: timer::Tick) -> Result<Self, rustls::Error> {
        let mut hello = Self {
            conn: side.start()?,
            place: side.line().map(line::Place::new),
            front: Front {
                bytes: [0; 4],
                got: 0,
            },
            input: Vec::new(),
            output: Vec::new(),
            due: now.after(side.limit()),
            end: None,
            side: Some(side),
        };
        if !S::SERVER {
            hello.step();
        }
        Ok(hello)
    }

    pub(crate) fn fault(&self) -> Option<&rustls::Error> {
        self.end.as_ref()?.as_ref().err()
    }

    /// `None` once the handshake is done
    pub(crate) fn turn<I: io::Io<'d, Peer = ()>>(
        &mut self,
        wire: &mut I,
    ) -> Result<Option<io::Step>, rustls::Error> {
        let mut wrote = false;
        loop {
            use crate::record::{SHAKE, whole};
            use rustls::ProtocolVersion;
            while !self.output.is_empty() {
                match wire.pour((), &self.output) {
                    Ok(n) => {
                        self.output.drain(..n);
                        wrote = true;
                    }
                    Err(stall) => return Ok(Some(io::Step::Again(stall.why()))),
                }
            }
            if wrote && self.fault().is_some() {
                return Ok(Some(if S::SERVER {
                    io::Step::Close
                } else {
                    use dope_manifold::io::Why;
                    io::Step::Again(Why::Room)
                }));
            }
            if let Some(end) = self.end.take() {
                return end.map(|()| None);
            }
            let (now, wake) = (wire.now(), wire.wake());
            let mut input = wire.input();
            let Some(record) = whole(input.bytes()) else {
                return Ok(Some(io::Step::Read));
            };
            if self.input.len() > MOST {
                use rustls::InvalidMessage;
                return Err(InvalidMessage::HandshakePayloadTooLarge.into());
            }
            let mut part = false;
            if record.kind == SHAKE
                && let Some(place) = &mut self.place
            {
                use crate::server::line::Stand;
                let mut bytes = self.front.bytes;
                for (to, from) in bytes.iter_mut().skip(self.front.got).zip(record.body) {
                    *to = *from;
                }
                let got = self.front.got + record.body.len();
                let size = 4 + usize::from(u16::from_be_bytes([bytes[2], bytes[3]]));
                part = !record.body.is_empty() && (got < 4 || bytes[1] == 0 && got < size);
                if part {
                    self.front = Front { bytes, got };
                } else if matches!(place.stand(now, wake), Stand::Wait) {
                    return Ok(Some(io::Step::Wait));
                }
            }
            self.input.extend_from_slice(record.bytes);
            let size = record.bytes.len();
            if !part {
                self.front.got = 0;
                self.step();
                self.skip();
            }
            input.take(size);
            if self.conn.protocol_version() == Some(ProtocolVersion::TLSv1_2)
                || self.conn.negotiated_key_exchange_group().is_some()
            {
                self.place = None;
            }
            if let Err(stall) = wire.spend()
                && self.output.is_empty()
                && self.end.is_none()
            {
                return Ok(Some(io::Step::Again(stall.why())));
            }
        }
    }

    /// drops a record of refused early data, which rustls leaves behind zeroed
    fn skip(&mut self) {
        use crate::record::{DATA, TAG};
        let Some((&[kind, ..], body)) = self.input.split_first_chunk::<{ record::HEAD }>() else {
            return;
        };
        let size = body.len().saturating_sub(TAG);
        if kind == DATA && body[..size].iter().all(|&byte| byte == 0) {
            self.input.clear();
        }
    }

    /// rustls has joined a fragmented hello behind the first record header, which gets the full length
    fn join(&mut self) {
        let Some(&[_, _, _, a, b, _, _, c, d]) = self.input.first_chunk() else {
            return;
        };
        let size = u16::from_be_bytes([c, d]).saturating_add(4);
        if u16::from_be_bytes([a, b]) < size {
            self.input.truncate(record::HEAD + usize::from(size));
            self.input[3..record::HEAD].copy_from_slice(&size.to_be_bytes());
        }
    }

    fn step(&mut self) {
        loop {
            use rustls::unbuffered::{ConnectionState, UnbufferedStatus};
            let UnbufferedStatus { discard, state } = S::step(&mut self.conn, &mut self.input);
            let more = match state {
                Ok(ConnectionState::EncodeTlsData(mut data)) => {
                    use dope_sys::kernel::raw::Native;
                    use rustls::unbuffered::EncodeError;
                    let Err(EncodeError::InsufficientSize(size)) = data.encode(&mut []) else {
                        Native::invalid(format_args!("TLS encoded length"))
                    };
                    let at = self.output.len();
                    self.output.resize(at + size.required_size, 0);
                    if !matches!(data.encode(&mut self.output[at..]), Ok(n) if n == size.required_size)
                    {
                        Native::invalid(format_args!("TLS encode"))
                    }
                    self.end.is_none() || self.conn.wants_write()
                }
                Ok(ConnectionState::TransmitTlsData(data)) => {
                    data.done();
                    true
                }
                Ok(ConnectionState::BlockedHandshake) => false,
                Ok(ConnectionState::WriteTraffic(_)) => {
                    self.end = Some(Ok(()));
                    false
                }
                Err(error) => {
                    if let Some(side) = self.side.take()
                        && let Some(conn) = side.again(&error)
                    {
                        self.conn = conn;
                        self.join();
                        continue;
                    }
                    self.end = Some(Err(error));
                    self.input.clear();
                    if self.conn.wants_write() {
                        continue;
                    }
                    return;
                }
                _ => {
                    self.end = Some(Err(rustls::Error::HandshakeNotComplete));
                    return;
                }
            };
            self.input.drain(..discard);
            if !more {
                return;
            }
        }
    }
}
