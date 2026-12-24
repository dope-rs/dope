use crate::{server::line, wire::record};
use dope::timer;
use dope_manifold::{conn, io};

pub(crate) struct Hello<'d, S: crate::Side<'d>> {
    /// taken on the first error
    side: Option<S>,
    pub(crate) conn: S::Conn,
    place: Option<line::Place<'d>>,
    front: Front,
    input: conn::Kept,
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
            input: Default::default(),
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
    pub(crate) fn turn<'w, L, O>(
        &mut self,
        wire: &mut io::Io<'w, 'd, O>,
    ) -> Result<Option<io::Step>, rustls::Error>
    where
        L: AsRef<[u8]> + Clone,
        O: io::Out<'w, L>,
    {
        let mut wrote = false;
        loop {
            use crate::wire::record::{KEPT, SHAKE, whole};
            use rustls::ProtocolVersion;
            if !self.output.is_empty() {
                use dope_manifold::io::Text;
                let mut count = 0;
                let sent = wire.out.send(Text::Bytes(&self.output, &mut count));
                self.output.drain(..count);
                wrote |= count != 0;
                if let Err(step) = sent {
                    return Ok(Some(step));
                }
            }
            if wrote && self.fault().is_some() {
                return Ok(Some(if S::SERVER {
                    io::Step::Close
                } else {
                    io::Step::Room
                }));
            }
            if let Some(end) = self.end.take() {
                return end.map(|()| None);
            }
            let Some(record) = whole(wire.input.bytes()) else {
                return Ok(Some(io::Step::Read));
            };
            if self.input.len() > KEPT {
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
                } else if matches!(place.stand(wire.seen.now, wire.seen.wake()), Stand::Wait) {
                    return Ok(Some(io::Step::Wait));
                }
            }
            let size = record.bytes.len();
            let bytes = wire.input.take(size).unwrap_or_default();
            self.input.push(&wire.seen, &wire.input, bytes);
            if !part {
                self.front.got = 0;
                self.step();
                self.skip();
            }
            if self.conn.protocol_version() == Some(ProtocolVersion::TLSv1_2)
                || self.conn.negotiated_key_exchange_group().is_some()
            {
                self.place = None;
            }
            if wire.units.spend().is_err() && self.output.is_empty() && self.end.is_none() {
                return Ok(Some(io::Step::Spent));
            }
        }
    }

    /// drops a record of refused early data, which rustls leaves behind zeroed
    fn skip(&mut self) {
        use crate::wire::record::{DATA, TAG};
        let front = self.input.as_ref().split_first_chunk();
        let Some((&[kind, ..], body)): Option<(&[u8; record::HEAD], _)> = front else {
            return;
        };
        let size = body.len().saturating_sub(TAG);
        if kind == DATA && body[..size].iter().all(|&byte| byte == 0) {
            self.input = Default::default();
        }
    }

    /// rustls has joined a fragmented hello behind the first record header, which gets the full length
    fn join(&mut self) {
        let Some(&[_, _, _, a, b, _, _, c, d]) = self.input.as_ref().first_chunk() else {
            return;
        };
        let size = u16::from_be_bytes([c, d]).saturating_add(4);
        if u16::from_be_bytes([a, b]) < size {
            self.input.cut(record::HEAD + usize::from(size));
            self.input.as_mut()[3..record::HEAD].copy_from_slice(&size.to_be_bytes());
        }
    }

    fn step(&mut self) {
        loop {
            use crate::Conn as _;
            use rustls::unbuffered::{ConnectionState, UnbufferedStatus};
            let UnbufferedStatus { discard, state } = self.conn.step(self.input.as_mut());
            let more = match state {
                Ok(ConnectionState::EncodeTlsData(mut data)) => {
                    use crate::wire::record::encode;
                    encode(&mut data, &mut self.output);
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
                    self.input = Default::default();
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
            self.input.leave(discard);
            if !more {
                return;
            }
        }
    }
}
