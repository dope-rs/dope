use crate::wire::record;
use dope_manifold::{conn, io, io::layer};
use rustls::{client, server, unbuffered};

mod go;
mod plain;

pub(super) use go::Go;
pub(super) use plain::Plain;

/// records by rustls itself, which keeps the secrets
pub struct Library<C> {
    conn: C,
    /// a message of the handshake that has not come whole; rustls looks at its bytes again
    kept: conn::Kept,
    /// sealed words of rustls' own that have not gone out
    owed: Vec<u8>,
    /// overhead of a record
    around: usize,
}

/// what rustls took out of a record
struct Had {
    /// bytes that it needs no more
    gone: usize,
    /// bytes of text in the page
    text: usize,
    is_over: bool,
}

/// shows rustls one record behind the bytes that it keeps; it panics if those are missing
fn look<C: crate::Conn>(
    conn: &mut C,
    shown: &mut [u8],
    page: &mut [u8],
    owed: &mut Vec<u8>,
) -> Result<Had, rustls::Error> {
    let mut had = Had {
        gone: 0,
        text: 0,
        is_over: false,
    };
    loop {
        use rustls::unbuffered::UnbufferedStatus;
        let UnbufferedStatus { discard, state } = conn.step(&mut shown[had.gone..]);
        had.gone += discard;
        match state? {
            unbuffered::ConnectionState::ReadTraffic(mut read) => {
                while let Some(record) = read.next_record() {
                    let text = record?.payload;
                    page[had.text..][..text.len()].copy_from_slice(text);
                    had.text += text.len();
                }
                return Ok(had);
            }
            unbuffered::ConnectionState::EncodeTlsData(mut data) => record::encode(&mut data, owed),
            unbuffered::ConnectionState::TransmitTlsData(data) => data.done(),
            unbuffered::ConnectionState::WriteTraffic(_) => return Ok(had),
            unbuffered::ConnectionState::PeerClosed | unbuffered::ConnectionState::Closed => {
                had.is_over = true;
                return Ok(had);
            }
            _ => return Err(rustls::Error::HandshakeNotComplete),
        }
    }
}

impl<C: crate::Conn> Library<C> {
    fn new(mut tls: C) -> Result<Self, rustls::Error> {
        let state = tls.step(&mut []).state?;
        let unbuffered::ConnectionState::WriteTraffic(mut write) = state else {
            return Err(rustls::Error::HandshakeNotComplete);
        };
        // without room it only tells the size of the record
        let Err(unbuffered::EncryptError::InsufficientSize(size)) = write.encrypt(&[0], &mut [])
        else {
            return Err(rustls::Error::EncryptError);
        };
        Ok(Self {
            conn: tls,
            kept: conn::Kept::new(),
            owed: Vec::new(),
            around: size.required_size - 1,
        })
    }

    /// seals `text` behind what the page of `out` holds; fails if the key seals nothing more
    fn seal<'w, L, O>(&mut self, out: &mut O, text: &[u8]) -> Result<(), unbuffered::EncryptError>
    where
        O: io::Out<'w, L>,
    {
        let state = self.conn.step(self.kept.as_mut()).state;
        let Ok(unbuffered::ConnectionState::WriteTraffic(mut write)) = state else {
            return Err(unbuffered::EncryptError::EncryptExhausted);
        };
        let mut space = out.space();
        let size = write.encrypt(text, space.lend().rest())?;
        space.land(size);
        Ok(())
    }

    /// takes what rustls has sealed of its own
    #[cold]
    fn pull(&mut self) {
        while self.conn.wants_write()
            && let Ok(unbuffered::ConnectionState::EncodeTlsData(mut data)) =
                self.conn.step(&mut []).state
        {
            record::encode(&mut data, &mut self.owed);
        }
    }
}

impl TryFrom<server::UnbufferedServerConnection> for Library<server::UnbufferedServerConnection> {
    type Error = rustls::Error;

    fn try_from(conn: server::UnbufferedServerConnection) -> Result<Self, rustls::Error> {
        Self::new(conn)
    }
}

impl TryFrom<client::UnbufferedClientConnection> for Library<client::UnbufferedClientConnection> {
    type Error = rustls::Error;

    fn try_from(conn: client::UnbufferedClientConnection) -> Result<Self, rustls::Error> {
        Self::new(conn)
    }
}

impl<C: crate::Conn> layer::Records for Library<C> {
    type Error = rustls::Error;
    type Page = Plain;
    type Out<'t, 'w, 's, O, L>
        = Go<'t, O, C>
    where
        Self: 't,
        O: io::Out<'w, L> + 't,
        L: AsRef<[u8]> + Clone + 't;

    fn next<O>(
        &mut self,
        wire: &mut io::Io<'_, '_, O>,
        text: &mut io::Joined,
        page: &mut Self::Page,
    ) -> Result<layer::Look, rustls::Error> {
        use crate::wire::record::{KEPT, whole};
        let mut came = wire.input.lend();
        came.take(text.end());
        let Some(record) = whole(came.bytes()) else {
            return Ok(layer::Look::None);
        };
        let size = record.bytes.len();
        let record = came.take(size).unwrap_or_default();
        let is_last = came.is_empty();
        let had = if self.kept.is_empty() {
            let had = look(&mut self.conn, record, &mut page.0, &mut self.owed)?;
            if had.gone < size {
                self.kept.push(&wire.seen, &came, &record[had.gone..]);
            }
            had
        } else if self.kept.len() > KEPT {
            use rustls::InvalidMessage;
            return Err(InvalidMessage::HandshakePayloadTooLarge.into());
        } else {
            self.kept.push(&wire.seen, &came, record);
            let kept = self.kept.as_mut();
            let had = look(&mut self.conn, kept, &mut page.0, &mut self.owed)?;
            self.kept.leave(had.gone);
            had
        };
        text.lay(&mut wire.input, &page.0[..had.text], size);
        Ok(match had {
            Had { is_over: true, .. } => layer::Look::Over,
            _ if is_last => layer::Look::Last,
            _ => layer::Look::More,
        })
    }

    fn flush<'w, O, L>(
        &mut self,
        wire: &mut io::Io<'w, '_, O>,
    ) -> Result<layer::Said, rustls::Error>
    where
        O: io::Out<'w, L>,
    {
        if self.owed.is_empty() && !self.conn.wants_write() {
            return Ok(layer::Said::Nothing);
        }
        self.pull();
        if wire.out.space().put(&self.owed).is_err() {
            return Ok(layer::Said::Owed);
        }
        self.owed.clear();
        Ok(layer::Said::Words)
    }

    fn close<'w, O, L>(&mut self, wire: &mut io::Io<'w, '_, O>) -> Result<(), io::Step>
    where
        O: io::Out<'w, L>,
    {
        use crate::wire::record::REST;
        let mut space = wire.out.space();
        if !self.owed.is_empty() || space.spare() < REST {
            return Err(wire.out.tide().full());
        }
        let state = self.conn.step(self.kept.as_mut()).state;
        if let Ok(unbuffered::ConnectionState::WriteTraffic(mut write)) = state
            && let Ok(size) = write.queue_close_notify(space.lend().rest())
        {
            space.land(size);
        }
        Ok(())
    }

    fn go<'t, 'w, 's, O, L>(
        &'t mut self,
        seen: &'t io::Seen<'t, 't>,
        out: &'t mut O,
        page: &'t mut Self::Page,
    ) -> Self::Out<'t, 'w, 's, O, L>
    where
        O: io::Out<'w, L>,
        L: AsRef<[u8]> + Clone + 't,
    {
        Go::new(self, (seen, out), &mut page.0)
    }
}
