use crate::{codec, packet, stream, tls, tls::space};
use dope_manifold::conn;
use dope_tls::rustls::{self, pki_types, quic};
use std::sync;

/// the handshake (RFC 9001, 4)
pub(crate) struct Hand {
    tls: quic::Connection,
    /// a server's parameters, kept for a retry with the other config
    said: Option<codec::Params>,
    pub(crate) spaces: crate::tls::Spaces,
    app: space::Input,
    keys: Option<tls::Keys>,
    /// what rustls holds until it is done
    _loan: conn::Loan,
}

fn broken(cause: rustls::Error) -> crate::Error {
    crate::Error::Tls(cause, rustls::AlertDescription::InternalError.into())
}

fn answer(config: &sync::Arc<rustls::ServerConfig>, said: &codec::Params) -> quic::Connection {
    let config = sync::Arc::clone(config);
    match quic::ServerConnection::new(config, quic::Version::V1, said.write()) {
        Ok(conn) => conn.into(),
        Err(_) => {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("a QUIC config that was fit"))
        }
    }
}

impl Hand {
    /// memory of an ordinary handshake
    pub(crate) const COST: u32 = 24 << 10;

    pub(crate) fn serve(
        fit: &tls::Fit<dope_tls::Door>,
        first: &packet::Cid,
        said: codec::Params,
        loan: conn::Loan,
    ) -> Box<Self> {
        let tls = answer(fit.tls.as_ref(), &said);
        Self::start(tls, Some(said), (fit.suite, first), loan)
    }

    pub(crate) fn dial(
        fit: &tls::Fit<sync::Arc<rustls::ClientConfig>>,
        name: pki_types::ServerName<'_>,
        first: &packet::Cid,
        params: &codec::Params,
        loan: conn::Loan,
    ) -> Result<Box<Self>, crate::Error> {
        let name = name.to_owned();
        let (config, raw) = (sync::Arc::clone(&fit.tls), params.write());
        let conn = quic::ClientConnection::new(config, quic::Version::V1, name, raw);
        let conn = conn.map_err(broken)?.into();
        let mut this = Self::start(conn, None, (fit.suite, first), loan);
        this.flush()?;
        Ok(this)
    }

    fn start(
        tls: quic::Connection,
        said: Option<codec::Params>,
        (suite, first): (quic::Suite, &packet::Cid),
        loan: conn::Loan,
    ) -> Box<Self> {
        use dope_tls::rustls::Side;
        let side = match tls {
            quic::Connection::Client(_) => Side::Client,
            quic::Connection::Server(_) => Side::Server,
        };
        Box::new(Self {
            tls,
            said,
            spaces: crate::tls::Spaces::new(suite, first, side),
            app: space::Input::NEW,
            keys: None,
            _loan: loan,
        })
    }

    fn flush(&mut self) -> Result<(), crate::Error> {
        let spaces = &mut self.spaces;
        loop {
            use dope_tls::rustls::quic::KeyChange;
            let space = spaces.hand.as_mut().or(spaces.initial.as_mut());
            let space = space.ok_or(codec::Code::Internal)?;
            match self.tls.write_hs(&mut space.output.bytes) {
                Some(KeyChange::Handshake { keys }) => {
                    use crate::tls::space::Space;
                    if let Some(initial) = &mut spaces.initial {
                        initial.input.quit();
                    }
                    spaces.hand = Some(Space::new(keys, true));
                }
                Some(KeyChange::OneRtt { keys, next }) => {
                    self.keys = Some(tls::Keys::new(keys, next));
                }
                None => break,
            }
        }
        if spaces.hand.is_none()
            && let Some(initial) = &mut spaces.initial
            && !initial.output.bytes.is_empty()
        {
            initial.input.done();
        }
        if !self.tls.is_handshaking()
            && let Some(hand) = &mut spaces.hand
        {
            hand.input.quit();
        }
        Ok(())
    }

    pub(crate) fn crypto<'w>(
        &mut self,
        offset: codec::Varint,
        bytes: &'w [u8],
        came: stream::Came<'_, 'w, '_>,
    ) -> Result<(), crate::Error> {
        let heard = self.app.hear(offset, bytes, came)?;
        heard.or(Err(crate::Error::Wire(codec::Code::Crypto, 6)))?;
        if self.app.ready {
            self.app.read(&mut self.tls, quic::Space::ApplicationData)?;
            self.app.done();
        }
        Ok(())
    }

    pub(crate) fn is_waiting(&self) -> bool {
        let space = self.spaces.hand.as_ref().or(self.spaces.initial.as_ref());
        self.tls.is_handshaking() && space.is_some_and(|space| space.input.ready)
    }

    pub(crate) fn shake(
        &mut self,
        door: Option<&tls::Fit<dope_tls::Door>>,
    ) -> Result<(), crate::Error> {
        while self.is_waiting() {
            if let Some(hand) = &mut self.spaces.hand {
                hand.input.read(&mut self.tls, quic::Space::Handshake)?;
                hand.input.done();
            } else if let Some(initial) = &mut self.spaces.initial
                && let Err(error) = initial.input.read(&mut self.tls, quic::Space::Initial)
            {
                self.again(door, error)?;
                continue;
            }
            self.flush()?;
        }
        Ok(())
    }

    /// replays the hello with the door's other config, if this error allows it
    #[cold]
    fn again(
        &mut self,
        door: Option<&tls::Fit<dope_tls::Door>>,
        error: crate::Error,
    ) -> Result<(), crate::Error> {
        if let crate::Error::Tls(cause, _) = &error
            && let Some(config) = door.and_then(|door| door.tls.again(cause))
            && let Some(said) = self.said.take()
        {
            self.tls = answer(config, &said);
            return Ok(());
        }
        Err(error)
    }

    pub(crate) fn alpn(&self) -> Option<&[u8]> {
        self.tls.alpn_protocol()
    }

    pub(crate) fn done(
        &mut self,
        from: &packet::Cid,
    ) -> Result<Option<(codec::Params, tls::Keys)>, crate::Error> {
        use crate::stream::Side;
        if self.keys.is_none() || self.tls.is_handshaking() {
            return Ok(None);
        }
        let Some(raw) = self.tls.quic_transport_parameters() else {
            use dope_tls::rustls::PeerMisbehaved;
            let cause = PeerMisbehaved::MissingQuicTransportParameters;
            let alert = rustls::AlertDescription::MissingExtension.into();
            return Err(crate::Error::Tls(cause.into(), alert));
        };
        let spaces = &self.spaces;
        let side = if spaces.first.is_some() {
            Side::Server
        } else {
            Side::Client
        };
        let params = codec::Params::read(raw, side)?;
        let ids = &params.ids;
        if ids.own != Some(*from) || ids.first != spaces.first || ids.retry != spaces.retry {
            return Err(codec::Code::Params.into());
        }
        Ok(self.keys.take().map(|keys| (params, keys)))
    }
}
