use crate::{record, wire::error};
use dope_manifold::{io, keep};
use rustls::kernel;

pub(crate) struct Link<'d, S: crate::Side<'d>> {
    tx: record::Seal,
    came: record::Come,
    /// boxed: only needed for key changes
    more: Box<kernel::KernelConnection<S::Data>>,
    /// while a message is unfinished: input length at the last look
    flows: Option<usize>,
    is_over: bool,
    is_fin: bool,
    pub(super) has_moved: bool,
    last: Last,
}

enum Last {
    None,
    Fin,
    Close(dope_manifold::io::Cause<()>),
    Fault(Box<rustls::Error>),
}

enum Past<B> {
    Said,
    Again(dope_manifold::io::Stall<B>),
    Over(dope_manifold::io::Cause<()>),
}

fn limit(suite: rustls::SupportedCipherSuite) -> u64 {
    match suite {
        rustls::SupportedCipherSuite::Tls13(s) => s.common.confidentiality_limit,
        rustls::SupportedCipherSuite::Tls12(s) => s.common.confidentiality_limit,
    }
}

#[cold]
fn decode(error: impl Into<rustls::Error>) -> record::Breach {
    record::Breach::new(rustls::AlertDescription::DecodeError, error)
}

impl<'d, S: crate::Side<'d>> Link<'d, S> {
    pub(crate) fn new(conn: S::Conn) -> Result<Self, rustls::Error> {
        const { assert!(size_of::<Self>() <= 256) };
        let (secrets, more) = S::split(conn)?;
        let version = more.protocol_version();
        let limit = limit(more.negotiated_cipher_suite());
        Ok(Self {
            tx: record::Seal::new(version, limit, secrets.tx)?,
            came: record::Come::new(record::Open::new(version, secrets.rx)?),
            more: more.into(),
            flows: None,
            is_over: false,
            is_fin: false,
            has_moved: false,
            last: Last::None,
        })
    }

    pub(crate) fn late(&mut self) {
        self.last = Last::Close(dope_manifold::io::Cause::Late);
    }

    pub(crate) fn above<E>(
        &self,
        cause: dope_manifold::io::Cause<error::Error<E, S::Cause>>,
    ) -> dope_manifold::io::Cause<E> {
        match (&self.last, cause) {
            (Last::Close(told), dope_manifold::io::Cause::Done) => told.below(),
            (Last::Fault(_), dope_manifold::io::Cause::Done) => dope_manifold::io::Cause::Layer,
            (_, cause) => error::Error::above(cause),
        }
    }

    /// records the cause and builds the error
    #[cold]
    fn broken<E>(&mut self, cause: rustls::Error) -> error::Error<E, S::Cause> {
        let (told, kept) = S::part(cause);
        if let Some(cause) = kept {
            self.last = Last::Fault(cause.into());
        }
        error::Error::Tls(told)
    }

    pub(crate) const fn fault(&self) -> Option<&rustls::Error> {
        match &self.last {
            Last::Fault(error) => Some(error),
            _ => None,
        }
    }

    /// handles an alert or a handshake message
    #[cold]
    fn hear(&mut self, kind: rustls::ContentType) -> Result<(), record::Breach> {
        use std::mem::take;
        let mut words = take(&mut self.came.words);
        let rest = match kind {
            rustls::ContentType::Alert => self.alert(&words).and(Ok(0)),
            _ => self.shake(&words),
        }?;
        words.drain(..words.len() - rest);
        self.came.words = words;
        Ok(())
    }

    fn alert(&mut self, words: &[u8]) -> Result<(), record::Breach> {
        let &[level, code] = words else {
            return Err(decode(rustls::InvalidMessage::UnexpectedMessage("alert")));
        };
        if code == 0 {
            self.is_over = true;
        } else if !(if self.more.protocol_version() == rustls::ProtocolVersion::TLSv1_3 {
            code == 90
        } else {
            level == 1
        }) {
            return Err(record::Breach::new(
                None,
                rustls::Error::AlertReceived(code.into()),
            ));
        }
        self.came.empty()
    }

    /// handles all complete messages, returns the bytes left over
    fn shake(&mut self, mut words: &[u8]) -> Result<usize, record::Breach> {
        let version = self.more.protocol_version();
        let is_13 = version == rustls::ProtocolVersion::TLSv1_3;
        while !words.is_empty() {
            use rustls::HandshakeType;
            self.came.empty()?;
            let Some((&[kind, high, a, b], rest)) = words.split_first_chunk() else {
                break;
            };
            let kind = HandshakeType::from(kind);
            let most = match kind {
                HandshakeType::KeyUpdate if is_13 => 1,
                HandshakeType::NewSessionTicket if is_13 && !S::SERVER => u16::MAX,
                HandshakeType::HelloRequest if !is_13 && !S::SERVER => 0,
                HandshakeType::ClientHello if !is_13 && S::SERVER => {
                    return Err(record::Breach::new(
                        rustls::AlertDescription::NoRenegotiation,
                        rustls::InvalidMessage::UnexpectedMessage("ClientHello"),
                    ));
                }
                _ => {
                    return Err(record::Breach::new(
                        rustls::AlertDescription::UnexpectedMessage,
                        rustls::InvalidMessage::UnexpectedMessage("handshake"),
                    ));
                }
            };
            let size = u16::from_be_bytes([a, b]);
            if high != 0 || size > most {
                return Err(decode(rustls::InvalidMessage::HandshakePayloadTooLarge));
            }
            let Some((body, rest)) = rest.split_at_checked(size.into()) else {
                break;
            };
            match kind {
                HandshakeType::KeyUpdate => {
                    let &[ask] = body else {
                        return Err(decode(rustls::InvalidMessage::InvalidKeyUpdate));
                    };
                    if ask > 1 {
                        return Err(record::Breach::new(
                            rustls::AlertDescription::IllegalParameter,
                            rustls::InvalidMessage::InvalidKeyUpdate,
                        ));
                    }
                    if !rest.is_empty() {
                        use rustls::PeerMisbehaved;
                        return Err(record::Breach::new(
                            rustls::AlertDescription::UnexpectedMessage,
                            PeerMisbehaved::KeyEpochWithPendingFragment,
                        ));
                    }
                    let secrets = self.more.update_rx_secret().map_err(decode)?;
                    let key = record::Open::new(version, secrets).map_err(decode)?;
                    self.came.rx = key;
                    if ask == 1 {
                        self.tx.expire();
                    }
                }
                HandshakeType::NewSessionTicket => {
                    S::ticket(&mut self.more, body).map_err(decode)?
                }
                _ => {}
            }
            words = rest;
        }
        Ok(words.len())
    }

    #[cold]
    fn say<I: io::Io<'d, Peer = ()>>(
        &mut self,
        io: &mut I,
        kind: rustls::ContentType,
        body: &[u8],
    ) -> Result<(), dope_manifold::io::Stall<I::Brand>> {
        use std::iter::once;
        let mut space = io.space();
        let place = space.cut(self.tx.around() + body.len())?;
        self.tx.seal(kind, place, once((0, body)));
        Ok(())
    }

    #[cold]
    fn end<I: io::Io<'d, Peer = ()>>(
        &mut self,
        mut io: I,
        told: dope_manifold::io::Cause<()>,
    ) -> io::Answer<I> {
        self.last = Last::Close(told);
        if !self.is_fin
            && let Err(stall) = self.say(&mut io, rustls::ContentType::Alert, &[1, 0])
        {
            return io.again(stall);
        }
        io.close()
    }

    #[cold]
    fn fin<I: io::Io<'d, Peer = ()>>(
        &mut self,
        io: &mut I,
    ) -> Result<(), dope_manifold::io::Stall<I::Brand>> {
        self.last = Last::Fin;
        self.say(io, rustls::ContentType::Alert, &[1, 0])?;
        io.fin();
        self.is_fin = true;
        self.last = Last::None;
        Ok(())
    }

    #[cold]
    fn fail<I: io::Io<'d, Peer = ()>, E>(
        &mut self,
        fault: record::Breach,
        mut io: I,
    ) -> Result<io::Answer<I>, error::Error<E, S::Cause>> {
        let (say, cause) = fault.open();
        if let Some(say) = say
            && !self.is_fin
            && self
                .say(&mut io, rustls::ContentType::Alert, &[2, say.into()])
                .is_ok()
        {
            self.last = Last::Fault(cause.into());
            return Ok(if S::SERVER {
                io.close()
            } else {
                io.again(dope_manifold::io::Stall::new(dope_manifold::io::Why::Room))
            });
        }
        Err(self.broken(cause))
    }

    #[cold]
    fn renew<I: io::Io<'d, Peer = ()>>(
        &mut self,
        io: &mut I,
    ) -> Result<Option<dope_manifold::io::Stall<I::Brand>>, rustls::Error> {
        if let Err(stall) = self.say(io, rustls::ContentType::Handshake, &[24, 0, 0, 1, 0]) {
            return Ok(Some(stall));
        }
        self.tx = record::Seal::new(
            rustls::ProtocolVersion::TLSv1_3,
            limit(self.more.negotiated_cipher_suite()),
            self.more.update_tx_secret()?,
        )?;
        Ok(None)
    }

    /// finishes what an earlier turn had no room for
    #[cold]
    fn past<I: io::Io<'d, Peer = ()>>(
        &mut self,
        io: &mut I,
    ) -> Result<Past<I::Brand>, rustls::Error> {
        match self.last {
            Last::Fault(ref mut cause) => {
                use std::mem::replace;
                Err(replace(&mut **cause, rustls::Error::HandshakeNotComplete))
            }
            Last::Close(told) => Ok(Past::Over(told)),
            Last::Fin | Last::None => Ok(match self.fin(io) {
                Ok(()) => Past::Said,
                Err(stall) => Past::Again(stall),
            }),
        }
    }

    #[inline(never)]
    pub(crate) fn turn<P, I>(
        &mut self,
        inner: &mut P,
        (hold, host): (&mut P::Hold, &mut P::Host),
        mut work: keep::Work<'_, P::Work>,
        mut io: I,
    ) -> Result<io::Answer<I>, error::Error<P::Error, S::Cause>>
    where
        P: io::Protocol<'d>,
        I: io::Io<'d, Peer = (), Load = P::Load>,
    {
        if !matches!(self.last, Last::None) {
            match self.past(&mut io) {
                Ok(Past::Said) => {}
                Ok(Past::Again(stall)) => return Ok(io.again(stall)),
                Ok(Past::Over(told)) => return Ok(self.end(io, told)),
                Err(cause) => return Err(self.broken(cause)),
            }
        }
        let mut dry = false;
        let left = self.flows;
        let mut moved = left.is_some_and(|left| io.input().bytes().len() > left);
        loop {
            use crate::record::{Go, MARGIN, Page};
            use dope_manifold::io::{Step, Turn};
            let mut full = false;
            while !dry && !full && !self.is_over && self.came.text.len() < P::RX {
                use crate::record::Next;
                dry = match self.came.next(&mut io.input()) {
                    Ok(Next::Text(is_last)) => is_last,
                    Ok(Next::Words(kind, is_last)) => match self.hear(kind) {
                        Ok(()) => is_last,
                        Err(fault) => return self.fail(fault, io),
                    },
                    Ok(Next::Dry) => {
                        dry = true;
                        break;
                    }
                    Err(fault) => return self.fail(fault, io),
                };
                full = io.spend().is_err();
            }
            let mut is_owed = false;
            if self.tx.is_spent() && !self.is_fin {
                if self.more.protocol_version() == rustls::ProtocolVersion::TLSv1_2 {
                    return Err(self.broken(rustls::Error::EncryptError));
                }
                is_owed = match self.renew(&mut io) {
                    Ok(stall) => stall.is_some(),
                    Err(cause) => return Err(self.broken(cause)),
                };
            }
            let seen = self.came.text.len().min(P::RX);
            let is_last = self.is_over && seen == self.came.text.len();
            let mut page = Page::new(seen, is_last);
            let said = inner
                .turn(Turn {
                    hold,
                    work: work.lend(),
                    host,
                    io: Go {
                        wire: &mut io,
                        key: &mut self.tx,
                        page: &mut page,
                    },
                })
                .map_err(error::Error::Protocol)?
                .open();
            let (mut input, space) = io.split(());
            let wrote = !page.is_blank();
            if wrote {
                page.seal(&mut self.tx, input.bytes(), space);
            }
            let fin = page.is_fin;
            let took = page.start as usize;
            let hidden = self.came.text.len() > seen;
            self.came.text.leave(&mut input, took);
            moved |= inner.has_moved(took != 0);
            let is_blank = self.came.text.is_empty();
            let step = said.step();
            match step {
                Step::Close => return Ok(self.end(io, dope_manifold::io::Cause::Done)),
                Step::Rest if is_blank && self.is_over => {
                    return Ok(self.end(io, dope_manifold::io::Cause::Done));
                }
                Step::Rest => self.flows = None,
                _ if seen == 0 => {}
                _ => self.flows = is_blank.then(|| self.flows.unwrap_or_default()),
            }
            if fin
                && !self.is_fin
                && let Err(stall) = self.fin(&mut io)
            {
                return Ok(io.again(stall));
            }
            let answer = match step {
                Step::Rest if !is_owed => io.rest().by(said.due()),
                Step::Read if self.is_over && !hidden => {
                    return Ok(self.end(io, dope_manifold::io::Cause::Peer));
                }
                Step::Read if took != 0 && !full && (hidden || !dry && !self.is_over) => continue,
                Step::Read if took == 0 && seen == P::RX => {
                    io.again(dope_manifold::io::Stall::new(dope_manifold::io::Why::Room))
                }
                Step::Again(dope_manifold::io::Why::Room)
                    if (wrote || self.tx.is_spent()) && io.space().left() > MARGIN =>
                {
                    continue;
                }
                _ => {
                    if let Some(left) = &mut self.flows {
                        *left = io.input().bytes().len();
                    }
                    let why = match step {
                        Step::Read if full => Some(dope_manifold::io::Why::Spent),
                        Step::Again(_) if full && !dry => Some(dope_manifold::io::Why::Spent),
                        Step::Again(_) => None,
                        _ if is_owed && full => Some(dope_manifold::io::Why::Spent),
                        _ if is_owed => Some(dope_manifold::io::Why::Room),
                        _ => None,
                    };
                    match why {
                        Some(why) => io.again(dope_manifold::io::Stall::new(why)).by(said.due()),
                        None => said.pass(io),
                    }
                }
            };
            self.has_moved |= moved;
            return Ok(answer);
        }
    }
}
