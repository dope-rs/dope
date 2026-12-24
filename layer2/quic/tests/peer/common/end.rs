use crate::common::{cipher, rfc, seen};
use dope::timer;
use dope_tls::rustls::{self, quic};
use std::{collections, sync};

/// result of a packet
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Got {
    Junk,
    Fine,
    Close {
        app: bool,
        code: u64,
        reason: Vec<u8>,
    },
}

/// the peer's Initial or Handshake packet number space
struct Space {
    keys: quic::Keys,
    next: u64,
    seen: seen::Seen,
    is_owed: bool,
    said: Vec<u8>,
    sent: usize,
    heard: collections::BTreeMap<usize, Vec<u8>>,
    read: usize,
}

impl Space {
    fn new(keys: quic::Keys) -> Self {
        Self {
            keys,
            next: 0,
            seen: seen::Seen::default(),
            is_owed: false,
            said: Vec::new(),
            sent: 0,
            heard: collections::BTreeMap::new(),
            read: 0,
        }
    }

    const fn is_ready(&self) -> bool {
        self.is_owed || self.sent < self.said.len()
    }

    /// pending frames, as many as fit in `room`
    fn frames(&mut self, room: usize, now: timer::Tick) -> Vec<u8> {
        let mut out = Vec::new();
        if self.is_owed
            && let Some(ack) = self.seen.ack(32, now)
        {
            ack.write(&mut out);
            self.is_owed = false;
        }
        let rest = &self.said[self.sent..];
        let count = rest.len().min(room.saturating_sub(out.len() + 8));
        if count != 0 {
            let offset = self.sent as u32;
            let offset = offset.into();
            let bytes = &rest[..count];
            rfc::Frame::Crypto { offset, bytes }.write(&mut out);
            self.sent += count;
        }
        out
    }
}

/// the TLS connection, its packet number spaces and the 1-RTT keys
struct Talk {
    tls: quic::Connection,
    spaces: [Option<Space>; 2],
    keys: Option<cipher::Cipher>,
}

/// one side of a handshake, built on rustls alone
pub(crate) struct End {
    talk: Talk,
    side: rustls::Side,
    first: rfc::Cid,
    retry: Option<rfc::Cid>,
    pub(crate) to: rfc::Cid,
    pub(crate) own: rfc::Cid,
    token: Vec<u8>,
    /// frames of every received handshake packet
    pub(crate) heard: Vec<(rfc::Level, Vec<u8>)>,
}

impl End {
    pub(crate) fn dial(
        config: &sync::Arc<rustls::ClientConfig>,
        mut said: rfc::Params,
        number: u64,
    ) -> Self {
        let own = rfc::Cid::of(0, 0x9900 + number);
        said.ids.own = Some(own);
        let to = (0x1122_3344_5566_7788 + number).into();
        Self::raw(config, said.write(), to, own)
    }

    /// dials with these raw transport parameters
    pub(crate) fn raw(
        config: &sync::Arc<rustls::ClientConfig>,
        said: Vec<u8>,
        to: rfc::Cid,
        own: rfc::Cid,
    ) -> Self {
        use crate::common::tls::host;
        let config = sync::Arc::clone(config);
        let tls = quic::ClientConnection::new(config, quic::Version::V1, host(), said);
        Self::new(
            tls.expect("client").into(),
            rustls::Side::Client,
            to,
            to,
            own,
        )
    }

    /// answers a client: `first` is its original destination ID, `to` its own
    pub(crate) fn serve(
        config: &sync::Arc<rustls::ServerConfig>,
        said: Vec<u8>,
        first: rfc::Cid,
        (to, own): (rfc::Cid, rfc::Cid),
    ) -> Self {
        let config = sync::Arc::clone(config);
        let tls = quic::ServerConnection::new(config, quic::Version::V1, said);
        Self::new(
            tls.expect("server").into(),
            rustls::Side::Server,
            first,
            to,
            own,
        )
    }

    fn new(
        tls: quic::Connection,
        side: rustls::Side,
        first: rfc::Cid,
        to: rfc::Cid,
        own: rfc::Cid,
    ) -> Self {
        let mut this = Self {
            talk: Talk {
                tls,
                spaces: [Some(Space::new(cipher::first(&first, side))), None],
                keys: None,
            },
            side,
            first,
            retry: None,
            to,
            own,
            token: Vec::new(),
            heard: Vec::new(),
        };
        this.flush();
        this
    }

    fn flush(&mut self) {
        loop {
            use dope_tls::rustls::quic::KeyChange;
            let [first, second] = &mut self.talk.spaces;
            let space = second.as_mut().or(first.as_mut()).expect("a space");
            match self.talk.tls.write_hs(&mut space.said) {
                Some(KeyChange::Handshake { keys }) => self.talk.spaces[1] = Some(Space::new(keys)),
                Some(KeyChange::OneRtt { keys, next }) => {
                    self.talk.keys = Some(cipher::Cipher::new(keys, next));
                }
                None => return,
            }
        }
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.talk.spaces.iter().flatten().any(Space::is_ready)
    }

    /// the next handshake datagram, 1200 bytes if it has an Initial
    pub(crate) fn page(&mut self, now: timer::Tick) -> Option<Vec<u8>> {
        const HEAD: usize = 4 + 2 + cipher::TAG;
        let ids = (&self.to, &self.own);
        let levels = [rfc::Level::Initial, rfc::Level::Hand];
        let mut size = 0;
        let mut parts = Vec::new();
        for (space, level) in self.talk.spaces.iter_mut().zip(levels) {
            let Some(space) = space else { continue };
            let least = rfc::Head::long(level, ids, &self.token, 0).len() + HEAD - 2;
            if space.is_ready() && size + least + 40 < 1200 {
                let frames = space.frames(1200 - size - least, now);
                size += least + frames.len();
                parts.push((space, level, frames));
            }
        }
        let is_first = parts.first()?.1 == rfc::Level::Initial;
        let (_, last, frames) = parts.last_mut()?;
        let is_hand = *last == rfc::Level::Hand;
        if is_first {
            frames.resize(frames.len() + 1200 - size, 0);
        }
        let mut page = Vec::new();
        for (space, level, frames) in parts {
            page.extend(space.seal(level, ids, &self.token, &frames));
        }
        if is_hand && self.side == rustls::Side::Client {
            self.talk.spaces[0] = None;
        }
        Some(page)
    }

    /// a packet with these raw bytes as frames
    pub(crate) fn packet(&mut self, level: rfc::Level, frames: &[u8]) -> Vec<u8> {
        let space = self.talk.spaces[usize::from(level == rfc::Level::Hand)].as_mut();
        let ids = (&self.to, &self.own);
        space.expect("keys").seal(level, ids, &self.token, frames)
    }

    pub(crate) fn hello(&mut self, now: timer::Tick) -> [Vec<u8>; 2] {
        let pages = [(); 2].map(|()| self.page(now).expect("a hello"));
        assert!(!self.is_ready());
        pages
    }

    /// CONNECTION_CLOSE at each level that has keys
    pub(crate) fn close(&mut self, code: u16) -> Vec<u8> {
        let mut frames = Vec::new();
        let (app, code, reason) = (false, code.into(), &[][..]);
        rfc::Frame::Close { app, code, reason }.write(&mut frames);
        let mut page = Vec::new();
        if self.talk.spaces[0].is_some() {
            page.extend(self.packet(rfc::Level::Initial, &frames));
        }
        if self.talk.spaces[1].is_some() {
            frames.resize(1100, 0);
            page.extend(self.packet(rfc::Level::Hand, &frames));
        }
        page
    }

    /// starts again after a Retry
    pub(crate) fn retry(&mut self, to: rfc::Cid, token: &[u8]) {
        let space = self.talk.spaces[0].as_mut().expect("Initial");
        space.keys = cipher::first(&to, self.side);
        space.sent = 0;
        self.token = token.to_vec();
        self.retry = Some(to);
        self.to = to;
    }

    /// reads the handshake packets of a datagram, returns the rest
    pub(crate) fn read<'a>(
        &mut self,
        mut page: &'a [u8],
        now: timer::Tick,
    ) -> (Vec<Got>, &'a [u8]) {
        let mut all = Vec::new();
        while !page.is_empty() && page[0] & 0x80 != 0 {
            let rfc::Head::Long {
                level,
                to,
                from,
                body,
                ..
            } = rfc::Head::read(page)
            else {
                break;
            };
            let (packet, rest) = page.split_at(body.end);
            all.push(if [self.own, self.first].contains(&to) {
                self.take(level, from, (packet, body.start), now)
            } else {
                Got::Junk
            });
            page = rest;
        }
        (all, page)
    }

    fn take(
        &mut self,
        level: rfc::Level,
        from: rfc::Cid,
        (packet, at): (&[u8], usize),
        now: timer::Tick,
    ) -> Got {
        use crate::common::cipher::open;
        let index = usize::from(level == rfc::Level::Hand);
        let Some(space) = &mut self.talk.spaces[index] else {
            return Got::Junk;
        };
        let keys = &space.keys.remote;
        let next = space.seen.next();
        let Some(got) = open((&*keys.header, &*keys.packet), packet, at, next) else {
            return Got::Junk;
        };
        assert_eq!(got.first & 0x0c, 0, "reserved bits");
        if !space.seen.is_new(got.number) {
            space.is_owed = true;
            return Got::Junk;
        }
        space.seen.note(got.number, now);
        self.heard.push((level, got.frames.clone()));
        for frame in rfc::Frame::all(&got.frames) {
            match frame {
                rfc::Frame::Ping => space.is_owed = true,
                rfc::Frame::Crypto { offset, bytes } => {
                    space.is_owed = true;
                    let old = space.heard.entry(offset.get() as usize).or_default();
                    if old.len() < bytes.len() {
                        *old = bytes.to_vec();
                    }
                }
                rfc::Frame::Close { app, code, reason } => {
                    let (code, reason) = (code.get(), reason.to_vec());
                    return Got::Close { app, code, reason };
                }
                frame => {
                    let is_quiet = matches!(frame, rfc::Frame::Padding | rfc::Frame::Ack(_));
                    assert!(is_quiet, "{frame:?} in a handshake");
                }
            }
        }
        self.to = from;
        let is_over = index == 1 && self.side == rustls::Side::Server;
        let level = [quic::Space::Initial, quic::Space::Handshake][index];
        loop {
            let read = space.read;
            let more = space.heard.range(..=read).find_map(|(at, bytes)| {
                let rest = bytes.get(read - at..)?;
                (!rest.is_empty()).then_some(rest)
            });
            let Some(more) = more else { break };
            space.read += more.len();
            let read = self.talk.tls.read_hs_in_space(more, level);
            read.expect("a handshake of ours");
        }
        self.flush();
        if is_over {
            self.talk.spaces[0] = None;
        }
        Got::Fine
    }

    /// the peer's parameters and the keys, once the handshake is done
    pub(crate) fn done(&mut self) -> Option<(rfc::Params, cipher::Cipher)> {
        if self.talk.tls.is_handshaking() {
            return None;
        }
        let keys = self.talk.keys.take()?;
        let raw = self
            .talk
            .tls
            .quic_transport_parameters()
            .expect("parameters");
        let said = rfc::Params::read(raw);
        assert_eq!(said.ids.own, Some(self.to));
        if self.side == rustls::Side::Client {
            assert_eq!(
                (said.ids.first, said.ids.retry),
                (Some(self.first), self.retry)
            );
        } else {
            assert_eq!(
                (said.ids.first, said.ids.retry, said.ids.reset),
                (None, None, None)
            );
        }
        Some((said, keys))
    }

    /// kind and group of the handshake
    pub(crate) fn kind(&self) -> (Option<rustls::HandshakeKind>, Option<rustls::NamedGroup>) {
        let tls = &self.talk.tls;
        let group = tls.negotiated_key_exchange_group();
        (tls.handshake_kind(), group.map(|group| group.name()))
    }

    /// the peer's raw transport parameters
    pub(crate) fn said(&self) -> &[u8] {
        self.talk
            .tls
            .quic_transport_parameters()
            .expect("parameters")
    }
}

impl Space {
    fn seal(
        &mut self,
        level: rfc::Level,
        ids: (&rfc::Cid, &rfc::Cid),
        token: &[u8],
        frames: &[u8],
    ) -> Vec<u8> {
        use crate::common::cipher::seal;
        let count = 4 + frames.len() + cipher::TAG;
        let head = rfc::Head::long(level, ids, token, count);
        let keys = &self.keys.local;
        let number = (self.next, 4);
        self.next += 1;
        seal((&*keys.header, &*keys.packet), head, number, frames)
    }
}
