use crate::common::{cipher, end, rfc, seen, wire};
use dope_quic::stream;
use dope_sys::socket::addr;
use dope_tls::rustls;
use std::sync;

/// a test peer that shares only rustls with dope-quic
pub(crate) struct Far {
    pub(crate) end: end::End,
    side: stream::Side,
    pub(crate) ready: Option<(rfc::Params, cipher::Cipher)>,
    pub(crate) from: addr::Internet,
    pub(crate) ticket: Option<[u8; 31]>,
    pub(crate) next: u64,
    pub(crate) seen: seen::Seen,
    pub(crate) heard: Vec<Heard>,
}

#[derive(Debug)]
pub(crate) struct Heard {
    pub(crate) to: addr::Internet,
    pub(crate) size: usize,
    pub(crate) first: u8,
    pub(crate) number: u64,
    pub(crate) bytes: Vec<u8>,
}

impl Heard {
    pub(crate) fn frames(&self) -> Vec<rfc::Frame<'_>> {
        rfc::Frame::all(&self.bytes)
    }
}

pub(crate) fn params() -> rfc::Params {
    rfc::Params {
        data: 1 << 20,
        stream: [1 << 20; 3],
        count: [100; 2],
        datagram: 1200,
        ..rfc::Params::NONE
    }
}

impl Far {
    pub(crate) fn client(said: rfc::Params, number: u64) -> Self {
        use crate::common::tls::client;
        let link = end::End::dial(&client(None).into(), said, number);
        Self::new(stream::Side::Client, link)
    }

    /// a server that answers our dialer's hello
    pub(crate) fn serve(said: rfc::Params, net: &mut impl wire::Line) -> Self {
        use crate::common::tls::server;
        Self::with(&server(None).into(), said, net)
    }

    pub(crate) fn with(
        config: &sync::Arc<rustls::ServerConfig>,
        mut said: rfc::Params,
        net: &mut impl wire::Line,
    ) -> Self {
        use crate::common::rfc::Cid;
        net.pass();
        let hello = net.sent();
        assert!(hello.iter().all(|sent| sent.bytes.len() == 1200));
        let head = rfc::Head::read(&hello.first().expect("a hello").bytes);
        let (to, from) = head.ids().expect("a long head");
        let own = Cid::of(0, 0x99);
        said.ids.own = Some(own);
        said.ids.first = Some(to);
        let link = end::End::serve(config, said.write(), to, (from, own));
        let mut this = Self::new(stream::Side::Server, link);
        for sent in hello {
            this.open(&sent, net);
        }
        this
    }

    fn new(side: stream::Side, link: end::End) -> Self {
        use crate::common::wire::Wire;
        Self {
            end: link,
            side,
            ready: None,
            from: Wire::homes()[side as usize],
            ticket: None,
            next: 0,
            seen: seen::Seen::default(),
            heard: Vec::new(),
        }
    }

    pub(crate) fn open(&mut self, sent: &wire::Sent, net: &impl wire::Line) {
        let at = self.ticket.map_or(0, |ticket| ticket.len());
        let page = &sent.bytes[at..];
        if page[0] & 0xf0 == 0xf0 {
            let (_, from, token) = rfc::Head::read(page).retry().expect("a Retry");
            self.end.retry(from, &page[token]);
            return;
        }
        let (_, rest) = self.end.read(page, net.now());
        if let Some(ready) = self.end.done() {
            self.ready = Some(ready);
        }
        if rest.is_empty() {
            return;
        }
        let (_, keys) = self.ready.as_mut().expect("keys");
        let Some(open) = keys.open(rest, 1 + self.end.own.as_ref().len(), self.seen.next()) else {
            return;
        };
        assert_eq!(open.first & 0x58, 0x40, "the fixed and the reserved bits");
        self.seen.note(open.number, net.now());
        self.heard.push(Heard {
            to: sent.to,
            size: sent.bytes.len(),
            first: open.first,
            number: open.number,
            bytes: open.frames,
        });
    }

    pub(crate) fn shake(&mut self, net: &mut impl wire::Line) {
        while let Some(page) = self.end.page(net.now()) {
            self.give(net, &page);
        }
    }

    pub(crate) fn give(&self, net: &mut impl wire::Line, bytes: &[u8]) {
        let head = self.ticket.as_ref().map_or(&[][..], |ticket| ticket);
        net.come(wire::other(self.side), self.from, &[head, bytes].concat());
    }

    pub(crate) fn check(&self, sent: &wire::Sent) {
        assert_eq!((sent.from, sent.to), (stream::Side::Server, self.from));
        assert_eq!(sent.bytes.first_chunk(), self.ticket.as_ref());
        assert!(sent.bytes.len() <= 1452);
    }

    pub(crate) fn pass(&mut self, net: &mut impl wire::Line) {
        net.pass();
        for sent in net.sent() {
            if self.ticket.is_some() {
                self.check(&sent);
            }
            self.open(&sent, net);
        }
    }

    pub(crate) fn meet<const N: usize>(&mut self, net: &mut impl wire::Line) {
        let mut want = net.opened();
        want[wire::other(self.side) as usize] += 1;
        for _ in 0..N {
            self.shake(net);
            self.pass(net);
        }
        assert_eq!(net.opened(), want);
    }

    /// a packet with these frames
    pub(crate) fn seal(&mut self, frames: &[rfc::Frame<'_>]) -> Vec<u8> {
        let mut bytes = Vec::new();
        for frame in frames {
            frame.write(&mut bytes);
        }
        self.raw(&bytes)
    }

    /// a packet with these raw bytes as frames
    pub(crate) fn raw(&mut self, frames: &[u8]) -> Vec<u8> {
        self.next += 1;
        self.bent(0, (self.next - 1, 4), frames)
    }

    /// a packet with `bits` flipped in its first byte, `number` is value and size
    pub(crate) fn bent(&self, bits: u8, number: (u64, usize), frames: &[u8]) -> Vec<u8> {
        let head = [&[0x40 ^ bits], self.end.to.as_ref()].concat();
        let (_, keys) = self.ready.as_ref().expect("keys");
        keys.seal(head, number, frames, false)
    }

    pub(crate) fn send(&mut self, net: &mut impl wire::Line, frames: &[rfc::Frame<'_>]) {
        let bytes = self.seal(frames);
        self.give(net, &bytes);
        self.pass(net);
    }

    /// sends an ACK for everything received, then these frames
    pub(crate) fn turn(&mut self, net: &mut impl wire::Line, frames: &[rfc::Frame<'_>]) -> usize {
        let ack = self.seen.ack(32, net.now()).map(rfc::Frame::Ack);
        let all: Vec<_> = ack.into_iter().chain(frames.iter().cloned()).collect();
        let page = self.seal(&all);
        self.give(net, &page);
        page.len()
    }

    pub(crate) fn ack(&mut self, net: &mut impl wire::Line) {
        self.turn(net, &[]);
        self.pass(net);
    }
}

pub(crate) fn reply(
    peer: &Far,
    number: Option<u8>,
    want: &[u8],
    mut at: usize,
    last: bool,
) -> usize {
    let mut done = false;
    for packet in &peer.heard {
        if number.is_none() {
            assert_eq!(packet.to, peer.from);
        }
        for frame in packet.frames() {
            assert!(!matches!(frame, rfc::Frame::Ask(_)));
            let rfc::Frame::Stream {
                id,
                offset,
                bytes,
                fin,
            } = frame
            else {
                continue;
            };
            if let Some(number) = number {
                if u64::from(id) != u64::from(number) {
                    continue;
                }
            } else {
                assert_eq!(u64::from(id), 0);
            }
            assert!(!done);
            assert_eq!(offset.get(), at as u64);
            assert_eq!(bytes, &want[at..at + bytes.len()]);
            at += bytes.len();
            assert_eq!(fin, last && at == want.len());
            done = fin;
        }
    }
    if number.is_some() {
        assert_eq!((at, done), (want.len(), last));
    }
    at
}

/// the number of Retry packets from our server, and the token
pub(crate) fn asked(peer: &mut Far, net: &mut impl wire::Line) -> (usize, Vec<u8>) {
    net.pass();
    let mut sent = net.sent();
    if peer.ticket.is_none() {
        sent.retain(|reply| reply.to == peer.from);
    }
    let mut first = None;
    for reply in &sent {
        use crate::common::rfc::SHORT;
        let bytes = if let Some(ticket) = peer.ticket.as_ref() {
            peer.check(reply);
            &reply.bytes[ticket.len()..]
        } else {
            &reply.bytes
        };
        let (body, tag) = bytes.split_last_chunk().expect("a tag");
        assert_eq!(*tag, cipher::tag(&peer.end.to, body));
        let (to, from, token) = rfc::Head::read(bytes).retry().expect("a Retry");
        assert_eq!(to, peer.end.own);
        assert_ne!(from, peer.end.to);
        assert_eq!(1 + from.as_ref().len(), SHORT);
        first.get_or_insert((from, &bytes[token]));
    }
    let (from, token) = first.expect("Retry");
    peer.end.to = from;
    (sent.len(), token.to_vec())
}

pub(crate) fn id(side: stream::Side, dir: stream::Dir, index: u64) -> stream::Id {
    stream::Id::new(side, dir, index).expect("ID")
}

pub(crate) fn part(index: u64, at: u32, bytes: &[u8], fin: bool) -> rfc::Frame<'_> {
    rfc::Frame::Stream {
        id: id(stream::Side::Client, stream::Dir::Bi, index),
        offset: at.into(),
        bytes,
        fin,
    }
}

pub(crate) fn connect(net: &mut impl wire::Line, said: rfc::Params) -> Far {
    let mut peer = Far::client(said, 0);
    peer.meet::<10>(net);
    peer.heard.clear();
    peer
}

/// a peer with an address of its own
pub(crate) fn guest(said: rfc::Params, number: u64) -> Far {
    use crate::common::rig::address;
    let mut peer = Far::client(said, number);
    peer.from = address(1000 + number as u16);
    peer
}

pub(crate) fn dial(net: &mut impl wire::Line, number: u64) -> Far {
    let mut peer = guest(params(), number);
    peer.meet::<3>(net);
    peer.ack(net);
    peer.heard.clear();
    peer
}

pub(crate) fn frames(peer: &Far) -> impl Iterator<Item = rfc::Frame<'_>> {
    peer.heard.iter().flat_map(Heard::frames)
}

pub(crate) fn heard(peer: &Far) -> usize {
    let bytes = |frame| match frame {
        rfc::Frame::Stream { bytes, .. } => bytes.len(),
        _ => 0,
    };
    frames(peer).map(bytes).sum()
}

pub(crate) fn serves(net: &mut impl wire::Line, number: u64) {
    let mut peer = dial(net, number);
    for (index, at) in [(0, 3), (0, 0), (1, 3), (1, 0)] {
        peer.send(net, &[part(index, at, b"abc", at == 3)]);
    }
    for index in 0..2 {
        assert!(frames(&peer).any(|f| f == part(index, 0, b"abcabc", true)));
    }
}

/// an Initial with this number, outside the handshake
pub(crate) fn initial(peer: &Far, number: u32, frames: &[rfc::Frame<'_>]) -> Vec<u8> {
    use crate::common::{
        cipher::{TAG, first, seal},
        rfc::Level,
    };
    use dope_tls::rustls::Side;
    let mut body = Vec::new();
    for frame in frames {
        frame.write(&mut body);
    }
    let ids = (&peer.end.to, &peer.end.own);
    let least = rfc::Head::long(Level::Initial, ids, &[], 0).len();
    body.resize(1200 - least - 4 - TAG, 0);
    let head = rfc::Head::long(Level::Initial, ids, &[], 1200 - least);
    let keys = first(&peer.end.to, Side::Client).local;
    seal(
        (&*keys.header, &*keys.packet),
        head,
        (number.into(), 4),
        &body,
    )
}
