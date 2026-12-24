use crate::common::{
    cipher, far,
    rfc::{self, number},
    rig, wire,
};
use dope_quic::{codec, stream};
use dope_tls::rustls;
use std::ops;

fn closes(peer: &far::Far) -> Vec<(bool, u64)> {
    let codes = far::frames(peer).filter_map(|one| match one {
        rfc::Frame::Close { app, code, .. } => Some((app, code.get())),
        _ => None,
    });
    codes.collect()
}

/// whether this packet number was acknowledged
fn is_told(peer: &far::Far, number: u64) -> bool {
    far::frames(peer).any(|one| match one {
        rfc::Frame::Ack(ack) => ack.runs.iter().any(|run| run.contains(&number)),
        _ => false,
    })
}

const ID: [u8; 12] = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x99, 1];
const TOKEN: [u8; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];

/// one frame of each type a client may send, valid for our server
fn cases() -> Vec<Vec<u8>> {
    let issue = [&[24, 2, 1, 12][..], &ID, &TOKEN].concat();
    let all: [&[u8]; 33] = [
        &[0],
        &[1],
        &[2, 1, 0, 0, 1],
        &[3, 1, 5, 0, 1, 1, 2, 3],
        &[4, 4, 1, 2],
        &[5, 4, 1],
        &[6, 2, 1, 42],
        &[7, 1, 42],
        &[8, 8, 42],
        &[9, 8, 42],
        &[10, 8, 1, 42],
        &[11, 8, 1, 42],
        &[12, 8, 2, 42],
        &[13, 8, 2, 42],
        &[14, 8, 2, 1, 42],
        &[15, 8, 2, 1, 42],
        &[16, 20],
        &[17, 0, 11],
        &[18, 2],
        &[19, 2],
        &[20, 2],
        &[21, 4, 2],
        &[22, 2],
        &[23, 2],
        &issue,
        &[25, 1],
        &[26, 0, 1, 2, 3, 4, 5, 6, 7],
        &[27, 7, 6, 5, 4, 3, 2, 1, 0],
        &[28, 2, 0, 1, 42],
        &[29, 2, 1, 42],
        &[30],
        &[48, 42],
        &[49, 1, 42],
    ];
    all.map(<[u8]>::to_vec).into()
}

/// a client whose first stream waits for stream and connection credit, the second has two bytes sent
fn stage(net: &mut wire::Wire<'_, '_, '_>) -> far::Far {
    let says = rfc::Params {
        data: 5,
        stream: [5; 3],
        ..far::params()
    };
    let mut peer = far::connect(net, says);
    peer.ack(net);
    peer.send(net, &[far::part(0, 0, b"hello world", true)]);
    far::reply(&peer, Some(0), b"hello", 0, false);
    peer.ack(net);
    peer.send(net, &[far::part(1, 0, b"ab", false)]);
    net.after(25);
    peer.pass(net);
    peer.ack(net);
    peer.heard.clear();
    peer
}

struct Kind<'a> {
    raw: &'a [u8],
    is_away: bool,
}

impl Kind<'_> {
    /// how our server closes on this frame, if it does
    fn end(&self) -> Option<(&'static str, Option<u64>)> {
        Some(match self.raw[0] {
            6 => (
                "Server Broken(Tls(InappropriateHandshakeMessage",
                Some(0x10a),
            ),
            7 => ("Server Broken(Wire(Protocol, 0))", Some(10)),
            28 => (
                "Server Peer { app: false, code: Varint(2), reason: [42] }",
                None,
            ),
            29 => (
                "Server Peer { app: true, code: Varint(2), reason: [42] }",
                None,
            ),
            30 => ("Server Broken(Wire(Protocol, 0))", Some(10)),
            _ => return None,
        })
    }

    /// checks the effect of the frame
    fn shows(&self, peer: &mut far::Far, net: &mut wire::Wire<'_, '_, '_>) {
        let kind = self.raw[0];
        let one = codec::Varint::from(1u8);
        let mine = far::id(stream::Side::Client, stream::Dir::Bi, 1);
        match kind {
            4 | 5 => {
                let gone = &net.drive.work.host.notes.resets[..];
                assert_eq!(
                    gone,
                    [mine].get(..5 - usize::from(kind)).unwrap_or_default()
                );
                let cut = rfc::Frame::Reset {
                    id: mine,
                    code: one,
                    size: codec::Varint::ZERO,
                };
                assert!(far::frames(peer).any(|one| one == cut));
            }
            8..=15 => {
                let (is_late, is_last) = (kind & 4 != 0, kind & 1 != 0);
                let grant = [rfc::Limit::Data(20u8.into())].map(rfc::Frame::Max);
                peer.send(net, &grant);
                let mut want = vec![42];
                if is_late {
                    want.splice(..0, *b"xy");
                    peer.send(net, &[far::part(2, 0, b"xy", false)]);
                }
                if !is_last {
                    peer.send(net, &[far::part(2, want.len() as u32, &[], true)]);
                }
                far::reply(peer, Some(8), &want, 0, true);
            }
            16 | 17 => {
                let rest = |peer: &far::Far| {
                    far::frames(peer).any(|one| one == far::part(0, 5, b" world", true))
                };
                assert!(!rest(peer), "one of two limits is not enough");
                let first = far::id(stream::Side::Client, stream::Dir::Bi, 0);
                let other = match kind {
                    16 => rfc::Limit::Stream(first, 11u8.into()),
                    _ => rfc::Limit::Data(11u8.into()),
                };
                peer.send(net, &[rfc::Frame::Max(other)]);
                assert!(rest(peer));
            }
            24 => {
                let next = rfc::Frame::Issue {
                    index: 3u8.into(),
                    prior: 3u8.into(),
                    id: rfc::Cid::new(&[9; 12]),
                    token: [9; 16],
                };
                peer.send(net, &[next]);
                let gone = far::frames(peer).filter(|f| matches!(f, rfc::Frame::Retire(_)));
                let want = [0u8, 2].map(|index| rfc::Frame::Retire(index.into()));
                assert!(gone.eq(want));
            }
            25 => {
                let is_next =
                    |one| matches!(one, rfc::Frame::Issue { index, .. } if index.get() == 2);
                assert!(far::frames(peer).any(is_next));
            }
            26 => {
                let answer = rfc::Frame::Answer([0, 1, 2, 3, 4, 5, 6, 7]);
                assert!(far::frames(peer).any(|one| one == answer));
            }
            48 | 49 => assert_eq!(net.drive.work.host.notes.mails, [[42]]),
            _ => {}
        }
    }
}

impl wire::Play for Kind<'_> {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = stage(net);
        let kind = self.raw[0];
        let home = peer.from;
        if self.is_away {
            peer.from = rig::address(7);
        }
        let number = peer.next;
        let page = peer.raw(self.raw);
        peer.give(net, &page);
        net.pass();
        let mut to = Vec::new();
        for sent in net.sent() {
            let is_new = &sent.bytes[1..rfc::SHORT] == ID.as_slice();
            assert_eq!(is_new, kind == 24, "{:?}", self.raw);
            to.push(sent.to);
            peer.open(&sent, net);
        }
        let host = &net.drive.work.host;
        if let Some((why, code)) = self.end() {
            assert_eq!(host.closed.len(), 1, "{:?}", self.raw);
            assert!(host.closed[0].starts_with(why), "{:?}", host.closed);
            if !self.is_away {
                let code = code.map(|code| (false, code));
                assert_eq!(closes(&peer), code.into_iter().collect::<Vec<_>>());
            }
            return;
        }
        let probes = matches!(kind, 0 | 24 | 26 | 27);
        let asked = peer.heard.iter().any(|packet| {
            let mut frames = packet.frames().into_iter();
            packet.to == rig::address(7) && frames.any(|one| matches!(one, rfc::Frame::Ask(_)))
        });
        assert_eq!(asked, self.is_away && !probes, "{:?}", self.raw);
        if self.is_away {
            return;
        }
        assert!(to.iter().all(|to| *to == home));
        self.shows(&mut peer, net);
        net.after(25);
        peer.pass(net);
        assert_eq!(is_told(&peer, number), !matches!(kind, 0 | 2 | 3));
        assert_eq!(net.drive.work.host.closed, [""; 0], "{:?}", self.raw);
    }
}

/// frames only a server sends, or that act differently on our dialer
struct Dialed<'a>(&'a [u8]);
impl wire::Play for Dialed<'_> {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut says = far::params();
        says.count = [0; 2];
        let mut peer = far::Far::serve(says, net);
        peer.meet::<10>(net);
        let kind = self.0[0];
        let dir = if kind == 19 {
            stream::Dir::Uni
        } else {
            stream::Dir::Bi
        };
        net.drive.work.host.client.dir = dir;
        net.drive.work.host.client.ask(b"x");
        peer.pass(net);
        assert_eq!(far::heard(&peer), 0);
        peer.heard.clear();
        let number = peer.next;
        let page = peer.raw(self.0);
        peer.give(net, &page);
        peer.pass(net);
        if kind == 6 {
            let rest: [(u8, &[u8]); 2] = [(0, &[24, 0]), (3, &[1, 0])];
            for (offset, bytes) in rest {
                assert_eq!(net.drive.work.host.closed, [""; 0]);
                let offset = offset.into();
                peer.send(net, &[rfc::Frame::Crypto { offset, bytes }]);
            }
            assert_eq!(closes(&peer), [(false, 0x10a)]);
            return;
        }
        let want = rfc::Frame::Stream {
            id: far::id(stream::Side::Client, dir, 0),
            offset: codec::Varint::ZERO,
            bytes: b"x",
            fin: true,
        };
        let is_sent = far::frames(&peer).any(|one| one == want);
        assert_eq!(is_sent, matches!(kind, 18 | 19), "{:?}", self.0);
        net.after(25);
        peer.pass(net);
        assert!(is_told(&peer, number), "{:?}", self.0);
        assert_eq!(net.drive.work.host.closed, [""; 0], "{:?}", self.0);
    }
}

#[test]
fn kinds() {
    for raw in &cases() {
        for is_away in [false, true] {
            wire::run(Kind { raw, is_away }, Some(stream::Side::Client));
        }
    }
    for raw in [&[6, 2, 1, 0][..], &[7, 1, 42], &[18, 1], &[19, 1], &[30]] {
        wire::run(Dialed(raw), Some(stream::Side::Server));
    }
}

/// a packet with these raw frames, and the error our side closes with
struct Bare<'a> {
    raw: &'a [u8],
    end: Option<(String, u64)>,
}

impl wire::Play for Bare<'_> {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = stage(net);
        let number = peer.next;
        let page = peer.raw(self.raw);
        peer.give(net, &page);
        peer.pass(net);
        net.after(25);
        peer.pass(net);
        let host = &net.drive.work.host;
        let Some((why, code)) = self.end else {
            assert_eq!(host.closed, [""; 0], "{:?}", self.raw);
            assert!(is_told(&peer, number), "{:?}", self.raw);
            return;
        };
        assert_eq!(host.closed, [why], "{:?}", self.raw);
        assert_eq!(closes(&peer), [(false, code)]);
    }
}

fn server(raw: &[u8], end: Option<(&str, u8, u64)>) {
    let end = end.map(|(name, kind, code)| {
        let why = format!("Server Broken(Wire({name}, {kind}))");
        (why, code)
    });
    wire::run(Bare { raw, end }, Some(stream::Side::Client));
}

/// varints longer than necessary
struct Wide;
impl wire::Play for Wide {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = stage(net);
        let number = peer.next;
        for raw in [&[0, 0, 0, 0][..], &[14, 0x40, 8, 0, 1, 42]] {
            let page = peer.raw(raw);
            peer.give(net, &page);
        }
        let grant = rfc::Frame::Max(rfc::Limit::Data(20u8.into()));
        peer.send(net, &[grant, far::part(2, 1, &[], true)]);
        far::reply(&peer, Some(8), &[42], 0, true);
        net.after(25);
        peer.pass(net);
        assert!(is_told(&peer, number + 1));
        let page = peer.raw(&[28, 2, 0x40, 1, 1, 42]);
        peer.give(net, &page);
        net.pass();
        let why = "Server Peer { app: false, code: Varint(2), reason: [42] }";
        assert_eq!(net.drive.work.host.closed, [why]);
    }
}

#[test]
fn wide() {
    wire::run(Wide, Some(stream::Side::Client));
}

#[test]
fn cuts() {
    server(&[], Some(("Protocol", 0, 10)));
    for raw in cases() {
        let kind = raw[0];
        for end in 1..raw.len() {
            let is_open = matches!(kind, 8 | 9 | 12 | 13 | 48) && end + 1 == raw.len();
            let want = (!is_open).then_some(("Frame", kind, 7));
            server(&raw[..end], want);
        }
    }
}

/// a frame of each of the 256 types in handshake packets, unknown ones also in 1-RTT
struct Kinds(rfc::Level);

impl Kinds {
    /// how the connection of a client that sends this ends
    fn end(&self, kind: u8) -> Option<(String, u64)> {
        let (name, code) = match kind {
            0..=3 | 6 => return None,
            28 => {
                let why = "Server Peer { app: false, code: Varint(2), reason: [42] }";
                return Some((why.into(), 0));
            }
            0x40.. => ("Frame", 7),
            _ if self.0 == rfc::Level::App => ("Frame", 7),
            _ => ("Protocol", 10),
        };
        Some((format!("Server Broken(Wire({name}, {kind}))"), code))
    }

    fn guest(&self, net: &mut wire::Wire<'_, '_, '_>, kind: u8, raw: &[u8]) -> Vec<u64> {
        let number = u64::from(kind);
        if self.0 == rfc::Level::App {
            let mut peer = far::dial(net, number);
            let page = peer.raw(raw);
            peer.give(net, &page);
            peer.pass(net);
            return closes(&peer).into_iter().map(|close| close.1).collect();
        }
        let mut peer = far::guest(far::params(), number);
        let page = if self.0 == rfc::Level::Initial && !matches!(kind, 2 | 3) {
            use crate::common::far::initial;
            initial(&peer, 0, &[rfc::Frame::Raw(raw)])
        } else {
            for page in peer.end.hello(net.now) {
                peer.give(net, &page);
            }
            net.pass();
            for sent in net.sent() {
                peer.end.read(&sent.bytes, net.now);
            }
            peer.end.packet(self.0, raw)
        };
        peer.give(net, &page);
        net.pass();
        let mut codes = Vec::new();
        for sent in net.sent() {
            use crate::common::end::Got;
            let (got, _) = peer.end.read(&sent.bytes, net.now);
            codes.extend(got.into_iter().filter_map(|got| match got {
                Got::Close {
                    app: false, code, ..
                } => Some(code),
                _ => None,
            }));
        }
        codes.dedup();
        codes
    }
}

impl wire::Play for Kinds {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let known = cases();
        for kind in 0..=u8::MAX {
            let known = known.iter().find(|raw| raw[0] == kind);
            if self.0 == rfc::Level::App && known.is_some() {
                continue;
            }
            let raw = match kind {
                2 => vec![2, 0, 0, 0, 0],
                3 => vec![3, 0, 0, 0, 0, 1, 2, 3],
                _ => known.cloned().unwrap_or_else(|| vec![kind]),
            };
            let codes = self.guest(net, kind, &raw);
            let closed = net.drive.work.host.closed.pop();
            match self.end(kind) {
                Some((why, code)) => {
                    assert_eq!(closed, Some(why), "{kind} {:?}", self.0);
                    let want = Some(code).filter(|code| *code != 0);
                    assert!(codes.iter().copied().eq(want), "{kind}: {codes:?}");
                }
                None => assert_eq!((closed, codes), (None, vec![]), "{kind} {:?}", self.0),
            }
            if kind % 8 == 7 {
                net.after(10_000);
                net.pass();
                net.sent();
                net.drive.work.host.closed.clear();
            }
        }
    }
}

/// a 0-RTT packet is dropped silently
struct Early;
impl wire::Play for Early {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::cipher::seal;
        let mut peer = far::guest(far::params(), 0);
        let [first, second] = peer.end.hello(net.now);
        peer.give(net, &first);
        net.pass();
        net.sent();
        let keys = cipher::first(&peer.end.to, rustls::Side::Client).local;
        let ids = (&peer.end.to, &peer.end.own);
        let mut front = rfc::Head::long(rfc::Level::Hand, ids, &[], 4 + 40 + cipher::TAG);
        front[0] = 0xd0;
        let page = seal((&*keys.header, &*keys.packet), front, (0, 4), &[1; 40]);
        peer.give(net, &page);
        net.pass();
        assert!(net.sent().is_empty());
        let host = &net.drive.work.host;
        assert_eq!((host.notes.tally.junk, &host.closed[..]), (1, &[][..]));
        peer.give(net, &second);
        peer.meet::<5>(net);
    }
}

#[test]
fn levels() {
    for level in [rfc::Level::Initial, rfc::Level::Hand, rfc::Level::App] {
        wire::run(Kinds(level), Some(stream::Side::Client));
    }
    wire::run(Early, Some(stream::Side::Client));
}

/// CRYPTO at the highest offsets, sent to our dialer
struct Last(u64);
impl wire::Play for Last {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::Far::serve(far::params(), net);
        peer.meet::<10>(net);
        peer.heard.clear();
        let mut raw = vec![6];
        number::put(&mut raw, self.0);
        raw.extend([1, 42]);
        let page = peer.raw(&raw);
        peer.give(net, &page);
        peer.pass(net);
        let why = "Client Broken(Wire(Crypto, 6))";
        assert_eq!(net.drive.work.host.closed, [why]);
        assert_eq!(closes(&peer), [(false, 13)]);
    }
}

/// a new ID of this size, used by all our packets from then on
struct Ids(u8);
impl wire::Play for Ids {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let id = vec![7; self.0.into()];
        let mut peer = stage(net);
        let raw = [&[24, 1, 1, self.0][..], &id, &TOKEN].concat();
        let page = peer.raw(&raw);
        peer.give(net, &page);
        net.pass();
        let sent = net.sent();
        assert!(!sent.is_empty() && sent.iter().all(|sent| sent.bytes[1..].starts_with(&id)));
        assert_eq!(net.drive.work.host.closed, [""; 0]);
    }
}

#[test]
fn limits() {
    const MOST: u64 = (1 << 62) - 1;
    for over in [0, 1] {
        wire::run(Last(MOST - 1 + over), Some(stream::Side::Server));
        for (kind, tail) in [(12, &[42][..]), (14, &[1, 42])] {
            let mut raw = vec![kind, 8];
            number::put(&mut raw, MOST - 1 + over);
            raw.extend(tail);
            server(&raw, Some(("Flow", 0, 3)));
        }
        for kind in [18, 19, 22, 23] {
            let mut raw = vec![kind];
            number::put(&mut raw, (1 << 60) + over);
            server(&raw, (over != 0).then_some(("Frame", kind, 7)));
        }
    }
    for (prior, len) in [(1, 0), (1, 21), (2, 1)] {
        let mut raw = vec![24, 1, prior, len];
        raw.resize(20 + usize::from(len), 7);
        server(&raw, Some(("Frame", 24, 7)));
    }
    for len in [1, 20] {
        wire::run(Ids(len), Some(stream::Side::Client));
    }
    for raw in [
        &[7, 0][..],
        &[2, 1, 0, 0, 2],
        &[3, 1, 0, 1, 0, 0, 0, 0, 0, 0],
    ] {
        server(raw, Some(("Frame", raw[0], 7)));
    }
}

/// a stream sends one byte per packet up to number `top`, the last twenty stay unacknowledged
fn drip(net: &mut wire::Wire<'_, '_, '_>, top: u64) -> (far::Far, Vec<(u64, u64)>) {
    let mut says = far::params();
    says.stream = [0; 3];
    let mut peer = far::connect(net, says);
    peer.send(net, &[far::part(0, 0, b"L64", true)]);
    let id = far::id(stream::Side::Client, stream::Dir::Bi, 0);
    for limit in 1u8.. {
        let next = peer.seen.next();
        if next > top {
            break;
        }
        if next + 22 == top {
            peer.ack(net);
            peer.heard.clear();
        }
        peer.send(
            net,
            &[rfc::Frame::Max(rfc::Limit::Stream(id, limit.into()))],
        );
    }
    assert_eq!(peer.seen.next(), top + 1);
    let bytes = offsets(&peer);
    peer.heard.clear();
    (peer, bytes)
}

/// packet number and stream offset of every byte
fn offsets(peer: &far::Far) -> Vec<(u64, u64)> {
    let mut all = Vec::new();
    for packet in &peer.heard {
        for one in packet.frames() {
            if let rfc::Frame::Stream { offset, bytes, .. } = one {
                all.extend((0..bytes.len() as u64).map(|at| (packet.number, offset.get() + at)));
            }
        }
    }
    all
}

/// a raw ACK, and the packet numbers in it
struct Ack<'a> {
    raw: &'a [u8],
    runs: Vec<ops::Range<u64>>,
}

impl wire::Play for Ack<'_> {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let top = self.raw[1].into();
        let (mut peer, sent) = drip(net, top);
        let page = peer.raw(self.raw);
        peer.give(net, &page);
        peer.pass(net);
        assert_eq!(net.drive.work.host.closed, [""; 0], "{:?}", self.raw);
        let mut again: Vec<_> = offsets(&peer).into_iter().map(|byte| byte.1).collect();
        again.sort_unstable();
        let is_lost = |number| {
            let is_named = self.runs.iter().any(|run| run.contains(&number));
            number + 3 <= top && !is_named
        };
        let lost = sent.into_iter().filter(|byte| is_lost(byte.0));
        let lost: Vec<_> = lost.map(|byte| byte.1).collect();
        assert!(!lost.is_empty());
        assert_eq!(again, lost, "{:?}", self.raw);
    }
}

/// 32 ranges, the last one reaches below zero
struct Below;
impl wire::Play for Below {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let (mut peer, _) = drip(net, 62);
        let mut raw = vec![2, 62, 0, 31, 0];
        raw.resize(66, 0);
        raw.push(1);
        let page = peer.raw(&raw);
        peer.give(net, &page);
        peer.pass(net);
        let why = "Server Broken(Wire(Frame, 2))";
        assert_eq!(net.drive.work.host.closed, [why]);
        assert_eq!(closes(&peer), [(false, 7)]);
    }
}

#[test]
fn ranges() {
    let mut even = vec![2, 62, 0, 31, 0];
    even.resize(67, 0);
    for (raw, runs) in [
        (&[2, 20, 0, 1, 2, 1, 2][..], vec![18..21, 13..16]),
        (&[3, 20, 5, 1, 2, 2, 2, 1, 2, 3], vec![18..21, 12..15]),
        (&[2, 20, 0, 1, 2, 0x40, 2, 2], vec![18..21, 12..15]),
        (&even, (0..32).map(|n| 2 * n..2 * n + 1).collect()),
    ] {
        wire::run(Ack { raw, runs }, Some(stream::Side::Client));
    }
    wire::run(Below, Some(stream::Side::Client));
}

/// a datagram between every number of padding bytes
struct Zeros;
impl wire::Play for Zeros {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        for size in 3..73 {
            for at in 0..=size - 3 {
                let mut raw = vec![0; size];
                raw[at..at + 3].copy_from_slice(&[0x31, 1, at as u8]);
                let page = peer.raw(&raw);
                peer.give(net, &page);
                if at % 32 == 31 {
                    net.pass();
                }
            }
            peer.ack(net);
            let host = &mut net.drive.work.host;
            let mails: Vec<_> = host.notes.mails.drain(..).flatten().collect();
            assert!(mails.iter().copied().eq(0..=size as u8 - 3), "{mails:?}");
            assert_eq!(host.closed, [""; 0], "{size}");
        }
    }
}

#[test]
fn zeros() {
    wire::run(Zeros, Some(stream::Side::Client));
}

/// size of a packet filled with whole blocks
const fn full(width: usize) -> usize {
    const FRONT: usize = rfc::SHORT + 4;
    let count = width - FRONT - cipher::TAG;
    FRONT + count - count % 16 + cipher::TAG
}

/// every control frame next to a download, in packets up to this size
struct Room(usize);
impl wire::Play for Room {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::echo::answer;
        let says = rfc::Params {
            mtu: self.0 as u64,
            data: 1 << 24,
            stream: [1 << 24; 3],
            ..far::params()
        };
        let mut peer = far::connect(net, says);
        for _ in 0..3 {
            peer.ack(net);
        }
        let asks = [0, 1].map(|index| far::part(index, 0, b"L64", true));
        peer.send(net, &asks);
        let id = far::id(stream::Side::Client, stream::Dir::Bi, 1);
        let one = codec::Varint::from(1u8);
        let owes = [
            rfc::Frame::Stop { id, code: one },
            far::part(2, 0, b"oddT is too long", false),
            rfc::Frame::Retire(one),
            rfc::Frame::Issue {
                index: one,
                prior: one,
                id: rfc::Cid::new(&ID),
                token: TOKEN,
            },
            rfc::Frame::Ask([5; 8]),
        ];
        peer.turn(net, &owes);
        peer.pass(net);
        for at in 0..36 {
            peer.turn(net, &[far::part(3, 1000 * at, &[7; 1000], false)]);
            peer.pass(net);
        }
        for _ in 0..200 {
            peer.ack(net);
        }
        peer.send(net, &[far::part(4, 0, b"E", true)]);
        far::reply(&peer, Some(0), &answer(b"L64"), 0, true);
        let mut kinds = [false; 9];
        let mut is_full = false;
        for packet in &peer.heard {
            assert!(packet.size <= self.0, "{} of {}", packet.size, self.0);
            for one in packet.frames() {
                let kind = match one {
                    rfc::Frame::Max(rfc::Limit::Data(_)) => 0,
                    rfc::Frame::Max(rfc::Limit::Stream(..)) => 1,
                    rfc::Frame::Max(rfc::Limit::Streams(..)) => 2,
                    rfc::Frame::Reset { .. } => 3,
                    rfc::Frame::Stop { .. } => 4,
                    rfc::Frame::Issue { index, .. } if index.get() == 2 => 5,
                    rfc::Frame::Retire(_) => 6,
                    rfc::Frame::Answer(data) => {
                        assert_eq!(data, [5; 8]);
                        7
                    }
                    rfc::Frame::Close { app, code, .. } => {
                        assert_eq!((app, code.get()), (true, 6));
                        8
                    }
                    rfc::Frame::Stream { .. } => {
                        is_full |= packet.size == full(self.0);
                        continue;
                    }
                    _ => continue,
                };
                kinds[kind] = true;
            }
        }
        assert_eq!((kinds, is_full), ([true; 9], true), "width {}", self.0);
    }
}

#[test]
fn room() {
    for width in 1200..=1452 {
        wire::run(Room(width), Some(stream::Side::Client));
    }
}

/// largest length that fits in `room` together with its length prefix
fn most(room: usize) -> usize {
    let size = |count| if count < 0x40 { 1 } else { 2 };
    let fits = |count: &usize| count + size(*count) <= room;
    (0..room).rev().find(fits).unwrap_or(0)
}

/// our dialer's hello with a token of this size: every packet but the last is full
struct Token(usize);
impl wire::Play for Token {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::{cipher::tag, wire::Sent};
        let pieces = |sent: &[Sent], to: &rfc::Cid| {
            let keys = cipher::first(to, rustls::Side::Server).remote;
            let mut all = Vec::new();
            for sent in sent {
                let rfc::Head::Long { body, .. } = rfc::Head::read(&sent.bytes) else {
                    panic!("a hello")
                };
                let keys = (&*keys.header, &*keys.packet);
                let open = cipher::open(keys, &sent.bytes, body.start, 0).expect("Initial");
                let count = open.frames.len();
                let frames = rfc::Frame::all(&open.frames);
                let rfc::Frame::Crypto { offset, bytes } = frames[0] else {
                    panic!("{:?}", frames[0])
                };
                all.push((offset.get() as usize, bytes.len(), count, frames.len()));
            }
            all
        };
        net.pass();
        let hello = net.sent();
        let rfc::Head::Long { to, from, .. } = rfc::Head::read(&hello[0].bytes) else {
            panic!("a hello")
        };
        let whole = pieces(&hello, &to).last().map(|last| last.0 + last.1);
        let next = rfc::Cid::new(&[0xbb]);
        let mut page = rfc::Head::long(rfc::Level::Hand, (&from, &next), &[], 0);
        page.truncate(page.len() - 2);
        page[0] = 0xf0;
        page.extend(vec![7; self.0]);
        page.extend(tag(&to, &page));
        net.come(stream::Side::Client, rig::address(1), &page);
        net.pass();
        let hello = net.sent();
        assert!(hello.iter().all(|sent| sent.bytes.len() == 1200));
        let mut at = 0;
        for (offset, count, room, frames) in pieces(&hello, &next) {
            assert_eq!(offset, at, "token {}", self.0);
            at += count;
            if Some(at) == whole {
                break;
            }
            let front = if offset < 0x40 { 2 } else { 3 };
            assert_eq!(count, most(room - front), "token {}", self.0);
            let size = if count < 0x40 { 1 } else { 2 };
            assert_eq!(frames - 1, room - front - size - count, "token {}", self.0);
        }
        assert!(at > 0);
    }
}

/// a stream granted these amounts sends exactly as much, in full packets
struct Steps;
impl wire::Play for Steps {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut says = far::params();
        (says.data, says.stream) = (1 << 24, [0; 3]);
        let mut peer = far::connect(net, says);
        for _ in 0..3 {
            peer.ack(net);
        }
        peer.send(net, &[far::part(0, 0, b"L4096", true)]);
        let id = far::id(stream::Side::Client, stream::Dir::Bi, 0);
        let mut limit = 0u32;
        for count in (1..=1500).chain((1500..=16_500).step_by(97)) {
            peer.heard.clear();
            let old = limit;
            limit += count;
            peer.turn(
                net,
                &[rfc::Frame::Max(rfc::Limit::Stream(id, limit.into()))],
            );
            peer.pass(net);
            for _ in 0..40 {
                if far::heard(&peer) == count as usize {
                    break;
                }
                peer.ack(net);
            }
            let mut at = u64::from(old);
            for packet in &peer.heard {
                let frames = packet.frames();
                let mut is_told = false;
                let start = at;
                for one in &frames {
                    match one {
                        rfc::Frame::Stream { offset, bytes, .. } => {
                            assert_eq!(offset.get(), at);
                            at += bytes.len() as u64;
                        }
                        rfc::Frame::Ack(_) => is_told = true,
                        _ => {}
                    }
                }
                if at != start && at < limit.into() {
                    assert_eq!(packet.size, full(1452), "{count}");
                    let pads = frames.contains(&rfc::Frame::Padding);
                    assert!(is_told || !pads, "{count}: {frames:?}");
                }
            }
            assert_eq!(at, limit.into(), "{count}");
        }
    }
}

#[test]
fn fit() {
    for count in 1..=1140 {
        wire::run(Token(count), Some(stream::Side::Server));
    }
    wire::run(Steps, Some(stream::Side::Client));
}
