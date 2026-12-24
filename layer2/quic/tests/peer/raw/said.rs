use crate::common::{end, far, rfc, wire};
use dope_quic::stream;

/// the peer's own connection ID
const OWN: [u8; 12] = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x99, 0];

/// a transport parameter with this raw value
fn field(kind: u8, bytes: &[u8]) -> Vec<u8> {
    [&[kind, bytes.len() as u8], bytes].concat()
}

/// a peer that sends the required IDs, then these raw parameters
struct Said<'a> {
    raw: &'a [u8],
    /// its connection ID in packets, and in the parameters
    own: [&'a [u8]; 2],
    /// the ID of a Retry to our dialer
    retry: Option<&'a [u8]>,
    side: stream::Side,
    is_fine: bool,
}

/// our dialer's first ID, and its own
fn ids(net: &mut wire::Wire<'_, '_, '_>) -> (Vec<wire::Sent>, [rfc::Cid; 2]) {
    net.pass();
    let hello = net.sent();
    let rfc::Head::Long { to, from, .. } = rfc::Head::read(&hello[0].bytes) else {
        panic!("a hello")
    };
    (hello, [to, from])
}

impl Said<'_> {
    fn meet(&self, net: &mut wire::Wire<'_, '_, '_>) -> end::End {
        use crate::common::tls::server;
        let own = rfc::Cid::new(self.own[0]);
        let name = field(15, self.own[1]);
        if self.side == stream::Side::Client {
            use crate::common::tls::client;
            let raw = [&name, self.raw].concat();
            let config = client(None).into();
            return end::End::raw(&config, raw, 0x1122_3344_5566_7788.into(), own);
        }
        let (mut hello, [first, guest]) = ids(net);
        let mut to = first;
        if let Some(next) = self.retry {
            use crate::common::{cipher::tag, rfc::Level, rig::address};
            let next = rfc::Cid::new(next);
            let mut page = rfc::Head::long(Level::Hand, (&guest, &next), &[], 0);
            page.truncate(page.len() - 2);
            page[0] = 0xf0;
            page.push(1);
            page.extend(tag(&first, &page));
            net.come(stream::Side::Client, address(1), &page);
            let (again, ids) = ids(net);
            assert_eq!(ids, [next, guest]);
            (hello, to) = (again, next);
        }
        let raw = [&field(0, first.as_ref()), &name, self.raw].concat();
        let config = server(None).into();
        let mut link = end::End::serve(&config, raw, to, (guest, own));
        for sent in &hello {
            link.read(&sent.bytes, net.now);
        }
        link
    }
}

impl wire::Play for Said<'_> {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::{end::Got, wire::other};
        let mut link = self.meet(net);
        let (end, home) = (other(self.side), wire::Wire::homes()[self.side as usize]);
        let mut all = Vec::new();
        for _ in 0..4 {
            while let Some(page) = link.page(net.now) {
                net.come(end, home, &page);
            }
            net.pass();
            for sent in net.sent() {
                if sent.from == end {
                    let (got, _) = link.read(&sent.bytes, net.now);
                    all.extend(got);
                }
            }
        }
        let host = &net.drive.work.host;
        let mut opened = [0; 2];
        if self.is_fine {
            opened[end as usize] = 1;
            assert_eq!(
                (host.opened, &host.closed[..]),
                (opened, &[][..]),
                "{:x?}",
                self.raw
            );
            return;
        }
        let why = format!("{end:?} Broken(Wire(Params, 0))");
        assert_eq!(
            (host.opened, &host.closed[..]),
            (opened, &[why][..]),
            "{:x?}",
            self.raw
        );
        let (app, code, reason) = (false, 8, Vec::new());
        assert!(
            all.contains(&Got::Close { app, code, reason }),
            "{:x?}",
            self.raw
        );
    }
}

fn says(side: stream::Side, raw: &[u8], is_fine: bool) {
    let case = Said {
        raw,
        own: [&OWN; 2],
        retry: None,
        side,
        is_fine,
    };
    wire::run(case, Some(side));
}

/// our parameters, byte for byte
struct Ours(stream::Side);
impl wire::Play for Ours {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        const NUMBERS: [&[u8]; 4] = [
            &[1, 4, 0x80, 0x09, 0x27, 0xc0],
            &[3, 2, 0x45, 0xac, 4, 4, 0x80, 1, 0, 0],
            &[5, 2, 0x50, 0, 6, 2, 0x50, 0, 7, 2, 0x50, 0],
            &[8, 1, 8, 9, 1, 3],
        ];
        let [idle, wide, windows, counts] = NUMBERS;
        let peer = match self.0 {
            stream::Side::Client => far::connect(net, far::params()),
            stream::Side::Server => far::Far::serve(far::params(), net),
        };
        let id = field(15, peer.end.to.as_ref());
        let mail = [32, 2, 0x44, 0xb0];
        let want = if self.0 == stream::Side::Client {
            let first = field(0, &0x1122_3344_5566_7788u64.to_be_bytes());
            let token = peer.ready.as_ref().and_then(|ready| ready.0.ids.reset);
            let token = field(2, &token.expect("a token"));
            [&first, idle, &token, wide, windows, counts, &id, &mail].concat()
        } else {
            [idle, wide, windows, counts, &id, &mail].concat()
        };
        assert_eq!(peer.end.said(), want);
    }
}

#[test]
fn ours() {
    for side in [stream::Side::Client, stream::Side::Server] {
        wire::run(Ours(side), Some(side));
    }
}

/// a peer without parameters: our dialer may send nothing until it gets credit
struct Silent;
impl wire::Play for Silent {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::rfc::Limit;
        use dope_quic::codec::Varint;
        let mut peer = far::Far::serve(rfc::Params::NONE, net);
        peer.meet::<10>(net);
        net.drive.work.host.client.ask(b"x");
        peer.send(net, &[rfc::Frame::Done]);
        let id = far::id(stream::Side::Client, stream::Dir::Bi, 0);
        let one = Varint::from(1u8);
        let grants = [
            Limit::Streams(stream::Dir::Bi, one),
            Limit::Stream(id, one),
            Limit::Data(one),
        ];
        for grant in grants {
            use crate::common::far::heard;
            assert_eq!(heard(&peer), 0, "before {grant:?}");
            peer.send(net, &[rfc::Frame::Max(grant)]);
        }
        assert!(far::frames(&peer).any(|one| one == far::part(0, 0, b"x", true)));
    }
}

/// a datagram of 100 bytes needs a peer that accepts frames of 103
struct Mail(u64);
impl wire::Play for Mail {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let says = rfc::Params {
            datagram: self.0,
            ..rfc::Params::NONE
        };
        let mut peer = far::connect(net, says);
        net.drive.work.host.mode.mail = 1;
        peer.send(net, &[rfc::Frame::Ping]);
        let mut mails = far::frames(&peer).filter(|f| matches!(f, rfc::Frame::Datagram(_)));
        assert_eq!(mails.next().is_some(), self.0 >= 103);
    }
}

/// bytes sent under each limit of the peer
struct Theirs(stream::Side, stream::Dir);
impl wire::Play for Theirs {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let says = rfc::Params {
            data: 100,
            stream: [5, 6, 7],
            count: [2, 1],
            ..rfc::Params::NONE
        };
        let ask = b"0123456789";
        if self.0 == stream::Side::Client {
            use crate::common::far::reply;
            let mut peer = far::connect(net, says);
            peer.send(net, &[far::part(0, 0, ask, true)]);
            reply(&peer, Some(0), &ask[..5], 0, false);
            return;
        }
        let mut peer = far::Far::serve(says, net);
        peer.meet::<10>(net);
        net.drive.work.host.client.dir = self.1;
        for _ in 0..3 {
            net.drive.work.host.client.ask(ask);
        }
        peer.send(net, &[rfc::Frame::Done]);
        let (count, size) = match self.1 {
            stream::Dir::Bi => (2, 6),
            stream::Dir::Uni => (1, 7),
        };
        let mut ids = Vec::new();
        for one in far::frames(&peer) {
            if let rfc::Frame::Stream { id, bytes, fin, .. } = one {
                assert_eq!((bytes, fin), (&ask[..size], false));
                ids.push(id);
            }
        }
        let want = (0..count).map(|index| far::id(stream::Side::Client, self.1, index));
        assert!(ids.iter().copied().eq(want), "{ids:?}");
    }
}

/// a peer with this idle timeout in milliseconds
struct Idle(u64);
impl wire::Play for Idle {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut says = far::params();
        says.idle = self.0;
        let mut peer = far::connect(net, says);
        peer.send(net, &[rfc::Frame::Ping]);
        for _ in 0..3 {
            peer.ack(net);
        }
        net.after(self.0 - 1);
        net.pass();
        assert_eq!(net.drive.work.host.closed, [""; 0]);
        net.after(2);
        net.pass();
        assert_eq!(net.drive.work.host.closed, ["Server Late"]);
    }
}

#[test]
fn theirs() {
    wire::run(
        Theirs(stream::Side::Client, stream::Dir::Bi),
        Some(stream::Side::Client),
    );
    for dir in [stream::Dir::Bi, stream::Dir::Uni] {
        wire::run(
            Theirs(stream::Side::Server, dir),
            Some(stream::Side::Server),
        );
    }
    for ms in [500, 10_000] {
        wire::run(Idle(ms), Some(stream::Side::Client));
    }
}

/// probe timeout of our server under the peer's max_ack_delay and ack_delay_exponent
struct Waits {
    ack: (u64, u64),
    ms: [u64; 2],
}

impl wire::Play for Waits {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let says = rfc::Params {
            data: 1 << 20,
            stream: [1 << 20; 3],
            ack: self.ack,
            ..rfc::Params::NONE
        };
        let mut peer = far::connect(net, says);
        for _ in 0..3 {
            peer.ack(net);
        }
        for (index, ms) in (0u8..).zip(self.ms) {
            peer.heard.clear();
            peer.send(net, &[far::part(index.into(), 0, b"wait", true)]);
            assert!(!peer.heard.is_empty());
            let silent = (1..).find(|_| {
                net.after(1);
                net.pass();
                let sent = net.sent();
                for sent in &sent {
                    peer.open(sent, net);
                }
                !sent.is_empty()
            });
            assert_eq!(silent, Some(ms), "{:?}, stream {index}", self.ack);
            peer.ack(net);
            peer.send(net, &[far::part(u64::from(index) + 4, 0, b"next", true)]);
            net.after(10);
            let mut ack = peer.seen.ack(32, net.now).expect("an ACK");
            ack.delay = 1000;
            peer.send(net, &[rfc::Frame::Ack(ack)]);
        }
    }
}

#[test]
fn none() {
    for side in [stream::Side::Client, stream::Side::Server] {
        says(side, &[], true);
    }
    wire::run(Silent, Some(stream::Side::Server));
    for size in [0, 102, 103] {
        wire::run(Mail(size), Some(stream::Side::Client));
    }
    let ms = [27, 28];
    wire::run(Waits { ack: (3, 25), ms }, Some(stream::Side::Client));
}

#[test]
fn wrong() {
    for raw in [
        &[1, 0][..],
        &[1, 1, 0x40],
        &[1, 2, 0, 0],
        &[1, 1, 0, 0x40, 1, 1, 1],
        &[0x40, 64, 0, 0x40, 64, 0],
        &[3, 2, 0x44, 0xaf],
        &[8, 8, 0xd0, 0, 0, 0, 0, 0, 0, 1],
        &[9, 8, 0xd0, 0, 0, 0, 0, 0, 0, 1],
        &[10, 1, 21],
        &[11, 4, 0x80, 0, 0x40, 0],
        &[12, 1, 0],
        &[14, 1, 1],
        &[13, 0],
    ] {
        for side in [stream::Side::Client, stream::Side::Server] {
            says(side, raw, false);
        }
    }
    says(stream::Side::Client, &[14, 2, 0x40, 2], true);
    for (id, len) in [(0, 41), (1, 42), (20, 61), (21, 62), (1, 41), (1, 43)] {
        let mut raw = vec![13, len];
        raw.resize(2 + usize::from(len), 0);
        raw[26] = id;
        says(stream::Side::Client, &raw, false);
        says(stream::Side::Server, &raw, matches!(len, 42 | 61));
    }
    for (side, more) in [(stream::Side::Client, 63), (stream::Side::Server, 62)] {
        let all: Vec<_> = (64..=64 + more).map(|id| [0x40, id, 1, 42]).collect();
        let raw = all.as_flattened();
        says(side, &raw[..raw.len() - 4], true);
        says(side, raw, false);
    }
}

/// IDs may have up to 20 bytes, a reset token exactly 16
#[test]
fn sizes() {
    for size in [15, 16, 17, 20, 21] {
        let bytes = vec![7; size];
        let is_id = size <= 20;
        let name = &bytes[..size.min(20)];
        for side in [stream::Side::Client, stream::Side::Server] {
            let case = Said {
                raw: &[],
                own: [name, &bytes],
                retry: None,
                side,
                is_fine: is_id,
            };
            wire::run(case, Some(side));
        }
        for kind in [0, 2, 16] {
            says(stream::Side::Client, &field(kind, &bytes), false);
        }
        says(stream::Side::Server, &field(2, &bytes), size == 16);
        let case = Said {
            raw: &field(16, &bytes),
            own: [&OWN; 2],
            retry: Some(name),
            side: stream::Side::Server,
            is_fine: is_id,
        };
        wire::run(case, Some(stream::Side::Server));
    }
}

/// every other parameter of a server, one per entry
const PARTS: [&[u8]; 14] = [
    &[1, 2, 0x40, 64],
    &[2, 16, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
    &[3, 2, 0x44, 0xb0],
    &[4, 4, 0x80, 0, 0x40, 0],
    &[5, 1, 5],
    &[6, 1, 6],
    &[7, 1, 7],
    &[8, 8, 0xd0, 0, 0, 0, 0, 0, 0, 0],
    &[9, 1, 9],
    &[10, 1, 20],
    &[11, 2, 0x7f, 0xff],
    &[12, 0],
    &[14, 1, 3],
    &[32, 2, 0x45, 0xac],
];

#[test]
fn cuts() {
    for side in [stream::Side::Client, stream::Side::Server] {
        let mut raw = Vec::new();
        for part in PARTS {
            if side == stream::Side::Client && part[0] == 2 {
                continue;
            }
            for end in 1..=part.len() {
                raw.push(part[end - 1]);
                says(side, &raw, end == part.len());
            }
        }
    }
    for cut in [&[16][..], &[16, 1], &[0], &[0, 2, 1]] {
        says(stream::Side::Server, cut, false);
    }
}
