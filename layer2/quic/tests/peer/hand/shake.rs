use crate::common::{end, far, rfc, tls, wire};
use dope_quic::{codec, stream};
use dope_tls::rustls;

/// a guest whose hello is one datagram
fn guest(number: u64) -> far::Far {
    with(tls::short(true), number)
}

pub(super) fn with(config: rustls::ClientConfig, number: u64) -> far::Far {
    use crate::common::end::End;
    let mut peer = far::guest(far::params(), number);
    peer.end = End::dial(&config.into(), far::params(), number);
    peer
}

fn sent(net: &mut wire::Wire<'_, '_, '_>) -> Vec<wire::Sent> {
    net.pass();
    net.sent()
}

fn level(page: &[u8]) -> (rfc::Level, usize) {
    use crate::common::rfc::Head;
    match Head::read(page) {
        Head::Long { level, body, .. } => (level, body.end),
        head => panic!("{head:?} in a handshake"),
    }
}

struct Open;
impl wire::Play for Open {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::part;
        let mut peer = guest(0);
        let hello = peer.end.page(net.now).expect("a hello");
        assert_eq!((hello.len(), peer.end.is_ready()), (1200, false));
        peer.give(net, &hello);
        let answer = sent(net);
        let page = &answer[0].bytes;
        let (first, at) = level(page);
        assert_eq!(first, rfc::Level::Initial);
        assert_eq!(level(&page[at..]).0, rfc::Level::Hand);
        for sent in &answer {
            peer.open(sent, net);
        }
        let (said, _) = peer.ready.as_ref().expect("both sides are through");
        assert_eq!((said.data, said.count), (65_536, [8, 3]));
        peer.shake(net);
        assert_eq!(net.drive.work.host.opened, [0, 0]);
        peer.pass(net);
        assert_eq!(net.drive.work.host.opened, [0, 1]);
        assert!(peer.end.done().is_none(), "once");
        peer.send(net, &[part(0, 0, b"hi", true)]);
        assert!(far::frames(&peer).any(|f| f == part(0, 0, b"hi", true)));
    }
}

#[test]
fn open() {
    wire::run(Open, Some(stream::Side::Client));
}

/// a NewSessionTicket valid for two hours, with the ticket `tickets`
const TICKET: &[u8] = b"\x04\0\0\x16\0\0\x1c\x20\x01\x02\x03\x04\x02\0\0\0\x07tickets\0\0";

const fn crypto(offset: codec::Varint, bytes: &[u8]) -> rfc::Frame<'_> {
    rfc::Frame::Crypto { offset, bytes }
}

struct Crypto(Option<codec::Varint>);
impl wire::Play for Crypto {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::Far::serve(far::params(), net);
        peer.meet::<10>(net);
        peer.send(net, &[rfc::Frame::Done]);
        peer.send(net, &[crypto(codec::Varint::ZERO, TICKET)]);
        assert_eq!(net.drive.work.host.closed, [""; 0], "a ticket is taken");
        peer.heard.clear();
        let Some(offset) = self.0 else { return };
        peer.send(net, &[crypto(offset, &[0])]);
        assert_eq!(
            net.drive.work.host.closed,
            ["Client Broken(Wire(Crypto, 6))"]
        );
        let (app, code, reason) = (false, 0xdu8.into(), &[][..]);
        assert!(far::frames(&peer).any(|f| f == rfc::Frame::Close { app, code, reason }));
    }
}

#[test]
fn ticket() {
    wire::run(Crypto(None), Some(stream::Side::Server));
}

#[test]
fn beyond() {
    for offset in [codec::Varint::from(100_000u32), codec::Varint::MAX] {
        wire::run(Crypto(Some(offset)), Some(stream::Side::Server));
    }
}

struct Early(codec::Varint);
impl wire::Play for Early {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = guest(0);
        let page = far::initial(&peer, 0, &[crypto(self.0, &[0])]);
        peer.give(net, &page);
        let [answer]: [_; 1] = sent(net).try_into().expect("one answer");
        let (got, _) = peer.end.read(&answer.bytes, net.now);
        let (app, code, reason) = (false, 0xd, Vec::new());
        assert_eq!(got, [end::Got::Close { app, code, reason }]);
        assert_eq!(net.drive.work.host.opened, [0, 0]);
    }
}

#[test]
fn window() {
    for offset in [codec::Varint::from(65_536u32), codec::Varint::MAX] {
        wire::run(Early(offset), Some(stream::Side::Client));
    }
}

/// a flight of seven certificates: full datagrams, at most three times the received bytes
struct Size;
impl wire::Play for Size {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = guest(0);
        let hello = peer.end.page(net.now).expect("a hello");
        peer.give(net, &hello);
        let answer = sent(net);
        let sizes: Vec<_> = answer.iter().map(|sent| sent.bytes.len()).collect();
        assert_eq!(sizes.len(), 3);
        assert!(sizes.iter().sum::<usize>() <= 3 * hello.len(), "{sizes:?}");
        for sent in &answer {
            let is_first = level(&sent.bytes).0 == rfc::Level::Initial;
            assert!(!is_first || sent.bytes.len() == 1200, "{sizes:?}");
            peer.open(sent, net);
        }
        assert!(peer.ready.is_some(), "the whole flight");
        assert!(sent(net).is_empty());
    }
}

#[test]
fn size() {
    wire::chain(Size, 7, true, Some(stream::Side::Client));
}

struct Split;
impl wire::Play for Split {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::tls::client;
        let mut config = client(None);
        config.alpn_protocols.extend((0..6).map(|n| vec![n; 200]));
        let mut peer = with(config, 0);
        let pages = [(); 3].map(|()| peer.end.page(net.now).expect("a part of the hello"));
        assert!(!peer.end.is_ready());
        for at in [2, 0] {
            peer.give(net, &pages[at]);
            for sent in sent(net) {
                let (_, end) = level(&sent.bytes);
                assert_eq!(end, sent.bytes.len(), "an Initial alone");
                peer.open(&sent, net);
            }
            assert!(peer.end.heard.iter().all(|(_, frames)| {
                let frames = rfc::Frame::all(frames);
                !frames
                    .iter()
                    .any(|f| matches!(f, rfc::Frame::Crypto { .. }))
            }));
        }
        peer.give(net, &pages[1]);
        for sent in sent(net) {
            peer.open(&sent, net);
        }
        assert!(peer.ready.is_some());
        assert_eq!(
            net.drive.work.host.opened,
            [0, 0],
            "until the peer has shown itself"
        );
        peer.meet::<2>(net);
    }
}

#[test]
fn split() {
    wire::run(Split, Some(stream::Side::Client));
}

/// a client with another ALPN protocol
struct Alpn;
impl wire::Play for Alpn {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut config = tls::short(true);
        config.alpn_protocols = vec![b"wrong".to_vec()];
        let mut peer = with(config, 0);
        let hello = peer.end.page(net.now).expect("a hello");
        peer.give(net, &hello);
        let [answer]: [_; 1] = sent(net).try_into().expect("one answer");
        let (got, _) = peer.end.read(&answer.bytes, net.now);
        let (app, code, reason) = (false, 0x178, Vec::new());
        assert_eq!(got, [end::Got::Close { app, code, reason }]);
        assert_eq!(net.drive.work.host.opened, [0, 0]);
    }
}

/// a server with an unknown issuer
struct Issuer;
impl wire::Play for Issuer {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::Far::serve(far::params(), net);
        peer.shake(net);
        let mut closed = false;
        for sent in sent(net) {
            let (got, _) = peer.end.read(&sent.bytes, net.now);
            let (app, code, reason) = (false, 0x130, Vec::new());
            closed |= got.contains(&end::Got::Close { app, code, reason });
        }
        assert!(closed);
        let why = "Client Broken(Tls(InvalidCertificate(UnknownIssuer), 48))";
        assert_eq!(net.drive.work.host.closed, [why]);
    }
}

#[test]
fn wrong() {
    wire::run(Alpn, Some(stream::Side::Client));
    wire::chain(Issuer, 1, false, Some(stream::Side::Server));
}

/// this datagram gets at most an ACK and changes no timer; the first of a guest starts the limit of its handshake
fn quiet(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far, page: &[u8]) {
    use dope::timer::Span;
    let rest = net.rest.min(Span::ms(600_001));
    peer.give(net, page);
    let count = peer.end.heard.len();
    for sent in sent(net) {
        peer.open(&sent, net);
    }
    let more = peer.end.heard[count..].iter();
    let more: Vec<_> = more.flat_map(|(_, bytes)| rfc::Frame::all(bytes)).collect();
    let is_bare = |f: &rfc::Frame<'_>| !f.is_asking();
    assert!(more.iter().all(is_bare), "{more:?}");
    assert_eq!(net.rest, rest);
}

/// what is done to each datagram of the peer
#[derive(Clone, Copy)]
enum Harm {
    Copy,
    Forged,
}

struct Harms(Harm, stream::Side);
impl wire::Play for Harms {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::wire::other;
        let Self(harm, side) = self;
        let mut peer = match side {
            stream::Side::Client => guest(0),
            stream::Side::Server => far::Far::serve(far::params(), net),
        };
        for _ in 0..3 {
            while let Some(page) = peer.end.page(net.now) {
                let mut at = 0;
                while matches!(harm, Harm::Forged) && at < page.len() {
                    let (_, end) = level(&page[at..]);
                    let mut bad = page[at..at + end].to_vec();
                    bad[end - 1] ^= 1;
                    quiet(net, &mut peer, &bad);
                    at += end;
                }
                peer.give(net, &page);
                for sent in sent(net) {
                    peer.open(&sent, net);
                }
                if let Harm::Copy = harm {
                    quiet(net, &mut peer, &page);
                }
            }
            peer.pass(net);
        }
        assert!(peer.ready.is_some());
        let mut want = [0; 2];
        want[other(side) as usize] = 1;
        assert_eq!(net.drive.work.host.opened, want);
        assert_eq!(net.drive.work.host.closed, [""; 0]);
    }
}

#[test]
fn copy() {
    for side in [stream::Side::Client, stream::Side::Server] {
        wire::run(Harms(Harm::Copy, side), Some(side));
    }
}

#[test]
fn forged() {
    for side in [stream::Side::Client, stream::Side::Server] {
        wire::run(Harms(Harm::Forged, side), Some(side));
    }
}

/// both ends are ours, one datagram is lost
struct Lost(usize);
impl wire::Play for Lost {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        net.drive.work.host.client.ask(b"through");
        let mut count = 0;
        for _ in 0..500 {
            net.pass();
            let flight = net.sent();
            for sent in &flight {
                if count != self.0 {
                    net.give(sent);
                }
                count += 1;
            }
            if !net.drive.work.host.answers.is_empty() {
                assert_eq!(net.drive.work.host.opened, [1, 1]);
                assert_eq!(net.drive.work.host.closed, [""; 0]);
                assert!(count > self.0, "only {count} went");
                return;
            }
            if flight.is_empty() {
                net.after(net.rest.get().clamp(1, 1000));
            }
        }
        panic!("the handshake stands still without datagram {}", self.0)
    }
}

#[test]
fn lost() {
    for index in 0..40 {
        wire::chain(Lost(index), 109, true, None);
    }
}

struct Storm(u64);
impl wire::Play for Storm {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::wire::Noise;
        let seed = self.0;
        let mut noise = Noise::new(seed);
        noise.harm = wire::Harm::Loss(seed as usize % 41);
        (noise.twice, noise.delay, noise.more) = (25, 100, 5_000);
        net.drive.work.host.client.ask(b"through");
        net.noise(&mut noise, 600_000, 1);
        assert_eq!(net.drive.work.host.answers, [b"through"], "seed {seed}");
        let is_late = |why: &String| why.ends_with(" Late");
        let closed = &net.drive.work.host.closed;
        assert!(closed.iter().all(is_late), "seed {seed}: {closed:?}");
    }
}

#[test]
fn storm() {
    for seed in 0..2000 {
        wire::run(Storm(seed), None);
    }
}

/// ten gaps in a hello, two more than are buffered
struct Gaps;
impl wire::Play for Gaps {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::serves;
        let peer = guest(0);
        let holes = [0u8, 1, 2, 3, 4, 5, 6, 7, 8, 9].map(|n| crypto((2 * n).into(), &[1]));
        peer.give(net, &far::initial(&peer, 0, &holes));
        assert!(sent(net).is_empty(), "what is not kept is not acknowledged");
        assert_eq!(net.drive.work.host.closed, [""; 0]);
        serves(net, 1);
    }
}

#[test]
fn gaps() {
    wire::run(Gaps, Some(stream::Side::Client));
}

/// a client that never acknowledges a long flight but keeps sending PING
struct Shut;
impl wire::Play for Shut {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = guest(0);
        let hello = peer.end.page(net.now).expect("a hello");
        peer.give(net, &hello);
        let mut size = 0;
        for _ in 0..8 {
            let mut alone = Vec::new();
            for sent in sent(net) {
                let before = peer.end.heard.len();
                peer.open(&sent, net);
                let frames = peer.end.heard[before..].iter();
                let frames: Vec<_> = frames
                    .flat_map(|(_, bytes)| rfc::Frame::all(bytes))
                    .collect();
                if frames.iter().any(rfc::Frame::is_asking) {
                    size += sent.bytes.len();
                } else {
                    assert!(matches!(frames[..], [rfc::Frame::Ack(_)]), "{frames:?}");
                    alone.push(sent.bytes.len());
                }
            }
            assert!(size <= 12_000, "{size}");
            if size > 12_000 - 1200 && !alone.is_empty() {
                assert!(matches!(alone[..], [..100]), "{alone:?}");
                return;
            }
            let ping = peer.end.packet(rfc::Level::Hand, &[1]);
            peer.give(net, &ping);
        }
        panic!("the window is never shut: {size}")
    }
}

#[test]
fn shut() {
    wire::chain(Shut, 109, true, Some(stream::Side::Client));
}

/// our dialer sends probes until its handshake is confirmed
struct Probes(bool);
impl wire::Play for Probes {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::Far::serve(far::params(), net);
        peer.meet::<4>(net);
        assert!(!peer.end.is_ready());
        if self.0 {
            peer.send(net, &[rfc::Frame::Done]);
            peer.ack(net);
        }
        let begun = net.now;
        let mut count = 0;
        while net.now.ns() < begun.ns() + 10_000_000_000 {
            net.after(net.rest.get().clamp(1, 1000));
            count += sent(net)
                .iter()
                .filter(|sent| sent.bytes[0] & 0xf0 == 0xe0)
                .count();
        }
        assert_eq!(count == 0, self.0, "{count} probes");
    }
}

#[test]
fn probes() {
    for is_told in [false, true] {
        wire::run(Probes(is_told), Some(stream::Side::Server));
    }
}
