use crate::common::{cipher, echo, far, parts, rfc, rig, wire};
use dope_quic::{codec, stream};
use dope_sys::socket::addr;

const HEAD: usize = rfc::SHORT + 4 + cipher::TAG;

fn is_owed(peer: &mut far::Far, got: &mut parts::Parts) -> bool {
    let mut asks = false;
    for packet in peer.heard.drain(..) {
        assert_eq!(packet.to, peer.from);
        for frame in packet.frames() {
            asks |= frame.is_asking();
            assert!(!matches!(frame, rfc::Frame::Ask(_)));
            if let rfc::Frame::Stream {
                id,
                offset,
                bytes,
                fin,
            } = frame
            {
                assert_eq!(u64::from(id), 0);
                got.hear(offset.get(), bytes, fin);
            }
        }
    }
    asks
}

fn half(net: &mut wire::Wire<'_, '_, '_>, got: &mut parts::Parts, kb: u32) -> far::Far {
    let mut said = far::params();
    let limit = kb as usize * 512;
    said.data = limit as u64;
    let mut peer = far::connect(net, said);
    peer.ack(net);
    peer.send(net, &[far::part(0, 0, format!("L{kb}").as_bytes(), true)]);
    loop {
        assert!(!peer.heard.is_empty(), "stalled at {}", got.front().len());
        is_owed(&mut peer, got);
        if got.front().len() == limit {
            return peer;
        }
        peer.ack(net);
    }
}

fn pair(peer: &mut far::Far, home: addr::Internet) -> [[u8; 8]; 2] {
    let mut pair = [None; 2];
    peer.heard.retain(|packet| {
        let frames = packet.frames();
        if let [rfc::Frame::Ask(data), rfc::Frame::Padding] = frames[..] {
            let old = packet.to == home;
            if old {
                assert_eq!(packet.size, 1200);
            } else {
                assert_eq!(packet.to, peer.from);
            }
            assert_eq!(pair[usize::from(old)].replace(data), None);
            false
        } else {
            assert_eq!(packet.to, peer.from);
            assert!(!frames.iter().any(|f| matches!(f, rfc::Frame::Ask(_))));
            true
        }
    });
    let pair = pair.map(|data| data.expect("challenge"));
    assert_ne!(pair[0], pair[1]);
    pair
}

struct Shut;
impl wire::Play for Shut {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        const SIZE: usize = 800;
        let mut said = far::params();
        said.mtu = 1200;
        let mut peer = far::connect(net, said);
        peer.ack(net);
        let home = peer.from;
        peer.from = rig::address(7);
        let mut frames = Vec::new();
        far::part(0, 0, b"L2", true).write(&mut frames);
        frames.resize(SIZE - HEAD, 0);
        let page = peer.bent(0, (2, 4), &frames);
        assert_eq!(page.len(), SIZE);
        peer.give(net, &page);
        peer.heard.clear();
        peer.pass(net);
        let is_ack = |frame: rfc::Frame<'_>| matches!(frame, rfc::Frame::Ack(_));
        let here = peer.heard.iter().filter(|packet| packet.to != home);
        let left = (3 * SIZE).checked_sub(here.map(|packet| packet.size).sum());
        assert!(left.is_some_and(|left| left < 64), "{left:?} bytes left");
        assert!(!far::frames(&peer).any(is_ack));
        let [new, _] = pair(&mut peer, home);
        peer.heard.clear();
        peer.pass(net);
        assert!(peer.heard.is_empty(), "{:?}", peer.heard);

        let mut frames = Vec::new();
        rfc::Frame::Answer(new).write(&mut frames);
        peer.give(net, &peer.bent(0, (3, 4), &frames));
        peer.pass(net);
        assert!(far::frames(&peer).any(is_ack));
    }
}

/// an ACK waits while the amplification limit is used up, and goes once the address is validated
#[test]
fn shut() {
    wire::run(Shut, Some(stream::Side::Client));
}

enum Move {
    Near,
    Far,
    Limit,
    Answer,
    Wrong,
    Back,
    Spoof,
}

impl wire::Play for Move {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut got = parts::Parts::default();
        let mut peer = half(net, &mut got, 64);
        let home = peer.from;
        peer.from = if matches!(self, Self::Far) {
            use std::net::SocketAddr;
            peer.ack(net);
            let grant = rfc::Frame::Max(rfc::Limit::Data(49152u32.into()));
            let lost = peer.seal(&[grant]);
            peer.give(net, &lost);
            net.pass();
            assert!(net.sent().len() >= 10);
            addr::Internet::from(&SocketAddr::from(([127, 0, 0, 2], 7)))
        } else {
            rig::address(7)
        };
        let size = match self {
            Self::Near => 1200,
            Self::Answer | Self::Far => 400,
            _ => 100,
        };
        let limit = codec::Varint::from(65536u32);
        let mut body = vec![rfc::Frame::Padding; size - HEAD - limit.size()];
        body[0] = rfc::Frame::Ping;
        body[1] = rfc::Frame::Max(rfc::Limit::Data(limit));
        let packet = peer.seal(&body);
        assert_eq!(packet.len(), size);
        peer.give(net, &packet);
        peer.pass(net);
        let total = peer.heard.iter().map(|p| p.size).sum::<usize>();
        let [mut new, old] = pair(&mut peer, home);
        match self {
            Self::Limit | Self::Wrong => {
                let mut sent = size;
                peer.heard.clear();
                if matches!(self, Self::Wrong) {
                    new[0] ^= 1;
                    let wrong = peer.seal(&[rfc::Frame::Answer(new)]);
                    sent += wrong.len();
                    peer.give(net, &wrong);
                }
                net.after(25);
                peer.pass(net);
                let got = total - 1200 + peer.heard.iter().map(|p| p.size).sum::<usize>();
                assert!(got <= 3 * sent, "{got} bytes for {sent}");
                return;
            }
            Self::Back => {
                net.after(3 * (1 + 25));
                peer.pass(net);
                assert!(!far::frames(&peer).any(|f| matches!(f, rfc::Frame::Stream { .. })));
                peer.heard.clear();
                net.after(1);
                peer.pass(net);
                peer.from = home;
            }
            Self::Spoof => {
                peer.from = home;
                peer.give(net, &packet);
                peer.pass(net);
                assert!(peer.heard.is_empty());
                peer.send(net, &[rfc::Frame::Answer(old)]);
            }
            Self::Near | Self::Answer | Self::Far => {
                if matches!(self, Self::Near) {
                    peer.ack(net);
                    is_owed(&mut peer, &mut got);
                    assert!(got.front().len() > 32768);
                }
                peer.send(net, &[rfc::Frame::Answer(new)]);
            }
        }
        let at = peer.from;
        if matches!(self, Self::Far) {
            peer.pass(net);
            assert!((1..=10).contains(&peer.heard.len()));
            recover::<{ usize::MAX }>(net, peer, &mut got, wire::dice(0));
        } else {
            while !got.is_whole() {
                assert!(!peer.heard.is_empty(), "stalled");
                is_owed(&mut peer, &mut got);
                peer.ack(net);
            }
        }
        assert!(got.is_whole());
        assert_eq!(got.front(), echo::answer(b"L64"));
        let host = &net.drive.work.host;
        assert!(host.closed.is_empty());
        assert_eq!(host.notes.place.map(|place| place.address), Some(at));
    }
}

#[test]
fn near() {
    wire::run(Move::Near, Some(stream::Side::Client));
}

#[test]
fn remote() {
    wire::run(Move::Far, Some(stream::Side::Client));
}

#[test]
fn limit() {
    wire::run(Move::Limit, Some(stream::Side::Client));
}

#[test]
fn answer() {
    wire::run(Move::Answer, Some(stream::Side::Client));
}

#[test]
fn wrong() {
    wire::run(Move::Wrong, Some(stream::Side::Client));
}

#[test]
fn back() {
    wire::run(Move::Back, Some(stream::Side::Client));
}

#[test]
fn spoof() {
    wire::run(Move::Spoof, Some(stream::Side::Client));
}

enum Check {
    Probe,
    Older,
    Many,
    Dialed,
}

impl wire::Play for Check {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = match self {
            Self::Dialed => far::Far::serve(far::params(), net),
            _ => far::Far::client(far::params(), 0),
        };
        peer.meet::<10>(net);
        peer.heard.clear();
        let home = peer.from;
        let away = rig::address(7);
        match self {
            Self::Probe => {
                peer.from = away;
                for (size, range) in [(1200, 1200..=1200), (50, 43..=150)] {
                    let data = (size as u64).to_be_bytes();
                    let mut body = vec![rfc::Frame::Padding; size - HEAD - data.len()];
                    body[0] = rfc::Frame::Ask(data);
                    peer.send(net, &body);
                    let mut replies = peer.heard.extract_if(.., |p| p.to != home);
                    let reply = replies.next().expect("response");
                    assert_eq!(reply.to, away);
                    let answer = rfc::Frame::Answer(data);
                    assert_eq!(reply.frames(), [answer, rfc::Frame::Padding]);
                    assert!(range.contains(&reply.size));
                    assert!(replies.next().is_none());
                }
                peer.from = home;
                peer.send(net, &[far::part(0, 0, b"two", true)]);
            }
            Self::Older => {
                let old = peer.seal(&[far::part(0, 0, b"two", true)]);
                peer.send(net, &[rfc::Frame::Ping]);
                peer.from = away;
                peer.give(net, &old);
                peer.pass(net);
            }
            Self::Many => {
                let asks: Vec<_> = (0..100).map(|i| rfc::Frame::Ask([i; 8])).collect();
                peer.send(net, &asks);
                peer.pass(net);
                let count = far::frames(&peer)
                    .filter(|f| matches!(f, rfc::Frame::Answer(_)))
                    .count();
                assert!((1..=8).contains(&count));
                return;
            }
            Self::Dialed => {
                let missed = peer.next;
                for place in [away, home] {
                    peer.from = place;
                    peer.send(net, &[rfc::Frame::Ping]);
                    net.after(25);
                    peer.pass(net);
                }
                let mut heard = false;
                for frame in far::frames(&peer) {
                    if let rfc::Frame::Ack(ack) = frame {
                        for range in ack.runs {
                            assert!(!range.contains(&missed));
                            heard |= range.contains(&(missed + 1));
                        }
                    }
                }
                assert!(heard);
            }
        }
        assert!(peer.heard.iter().all(|p| p.to == home));
        if !matches!(self, Self::Dialed) {
            assert!(far::frames(&peer).any(|f| f == far::part(0, 0, b"two", true)));
        }
    }
}

#[test]
fn probe() {
    wire::run(Check::Probe, Some(stream::Side::Client));
}

#[test]
fn older() {
    wire::run(Check::Older, Some(stream::Side::Client));
}

#[test]
fn many() {
    wire::run(Check::Many, Some(stream::Side::Client));
}

#[test]
fn dialed() {
    wire::run(Check::Dialed, Some(stream::Side::Server));
}

enum Name {
    Fresh,
    Same,
    Spent,
}

impl wire::Play for Name {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::rfc::Cid;
        let mut peer = far::Far::client(far::params(), 0);
        peer.meet::<10>(net);
        let next = far::frames(&peer)
            .find_map(|frame| match frame {
                rfc::Frame::Issue { index, id, .. } if index.get() == 1 => Some(id),
                _ => None,
            })
            .expect("second ID");
        assert_ne!(next, peer.end.to);
        let id = Cid::of(0, 0x9901);
        if !matches!(self, Self::Spent) {
            let issue = rfc::Frame::Issue {
                index: 1u8.into(),
                prior: codec::Varint::ZERO,
                id,
                token: [7; 16],
            };
            peer.send(net, &[issue]);
        }
        if !matches!(self, Self::Same) {
            peer.end.to = next;
        }
        peer.heard.clear();
        let home = peer.from;
        peer.from = rig::address(7);
        let fresh = matches!(self, Self::Fresh);
        let want = if fresh { id } else { peer.end.own };
        let mut request = peer.seal(&[rfc::Frame::Ping]);
        for i in 0..2 {
            peer.give(net, &request);
            net.pass();
            for sent in net.sent() {
                assert_eq!(&sent.bytes[1..rfc::SHORT], want.as_ref());
                peer.open(&sent, net);
            }
            if i == 0 {
                let [new, _] = pair(&mut peer, home);
                request = peer.seal(&[rfc::Frame::Answer(new), far::part(0, 0, b"live", true)]);
            }
        }
        let retired = far::frames(&peer).filter(|f| matches!(f, rfc::Frame::Retire(_)));
        assert!(retired.eq(fresh.then_some(rfc::Frame::Retire(codec::Varint::ZERO))));
        assert!(far::frames(&peer).any(|f| f == far::part(0, 0, b"live", true)));
        assert!(net.drive.work.host.closed.is_empty());
    }
}

#[test]
fn fresh() {
    wire::run(Name::Fresh, Some(stream::Side::Client));
}

#[test]
fn same() {
    wire::run(Name::Same, Some(stream::Side::Client));
}

#[test]
fn spent() {
    wire::run(Name::Spent, Some(stream::Side::Client));
}

struct Round(u64);

impl wire::Play for Round {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut dice = wire::dice(self.0);
        let mut peer = far::connect(net, far::params());
        for i in 0..20 {
            use std::slice::from_ref;
            peer.ack(net);
            peer.heard.clear();
            let home = peer.from;
            peer.from = rig::address(2 + (i as u16 + 1) % 4);
            let bytes = vec![i as u8; 1 + dice.roll(1000)];
            let request = far::part(i, 0, &bytes, true);
            peer.send(net, from_ref(&request));
            let [new, old] = pair(&mut peer, home);
            peer.send(net, &[rfc::Frame::Answer(new)]);
            let reply = peer.seal(&[rfc::Frame::Answer(old)]);
            net.come(stream::Side::Server, home, &reply);
            peer.pass(net);
            assert!(
                far::frames(&peer).any(|f| f == request),
                "seed {}, {i}",
                self.0
            );
            assert!(peer.heard.iter().all(|p| p.to == peer.from));
        }
        assert!(net.drive.work.host.closed.is_empty());
    }
}

#[test]
fn round() {
    for seed in 0..50 {
        wire::run(Round(seed), Some(stream::Side::Client));
    }
}

struct Narrow(u64);
impl wire::Play for Narrow {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::wire::Noise;
        let seed = self.0;
        let mut noise = Noise::new(seed);
        noise.wide = 1300;
        noise.more = noise.dice.roll(3000) as u64;
        net.drive.work.host.client.ask(b"L1024");
        net.noise(&mut noise, 600_000, 1);
        assert!(
            net.drive.work.host.answers == [echo::answer(b"L1024")],
            "seed {seed}, width 1300"
        );
        assert!(
            net.drive.work.host.closed.is_empty(),
            "seed {seed}: {:?}",
            net.drive.work.host.closed
        );
    }
}

struct Shrink(u64);
impl wire::Play for Shrink {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let seed = self.0;
        let mut dice = wire::dice(seed);
        let mut got = parts::Parts::default();
        let mut peer = half(net, &mut got, 1024);
        peer.ack(net);
        let grant = rfc::Frame::Max(rfc::Limit::Data((1u32 << 20).into()));
        let packet = peer.seal(&[grant]);
        peer.give(net, &packet);
        net.after(1 + dice.roll(10) as u64);
        recover::<1250>(net, peer, &mut got, dice);
        assert!(
            got.is_whole() && got.front() == echo::answer(b"L1024"),
            "seed {seed}, width 1250"
        );
        assert!(
            net.drive.work.host.closed.is_empty(),
            "seed {seed}: {:?}",
            net.drive.work.host.closed
        );
    }
}

fn recover<const WIDE: usize>(
    net: &mut wire::Wire<'_, '_, '_>,
    mut peer: far::Far,
    got: &mut parts::Parts,
    mut dice: dope_test::Dice,
) {
    let until = net.now.ns() + 600_000_000_000;
    while !got.is_whole() && net.now.ns() < until {
        net.pass();
        for sent in net.sent() {
            if sent.bytes.len() <= WIDE {
                peer.open(&sent, net);
            }
        }
        if is_owed(&mut peer, got) {
            peer.turn(net, &[]);
            net.after(1 + dice.roll(5) as u64);
        } else {
            net.after(net.rest.get().clamp(1, 1000));
        }
    }
}

#[test]
fn narrow() {
    for seed in 0..100 {
        wire::run(Narrow(seed), None);
        wire::run(Shrink(seed), Some(stream::Side::Client));
    }
}

struct Rebind;
impl wire::Play for Rebind {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::{dial, heard};
        let mut peer = dial(net, 0);
        let ask = peer.seal(&[far::part(0, 0, b"L64", true)]);
        peer.give(net, &ask);
        for _ in 0..30_000 {
            net.after(1);
            net.pass();
            net.sent();
        }
        peer.from = rig::address(7);
        peer.send(net, &[rfc::Frame::Ping]);
        let ask = far::frames(&peer).find_map(|frame| match frame {
            rfc::Frame::Ask(data) => Some(data),
            _ => None,
        });
        let answer = rfc::Frame::Answer(ask.expect("question"));
        peer.send(net, &[answer]);
        let mut ms = 0;
        while heard(&peer) == 0 {
            assert!(ms < 200, "a download stands still behind a new port");
            net.after(1);
            peer.pass(net);
            ms += 1;
        }
    }
}

#[test]
fn rebind() {
    wire::run(Rebind, Some(stream::Side::Client));
}
