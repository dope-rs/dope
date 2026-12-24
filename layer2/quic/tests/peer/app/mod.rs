mod large;
mod near;
mod odd;
mod order;

use crate::common::{far, rfc, rig, wire};
use dope_quic::stream;
use std::slice;

pub(super) struct Echo;
impl wire::Play for Echo {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::connect;
        let mut peer = connect(net, far::params());
        let said = &peer.ready.as_ref().expect("parameters").0;
        assert_eq!((said.data, said.count), (65_536, [8, 3]));
        let ask = far::part(0, 0, b"hello", true);
        peer.send(net, slice::from_ref(&ask));
        assert_eq!(peer.heard.len(), 1);
        assert!(far::frames(&peer).any(|f| f == ask), "{:?}", peer.heard);
        peer.ack(net);
        peer.pass(net);
        assert_eq!(peer.heard.len(), 1);
    }
}

#[test]
fn echo() {
    wire::run(Echo, Some(stream::Side::Client));
}

struct Version;
impl wire::Play for Version {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut hello = vec![0xc0, 0xa, 0xb, 0xc, 0xd, 3, 1, 2, 3, 2, 8, 9];
        for size in [1199, 1200] {
            hello.resize(size, 0);
            net.come(stream::Side::Server, rig::address(9), &hello);
            net.pass();
            let sent = net.sent();
            assert_eq!(sent.len(), usize::from(size == 1200));
            if let [sent] = &sent[..] {
                assert_eq!(sent.to, rig::address(9));
                assert_eq!(sent.bytes[0] & 0x80, 0x80);
                let want = [0, 0, 0, 0, 2, 8, 9, 3, 1, 2, 3, 0, 0, 0, 1];
                assert_eq!(sent.bytes[1..], want);
            }
        }
    }
}

#[test]
fn version() {
    wire::run(Version, Some(stream::Side::Client));
}

struct Reset;
impl wire::Play for Reset {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        for (count, size) in [(1, 42), (1, 43), (20, 1200)] {
            for i in 0..count {
                use crate::common::rfc::SHORT;
                let mut bytes = vec![0x40; size];
                bytes[1..SHORT].copy_from_slice(rfc::Cid::of(0, i).as_ref());
                net.come(stream::Side::Server, rig::address(9), &bytes);
            }
            net.pass();
            let sent = net.sent();
            let want = if size > 42 { count.min(8) } else { 0 };
            assert_eq!(sent.len() as u64, want);
            for (i, sent) in sent.iter().enumerate() {
                use crate::common::cipher;
                let id = rfc::Cid::of(0, i as u64);
                assert_eq!(sent.bytes.len(), 42);
                assert_eq!(sent.bytes[0] & 0xc0, 0x40);
                assert_eq!(sent.bytes[26..], cipher::reset(b"private key", "host", &id));
            }
        }
    }
}

#[test]
fn reset() {
    wire::run(Reset, Some(stream::Side::Client));
}

struct Lane;
impl wire::Play for Lane {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut dice = wire::dice(7);
        let mut bytes = [0x40; 100];
        for _ in 0..64 {
            let word = dice.roll(1 << 32) as u32;
            let mine = word % 4 == 1;
            bytes[1..5].copy_from_slice(&word.to_be_bytes());
            bytes[5..13].copy_from_slice(&(dice.roll(1 << 53) as u64).to_be_bytes());
            net.come(stream::Side::Server, rig::address(9), &bytes);
            net.pass();
            let sent = net.sent();
            assert_eq!(sent.len(), usize::from(mine));
            assert!(
                sent.iter()
                    .all(|p| p.bytes.len() == 42 && p.bytes[0] & 0xc0 == 0x40)
            );
        }
    }
}

#[test]
fn worker() {
    use dope_quic::endpoint::Worker;
    let lane = Worker::new(1, 4).expect("worker");
    wire::worker(Lane, Some(stream::Side::Client), lane);
}

fn flight(peer: &mut far::Far, net: &mut wire::Wire<'_, '_, '_>) {
    net.pass();
    for sent in net.sent() {
        assert_eq!(sent.to, peer.from);
        assert_ne!(sent.bytes.len(), 42);
        peer.open(&sent, net);
    }
    assert!(peer.ready.is_some());
}

pub(crate) fn crowd(net: &mut wire::Wire<'_, '_, '_>) {
    for n in 0..64 {
        let mut peer = far::guest(far::params(), n);
        peer.shake(net);
        flight(&mut peer, net);
    }
}

pub(crate) fn proof(peer: &mut far::Far, net: &mut wire::Wire<'_, '_, '_>) -> (usize, Vec<u8>) {
    use crate::common::far::asked;
    for page in &peer.end.hello(net.now) {
        peer.give(net, page);
    }
    let result = asked(peer, net);
    assert_eq!(net.drive.work.host.opened, [0, 0]);
    result
}

fn spoil(
    peer: &mut far::Far,
    net: &mut wire::Wire<'_, '_, '_>,
    size: usize,
    extra: &[u8],
) -> Vec<wire::Sent> {
    use crate::common::{
        cipher::{self, TAG, first, seal},
        rfc::{Head, Level},
    };
    use dope_tls::rustls::Side;
    let keys = first(&peer.end.to, Side::Client).local;
    let keys = (&*keys.header, &*keys.packet);
    let [_, page] = peer.end.hello(net.now);
    let Head::Long { body, .. } = Head::read(&page) else {
        panic!("an Initial")
    };
    let mut frames = cipher::open(keys, &page, body.start, 0)
        .expect("open")
        .frames;
    let end = size - body.start - 4 - TAG;
    let tail = &mut frames[end - extra.len()..];
    assert!(tail.iter().all(|&byte| byte == 0));
    tail[..extra.len()].copy_from_slice(extra);
    let (level, ids) = (Level::Initial, (&peer.end.to, &peer.end.own));
    let head = Head::long(level, ids, &[], size - body.start);
    let page = seal(keys, head, (2, 4), &frames[..end]);
    peer.give(net, &page);
    net.pass();
    net.sent()
}

struct Retry;
impl wire::Play for Retry {
    const MEMORY: usize = 4 << 20;

    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        crowd(net);
        let mut peer = far::guest(far::params(), 64);
        let (count, token) = proof(&mut peer, net);
        peer.end.retry(peer.end.to, &token);
        peer.meet::<10>(net);
        peer.heard.clear();
        assert!(peer.ready.is_some());
        assert_eq!(count, 2);
    }
}

#[test]
fn retry() {
    wire::run(Retry, Some(stream::Side::Client));
}

struct Token;
impl wire::Play for Token {
    const MEMORY: usize = 4 << 20;

    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        crowd(net);
        for n in 64..67 {
            let mut peer = far::guest(far::params(), n);
            let (_, mut token) = proof(&mut peer, net);
            match n {
                64 => peer.from = rig::address(7),
                65 => token[13] ^= 1,
                _ => net.after(16_000),
            }
            peer.end.retry(peer.end.to, &token);
            proof(&mut peer, net);
        }
    }
}

#[test]
fn token() {
    wire::run(Token, Some(stream::Side::Client));
}

struct Budget;
impl wire::Play for Budget {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use dope::timer::Span;
        let late = net.now.after(Span::ms(600_000));
        let mut left = 3 * 2 * 1200usize;
        far::guest(far::params(), 0).shake(net);
        for _ in 0..64 {
            net.pass();
            assert!(net.drive.work.host.closed.is_empty());
            for sent in net.sent() {
                left = left.checked_sub(sent.bytes.len()).expect("budget");
            }
            if left < 1200 && net.rest.get() > 0 {
                assert_eq!(net.rest, late.rest(net.now));
                net.after(net.rest.get());
                net.pass();
                assert_eq!(net.drive.work.host.closed, ["Server Late"]);
                assert!(net.sent().is_empty());
                return;
            }
            net.after(net.rest.get());
        }
        panic!("no rest")
    }
}

#[test]
fn budget() {
    wire::run(Budget, Some(stream::Side::Client));
}

struct Open;
impl wire::Play for Open {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::echo::answer;
        let mut peer = far::guest(far::params(), 0);
        peer.meet::<10>(net);
        peer.heard.clear();
        peer.send(net, &[far::part(0, 0, b"L64", true)]);
        let want = answer(b"L64");
        let mut at = 0;
        while at < want.len() {
            use crate::common::far::reply;
            assert!(!peer.heard.is_empty(), "stalled at {at}");
            at = reply(&peer, None, &want, at, true);
            peer.heard.clear();
            peer.ack(net);
        }
    }
}

#[test]
fn open() {
    wire::run(Open, Some(stream::Side::Client));
}

struct Newest;
impl wire::Play for Newest {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let [mut first, mut last] = [far::guest(far::params(), 0), far::guest(far::params(), 1)];
        first.shake(net);
        last.shake(net);
        net.pass();
        for sent in net.sent() {
            let peer = if sent.to == first.from {
                &mut first
            } else {
                &mut last
            };
            peer.open(&sent, net);
        }
        assert!(!first.end.is_ready() && first.ready.is_none() && last.ready.is_some());
        flight(&mut first, net);
    }
}

#[test]
fn newest() {
    wire::run(Newest, Some(stream::Side::Client));
}

struct Split;
impl wire::Play for Split {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::guest(far::params(), 0);
        let [first, last] = peer.end.hello(net.now);
        peer.give(net, &last);
        peer.pass(net);
        assert!(peer.ready.is_none());
        net.after(10_000);
        peer.give(net, &first);
        flight(&mut peer, net);
        peer.meet::<10>(net);
        peer.heard.clear();
    }
}

#[test]
fn split() {
    wire::run(Split, Some(stream::Side::Client));
}

struct Twice;
impl wire::Play for Twice {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::guest(far::params(), 0);
        for _ in 0..10 {
            while let Some(page) = peer.end.page(net.now) {
                peer.give(net, &page);
                peer.give(net, &page);
            }
            flight(&mut peer, net);
        }
        peer.heard.clear();
        let frame = far::part(0, 0, b"twice", true);
        let page = peer.seal(slice::from_ref(&frame));
        for _ in 0..5 {
            peer.give(net, &page);
            flight(&mut peer, net);
        }
        assert_eq!(peer.heard.len(), 1);
        assert!(far::frames(&peer).any(|f| f == frame));
        assert_eq!(net.drive.work.host.opened, [0, 1]);
        assert!(net.drive.work.host.closed.is_empty());
    }
}

#[test]
fn twice() {
    wire::run(Twice, Some(stream::Side::Client));
}

fn close(app: bool, code: u8) -> rfc::Frame<'static> {
    rfc::Frame::Close {
        app,
        code: code.into(),
        reason: &[],
    }
}

struct Peer;
impl wire::Play for Peer {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::guest(far::params(), 0);
        peer.meet::<10>(net);
        peer.heard.clear();
        let late = far::part(0, 0, b"already closed", true);
        for frame in [close(true, 7), late, close(true, 8)] {
            let page = peer.seal(&[frame]);
            peer.give(net, &page);
            net.pass();
            net.after(1);
        }
        net.after(10_000);
        net.pass();
        assert!(net.sent().is_empty());
        let why = "Server Peer { app: true, code: Varint(7), reason: [] }";
        assert_eq!(net.drive.work.host.closed, [why]);
    }
}

#[test]
fn peer() {
    wire::run(Peer, Some(stream::Side::Client));
}

const ACK: &[u8] = &[2, 63, 0, 0, 0];

struct Told;
impl wire::Play for Told {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::guest(far::params(), 0);
        peer.meet::<10>(net);
        peer.heard.clear();
        let page = peer.seal(&[rfc::Frame::Raw(ACK), far::part(0, 0, b"still there?", true)]);
        for n in 0u32..=9 {
            peer.give(net, &page);
            flight(&mut peer, net);
            assert_eq!(peer.heard.len(), usize::from(n == 0 || n.is_power_of_two()));
            if let Some(reply) = peer.heard.pop() {
                assert!(reply.frames().contains(&close(false, 10)));
            }
        }
        net.after(10_000);
        net.pass();
        peer.give(net, &page);
        net.pass();
        let [reset]: [_; 1] = net.sent().try_into().expect("one reset");
        assert_eq!(reset.bytes.len(), 42);
        let token = peer.ready.expect("peer").0.ids.reset.expect("token");
        assert_eq!(reset.bytes[26..], token);
    }
}

#[test]
fn told() {
    wire::run(Told, Some(stream::Side::Client));
}

struct Early;
impl wire::Play for Early {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::end::Got;
        let mut peer = far::guest(far::params(), 0);
        let sent = spoil(&mut peer, net, 1200, ACK);
        let [reply]: [_; 1] = sent.try_into().expect("one reply");
        let (got, rest) = peer.end.read(&reply.bytes, net.now);
        let (app, code, reason) = (false, 10, Vec::new());
        assert_eq!(
            (got, rest),
            (vec![Got::Close { app, code, reason }], &[][..])
        );
    }
}

#[test]
fn early() {
    wire::run(Early, Some(stream::Side::Client));
}

/// a newcomer comes in; each hears what is sent to him
fn joins(net: &mut wire::Wire<'_, '_, '_>, all: &mut Vec<far::Far>) {
    let mut peer = far::guest(far::params(), all.len() as u64);
    let [_, before] = net.drive.work.host.opened;
    for _ in 0..3 {
        peer.shake(net);
        net.pass();
        for sent in net.sent() {
            let known = all.iter_mut().find(|other| other.from == sent.to);
            known.unwrap_or(&mut peer).open(&sent, net);
        }
    }
    assert_eq!(net.drive.work.host.opened, [0, before + 1]);
    peer.ack(net);
    all.push(peer);
}

/// a full house: who has rested longest goes for a newcomer; if nobody rests, one of the last eighth that came in
struct Full;
impl wire::Play for Full {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut all: Vec<_> = (0..100).map(|n| far::dial(net, n)).collect();
        joins(net, &mut all);
        assert_eq!(net.drive.work.host.closed, ["Server Spare"]);
        for peer in &mut all[1..] {
            peer.send(net, &[far::part(0, 0, b"fu", false)]);
            peer.ack(net);
        }
        joins(net, &mut all);
        assert_eq!(net.drive.work.host.closed, ["Server Spare"; 2]);
        for peer in &mut all[1..88] {
            use crate::common::far::heard;
            peer.heard.clear();
            peer.send(net, &[far::part(0, 2, b"ll", true)]);
            peer.ack(net);
            assert!(heard(peer) >= 2, "a settled guest stays");
        }
    }
}

#[test]
fn full() {
    wire::run(Full, Some(stream::Side::Client));
}

/// whoever is sent away gives his row at once, also when a page of his would run on; who rests hears that he has to go
struct Alone;
impl wire::Play for Alone {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::id;
        use dope_quic::stream::Dir;
        net.drive.work.host.mode.stays = true;
        let mut all: Vec<_> = (0..100).map(|n| far::dial(net, n)).collect();
        // a stream of control, as HTTP/3 has them open for good: he rests all the same
        let control = rfc::Frame::Stream {
            id: id(stream::Side::Client, Dir::Uni, 0),
            offset: 0u8.into(),
            bytes: b"c",
            fin: false,
        };
        all[0].send(net, &[control]);
        for peer in &mut all[1..] {
            peer.send(net, &[far::part(0, 0, b"oddW", false)]);
            peer.ack(net);
        }
        joins(net, &mut all);
        let says = rfc::Frame::Close {
            app: true,
            code: 0u8.into(),
            reason: &[],
        };
        assert!(far::frames(&all[0]).any(|frame| frame == says));
        for _ in 0..4 {
            joins(net, &mut all);
        }
        assert_eq!(net.drive.work.host.closed, ["Server Spare"; 5]);
    }
}

#[test]
fn alone() {
    wire::run(Alone, Some(stream::Side::Client));
}

struct Small;
impl wire::Play for Small {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let sent = spoil(&mut far::guest(far::params(), 0), net, 1199, &[]);
        assert!(sent.is_empty());
        let mut peer = far::guest(far::params(), 1);
        peer.end.retry(rfc::Cid::new(&[7; 7]), &[]);
        peer.shake(net);
        net.pass();
        assert!(net.sent().is_empty());
    }
}

#[test]
fn small() {
    wire::run(Small, Some(stream::Side::Client));
}
