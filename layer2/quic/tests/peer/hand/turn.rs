use crate::common::{cipher, far, rfc, wire};
use dope_quic::stream;
use std::slice;

/// three probe timeouts at a round trip of 1 us: 1 ms minimum and 25 ms ACK delay
const PAST: u64 = 79;

fn keys(peer: &mut far::Far) -> &mut cipher::Cipher {
    &mut peer.ready.as_mut().expect("keys").1
}

/// whether this packet is acknowledged
fn is_heard(
    net: &mut wire::Wire<'_, '_, '_>,
    peer: &mut far::Far,
    page: &[u8],
    number: u64,
) -> bool {
    peer.heard.clear();
    peer.give(net, page);
    peer.pass(net);
    net.after(25);
    peer.pass(net);
    far::frames(peer).any(|frame| match frame {
        rfc::Frame::Ack(ack) => ack.runs.iter().any(|run| run.contains(&number)),
        _ => false,
    })
}

fn close(net: &wire::Wire<'_, '_, '_>, peer: &far::Far, code: u8, name: &str) {
    let (app, code, reason) = (false, code.into(), &[][..]);
    let close = rfc::Frame::Close { app, code, reason };
    assert!(far::frames(peer).any(|f| f == close), "{:?}", peer.heard);
    let why = format!("Server Broken(Wire({name}, 0))");
    assert_eq!(net.drive.work.host.closed, [why]);
}

struct Both;
impl wire::Play for Both {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        for number in 0..100 {
            let size = 1 + number * 1399 / 99;
            let mut bytes = vec![0; size];
            bytes[0] = 1;
            let page = peer.raw(&bytes);
            assert_eq!(page.len(), 13 + 4 + size + 16);
            peer.give(net, &page);
            peer.pass(net);
            let ask = vec![number as u8; size.min(1380)];
            let ask = far::part(number as u64, 0, &ask, true);
            peer.heard.clear();
            peer.send(net, slice::from_ref(&ask));
            assert!(far::frames(&peer).any(|f| f == ask), "{size}");
            peer.ack(net);
        }
        net.after(25);
        peer.pass(net);
        let acks = far::frames(&peer).filter_map(|frame| match frame {
            rfc::Frame::Ack(ack) => Some(ack),
            _ => None,
        });
        let last = acks.last().expect("an ACK");
        assert!((peer.next - 2..peer.next).contains(&last.top()));
        assert_eq!(last.runs.len(), 1, "none was refused");
    }
}

#[test]
fn both() {
    wire::run(Both, Some(stream::Side::Client));
}

struct Forged;
impl wire::Play for Forged {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        let ask = far::part(0, 0, b"x", true);
        let page = peer.seal(slice::from_ref(&ask));
        for at in 0..page.len() {
            let mut bad = page.clone();
            bad[at] ^= 1;
            peer.give(net, &bad);
            if at != 0 {
                peer.give(net, &page[..at]);
            }
            peer.pass(net);
        }
        net.after(25);
        peer.pass(net);
        assert!(peer.heard.is_empty(), "{:?}", peer.heard);
        assert_eq!(net.drive.work.host.closed, [""; 0]);
        peer.give(net, &page);
        peer.pass(net);
        assert!(far::frames(&peer).any(|f| f == ask));
    }
}

#[test]
fn forged() {
    wire::run(Forged, Some(stream::Side::Client));
}

/// a set reserved bit, or no frames
struct Bits(u8, &'static [u8]);
impl wire::Play for Bits {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        let page = peer.bent(self.0, (peer.next, 4), self.1);
        peer.give(net, &page);
        peer.pass(net);
        close(net, &peer, 0xa, "Protocol");
    }
}

#[test]
fn bits() {
    for (bits, frames) in [(8, &[1][..]), (16, &[1]), (0, &[])] {
        wire::run(Bits(bits, frames), Some(stream::Side::Client));
    }
}

/// our key may seal 200 packets and is updated after 100
struct Ours;
impl wire::Play for Ours {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        let mut index = 0;
        let mut turned = 0;
        while peer.seen.next() < 210 {
            let next = peer.seen.next();
            let late = [(); 2].map(|()| (peer.next, peer.raw(&[1])));
            peer.heard.clear();
            peer.send(net, &[far::part(index, 0, b"a", true)]);
            index += 1;
            let [packet] = &peer.heard[..] else {
                panic!("one answer: {:?}", peer.heard)
            };
            assert_eq!(packet.number, next);
            let phase = [0, 4, 0][next as usize / 100];
            assert_eq!(packet.first & 4, phase, "packet {next}");
            if next == 100 * (turned + 1) {
                turned += 1;
                let [(one, first), (two, second)] = late;
                let page = peer.raw(&[1]);
                peer.give(net, &page);
                assert!(is_heard(net, &mut peer, &first, one), "under the older key");
                net.after(PAST);
                peer.pass(net);
                assert!(!is_heard(net, &mut peer, &second, two), "too late");
            }
            peer.ack(net);
        }
        assert_eq!(turned, 2);
        assert_eq!(net.drive.work.host.closed, [""; 0]);
    }
}

#[test]
fn ours() {
    wire::keys(Ours, [200, u64::MAX], Some(stream::Side::Client));
}

struct Theirs;
impl wire::Play for Theirs {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        for turn in 0..4 {
            keys(&mut peer).turn();
            let (number, page) = (peer.next, peer.raw(&[1]));
            let mut bad = page.clone();
            bad[17] ^= 1;
            assert!(
                !is_heard(net, &mut peer, &bad, number),
                "a bent one turns nothing"
            );
            if turn != 0 {
                assert!(
                    !is_heard(net, &mut peer, &page, number),
                    "too soon behind the last"
                );
                net.after(PAST);
                peer.pass(net);
            }
            assert!(is_heard(net, &mut peer, &page, number), "turn {turn}");
            let phase = keys(&mut peer).phase;
            assert_eq!(phase, if turn % 2 == 0 { 4 } else { 0 });
            assert!(peer.heard.iter().all(|packet| packet.first & 4 == phase));
        }
        assert_eq!(net.drive.work.host.closed, [""; 0]);
    }
}

#[test]
fn theirs() {
    wire::run(Theirs, Some(stream::Side::Client));
}

/// a packet of ours is lost and acknowledged as missing only after key updates
struct Again {
    turns: usize,
    rest: u64,
}

impl wire::Play for Again {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::{echo::answer, parts::Parts};
        let mut peer = far::dial(net, 0);
        let ask = peer.seal(&[far::part(0, 0, b"L8", true)]);
        peer.give(net, &ask);
        net.pass();
        let flight = net.sent();
        assert!(flight.len() > 5);
        for (at, sent) in flight.iter().enumerate() {
            if at != 1 {
                peer.open(sent, net);
            }
        }
        for _ in 0..self.turns {
            net.after(self.rest);
            keys(&mut peer).turn();
            let page = peer.raw(&[1]);
            peer.give(net, &page);
            peer.pass(net);
        }
        for _ in 0..3 {
            peer.ack(net);
            net.after(2);
        }
        let mut got = Parts::default();
        for frame in far::frames(&peer) {
            if let rfc::Frame::Stream {
                offset, bytes, fin, ..
            } = frame
            {
                got.hear(offset.get(), bytes, fin);
            }
        }
        assert!(got.is_whole() && got.front() == answer(b"L8"));
        assert_eq!(net.drive.work.host.closed, [""; 0]);
    }
}

#[test]
fn again() {
    for (turns, rest) in [(0, 0), (1, 0), (1, 100), (2, 100), (3, 100)] {
        wire::run(Again { turns, rest }, Some(stream::Side::Client));
    }
}

struct Order;
impl wire::Play for Order {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        let next = peer.next;
        let page = peer.bent(0, (next + 1, 4), &[1]);
        peer.give(net, &page);
        peer.pass(net);
        keys(&mut peer).turn();
        let page = peer.bent(0, (next, 4), &[1]);
        peer.give(net, &page);
        peer.pass(net);
        close(net, &peer, 0xe, "Keys");
    }
}

#[test]
fn order() {
    wire::run(Order, Some(stream::Side::Client));
}

/// without ACKs there is no key update, and sending stops after 200 packets
struct Seals;
impl wire::Play for Seals {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::{guest, params};
        let mut peer = guest(params(), 0);
        peer.meet::<3>(net);
        for _ in 0..500 {
            if !net.drive.work.host.closed.is_empty() {
                break;
            }
            for _ in 0..2 {
                let page = peer.raw(&[1]);
                peer.give(net, &page);
            }
            peer.pass(net);
        }
        assert_eq!(net.drive.work.host.closed, ["Server Broken(Wire(Aead, 0))"]);
        assert_eq!(peer.seen.next(), 200);
        assert!(peer.heard.iter().all(|packet| packet.first & 4 == 0));
    }
}

/// the second packet that fails to open exceeds the limit
struct Opens;
impl wire::Play for Opens {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        let (number, mut bad) = (peer.next, peer.raw(&[1]));
        bad[17] ^= 1;
        assert!(!is_heard(net, &mut peer, &bad, number));
        assert_eq!(net.drive.work.host.closed, [""; 0]);
        peer.give(net, &bad);
        peer.pass(net);
        close(net, &peer, 0xf, "Aead");
    }
}

#[test]
fn limit() {
    let side = Some(stream::Side::Client);
    wire::keys(Seals, [200, u64::MAX], side);
    wire::keys(Opens, [u64::MAX, 2], side);
}
