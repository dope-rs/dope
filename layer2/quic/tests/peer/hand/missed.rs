use crate::common::{far, rfc, tls, wire};
use dope_quic::stream;

/// a guest at an address of its own, whose hello is one datagram
fn guest(alpn: &[u8], last: u8) -> far::Far {
    use crate::hand::shake::with;
    use std::net::SocketAddr;
    let mut config = tls::short(true);
    config.alpn_protocols = vec![alpn.to_vec()];
    let mut peer = with(config, last.into());
    peer.from = (&SocketAddr::from(([192, 0, 2, last], 4433))).into();
    peer
}

/// what our server sends when a guest has said this
fn answers(net: &mut impl wire::Line, peer: &far::Far, page: &[u8]) -> Vec<wire::Sent> {
    peer.give(net, page);
    net.pass();
    net.sent()
}

/// what keeps a guest out
enum Out {
    /// it speaks another protocol
    Alpn,
    /// it ends with this code
    Code(u16),
    /// it says nothing behind its hello
    Silent,
    /// its first bytes of TLS lie beyond every window
    Beyond,
}

impl Out {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>, last: u8) {
        use crate::common::far::initial;
        let alpn = if let Self::Alpn = self {
            b"other"
        } else {
            tls::ALPN
        };
        let mut peer = guest(alpn, last);
        let (offset, bytes) = (65_536u32.into(), &[0][..]);
        let page = match self {
            Self::Beyond => initial(&peer, 0, &[rfc::Frame::Crypto { offset, bytes }]),
            _ => peer.end.page(net.now).expect("a hello"),
        };
        for sent in answers(net, &peer, &page) {
            peer.open(&sent, net);
        }
        match self {
            Self::Alpn | Self::Beyond => {}
            Self::Code(code) => {
                let close = peer.end.close(code);
                answers(net, &peer, &close);
            }
            Self::Silent => {
                for wait in [599_000, 1_001] {
                    assert_eq!(dope_test::Told::said(), [""; 0], "its time is not over");
                    net.after(wait);
                    net.pass();
                }
            }
        }
    }
}

/// who does not get in, and what the log says of him; who goes of his own will has not failed
struct Why;
impl wire::Play for Why {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::serves;
        let all = [
            (Out::Alpn, "no application protocol in common"),
            (
                Out::Code(0x130),
                "the peer does not trust who signed our certificate",
            ),
            (
                Out::Code(0x12d),
                "the peer says that our certificate has expired",
            ),
            (Out::Silent, "its handshake did not end in time"),
            (Out::Beyond, "the peer has broken the rules of QUIC"),
            (
                Out::Code(0xa),
                "the peer says that we have broken the rules of QUIC",
            ),
            (Out::Code(0), ""),
            (Out::Code(0xc), ""),
        ];
        for (at, (out, why)) in all.into_iter().enumerate() {
            out.play(net, at as u8);
            let mut said = vec![format!(
                "warn QUIC: a guest did not get in, from 192.0.2.{at}: {why}"
            )];
            said.retain(|_| !why.is_empty());
            assert_eq!(dope_test::Told::said(), said);
            assert_eq!(net.drive.work.host.closed.len(), at + 1);
            net.after(60_001);
        }
        assert_eq!(net.drive.work.host.opened, [0, 0]);
        serves(net, 1);
        assert_eq!(dope_test::Told::said(), [""; 0], "who got in is not told");
    }
}

#[test]
fn why() {
    wire::run(Why, Some(stream::Side::Client));
}

/// all that a guest without a place hears of us, read with his own keys: it is over, from nobody
fn refused(peer: &far::Far, sent: &wire::Sent) {
    use crate::common::{
        cipher::{first, open},
        rfc::{Cid, Head, Level},
    };
    use dope_tls::rustls::Side;
    let Head::Long {
        level,
        to,
        from,
        token,
        body,
    } = Head::read(&sent.bytes)
    else {
        panic!("an Initial")
    };
    assert_eq!((sent.to, level), (peer.from, Level::Initial));
    assert_eq!((to, from), (peer.end.own, Cid::default()));
    assert_eq!((token.len(), body.end), (0, sent.bytes.len()));
    let keys = first(&peer.end.to, Side::Client).remote;
    let keys = (&*keys.header, &*keys.packet);
    let open = open(keys, &sent.bytes, body.start, 0).expect("his keys");
    let (app, code, reason) = (false, 2u8.into(), &[][..]);
    let close = rfc::Frame::Close { app, code, reason };
    assert_eq!(
        (open.number, rfc::Frame::all(&open.frames)),
        (0, vec![close])
    );
}

/// all places are held: each knock is refused at once, and nothing is kept of who knocks
struct Full;
impl wire::Broad for Full {
    fn play(self, net: &mut wire::Wide<'_, '_, '_>) {
        use crate::common::far::dial;
        let mut all: Vec<_> = (0..100).map(|n| dial(net, n)).collect();
        assert_eq!(dope_test::Told::said(), [""; 0]);
        let mut guests = [107, 108, 109, 110].map(|last| guest(tls::ALPN, last));
        let hellos = guests
            .each_mut()
            .map(|peer| peer.end.page(net.now).expect("a hello"));
        let knock = |net: &mut wire::Wide<'_, '_, '_>, at: usize| {
            let [sent]: [_; 1] = answers(net, &guests[at], &hellos[at])
                .try_into()
                .expect("one word");
            refused(&guests[at], &sent);
        };
        for wait in [0, 1_000, 2_000, 4_000] {
            net.after(wait);
            (0..3).for_each(|at| knock(net, at));
        }
        let said =
            "warn QUIC: a guest did not get in, from 192.0.2.107: all 100 connections are taken";
        assert_eq!(
            dope_test::Told::said(),
            [said],
            "one guest however often he knocks"
        );
        net.after(60_000);
        knock(net, 3);
        let said = "warn QUIC: 3 more guests did not get in, the last from 192.0.2.110: all 100 connections are taken";
        assert_eq!(dope_test::Told::said(), [said]);

        // of a crowd 64 hear it at once, then ten in a ms: who stands goes before strangers
        net.after(1_000);
        for (first, want) in [(0, 64), (100, 10)] {
            let mut count = 0;
            for half in [first..first + 40, first + 40..first + 80] {
                for last in half {
                    let mut peer = guest(tls::ALPN, last);
                    let hello = peer.end.page(net.now).expect("a hello");
                    peer.from = guests[0].from;
                    peer.give(net, &hello);
                }
                net.pass();
                count += net.sent().len();
            }
            assert_eq!(count, want);
            // a reset costs no more than what it answers, and is not bound
            let [reset]: [_; 1] = answers(net, &guests[0], &[0x40; 43])
                .try_into()
                .expect("a reset");
            assert_eq!(reset.bytes.len(), 42);
            net.after(1);
        }

        // one goes, and who was refused comes in with the same hello
        let (app, code, reason) = (true, 0u8.into(), &[][..]);
        all[0].send(net, &[rfc::Frame::Close { app, code, reason }]);
        net.after(10_000);
        net.pass();
        guests[0].give(net, &hellos[0]);
        guests[0].meet::<3>(net);
        assert_eq!(net.drive.work.host.closed.len(), 1);
    }
}

#[test]
fn full() {
    use crate::common::wire::broad;
    broad(Full, Some(stream::Side::Client));
}

/// what a guest hears who has lost his place: the same, in a packet of each level that he may read by now
fn ousted(peer: &mut far::Far, sent: &wire::Sent, net: &impl wire::Line) {
    use crate::common::end::Got;
    let (app, code, reason) = (false, 2, Vec::new());
    let over = Got::Close { app, code, reason };
    assert_eq!(sent.to, peer.from);
    let heard = peer.end.read(&sent.bytes, net.now());
    assert_eq!(heard, (vec![over; 2], &[][..]));
}

/// bytes for one handshake: who has shown his address takes the place of the one before him, nobody else does
struct Short;
impl wire::Play for Short {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        net.drive.drain(24 << 10);
        let mut before = guest(tls::ALPN, 0);
        let hello = before.end.page(net.now).expect("a hello");
        for sent in answers(net, &before, &hello) {
            before.open(&sent, net);
        }
        let mut told = 0;
        for last in 1..=70 {
            let mut peer = guest(tls::ALPN, last);
            for is_shown in [false, true] {
                let hello = peer.end.page(net.now).expect("a hello");
                for sent in answers(net, &peer, &hello) {
                    if sent.to == peer.from {
                        peer.open(&sent, net);
                    } else {
                        ousted(&mut before, &sent, net);
                        told += 1;
                    }
                }
                let gone = u32::from(last) - u32::from(!is_shown);
                assert_eq!(net.drive.work.host.closed.len(), gone as usize);
            }
            assert!(peer.ready.is_some());
            before = peer;
        }
        assert_eq!(told, 64, "refusals at once, of either kind");
        let said =
            "warn QUIC: a guest did not get in, from 192.0.2.0: it had to make room for others";
        assert_eq!(dope_test::Told::said(), [said]);
        before.meet::<1>(net);
        let (app, code, reason) = (true, 0u8.into(), &[][..]);
        before.send(net, &[rfc::Frame::Close { app, code, reason }]);

        // bytes for none, and nobody who could go: he is refused himself, once he has shown his address
        net.after(60_001);
        net.drive.drain(12 << 10);
        let mut peer = guest(tls::ALPN, 107);
        for is_shown in [false, true] {
            let hello = peer.end.page(net.now).expect("a hello");
            let [sent]: [_; 1] = answers(net, &peer, &hello).try_into().expect("one word");
            if is_shown {
                refused(&peer, &sent);
            } else {
                peer.open(&sent, net);
            }
        }
        let said = "warn QUIC: 70 more guests did not get in, the last from 192.0.2.107: the worker has no memory for it";
        assert_eq!(dope_test::Told::said(), [said]);
    }
}

#[test]
fn short() {
    wire::run(Short, Some(stream::Side::Client));
}

/// first packets that nobody can open take the hands of the door, and give them back when their time is over
struct Garbage;
impl wire::Play for Garbage {
    /// more than all hands of the door take
    const MEMORY: usize = 8 << 20;

    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        // whether the door asks this guest to come again
        let is_asked = |net: &mut wire::Wire<'_, '_, '_>, last, bit| {
            let mut peer = guest(tls::ALPN, last);
            let mut hello = peer.end.page(net.now).expect("a hello");
            *hello.last_mut().expect("a tag") ^= bit;
            let sent = answers(net, &peer, &hello);
            sent.iter().any(|sent| sent.bytes[0] & 0xf0 == 0xf0)
        };
        let rows = (0..100).position(|last| is_asked(net, last, 1));
        let rows = rows.expect("no hand is free");
        assert!(is_asked(net, 100, 0), "nor for a right guest");
        assert_eq!(dope_test::Told::said(), [""; 0]);
        net.after(600_001);
        net.pass();
        assert_eq!(net.drive.work.host.closed.len(), rows);
        let said =
            "warn QUIC: a guest did not get in, from 192.0.2.0: its handshake did not end in time";
        assert_eq!(dope_test::Told::said(), [said]);
        assert!(!is_asked(net, 101, 0), "the hands are free again");
    }
}

#[test]
fn garbage() {
    wire::run(Garbage, Some(stream::Side::Client));
}
