use crate::common::{far, rfc, tls, wire};
use dope_quic::stream;

/// a guest at an address of its own, whose hello is one datagram
fn guest(alpn: &[u8], last: u8) -> far::Far {
    use crate::hand::shake::with;
    let mut config = tls::short(true);
    config.alpn_protocols = vec![alpn.to_vec()];
    let mut peer = with(config, last.into());
    peer.from = (&std::net::SocketAddr::from(([192, 0, 2, last], 4433))).into();
    peer
}

fn hello(net: &mut impl wire::Line, peer: &mut far::Far) {
    let hello = peer.end.page(net.now()).expect("a hello");
    peer.give(net, &hello);
    net.pass();
    for sent in net.sent() {
        peer.open(&sent, net);
    }
}

/// a guest who gives its handshake up with this code
fn leaves(net: &mut wire::Wire<'_, '_, '_>, last: u8, code: u16) {
    let mut peer = guest(tls::ALPN, last);
    hello(net, &mut peer);
    let close = peer.end.close(code);
    peer.give(net, &close);
    net.pass();
    net.sent();
}

fn other(net: &mut wire::Wire<'_, '_, '_>, last: u8) {
    let mut peer = guest(b"other", last);
    let hello = peer.end.page(net.now).expect("a hello");
    peer.give(net, &hello);
    net.pass();
    net.sent();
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

struct Alone(Out, &'static [&'static str]);
impl wire::Play for Alone {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        assert_eq!(dope_test::Told::said(), [""; 0]);
        match self.0 {
            Out::Alpn => other(net, 7),
            Out::Code(code) => leaves(net, 7, code),
            Out::Beyond => {
                let peer = guest(tls::ALPN, 7);
                let (offset, bytes) = (65_536u32.into(), &[0][..]);
                peer.give(
                    net,
                    &far::initial(&peer, 0, &[rfc::Frame::Crypto { offset, bytes }]),
                );
                net.pass();
                net.sent();
            }
            Out::Silent => {
                hello(net, &mut guest(tls::ALPN, 7));
                net.after(599_000);
                net.pass();
                assert_eq!(dope_test::Told::said(), [""; 0], "its time is not over");
                net.after(1_001);
                net.pass();
            }
        }
        assert_eq!(net.drive.work.host.closed.len(), 1);
        assert_eq!(net.drive.work.host.opened, [0, 0]);
        assert_eq!(dope_test::Told::said(), self.1);
        far::serves(net, 1);
        assert_eq!(dope_test::Told::said(), [""; 0], "who got in is not told");
    }
}

fn alone(out: Out, said: &'static [&'static str]) {
    wire::run(Alone(out, said), Some(stream::Side::Client));
}

#[test]
fn alpn() {
    let said =
        &["warn QUIC: a guest did not get in, from 192.0.2.7: no application protocol in common"];
    alone(Out::Alpn, said);
}

#[test]
fn alert() {
    let said = &[
        "warn QUIC: a guest did not get in, from 192.0.2.7: the peer does not trust who signed our certificate",
    ];
    alone(Out::Code(0x130), said);
    let said = &[
        "warn QUIC: a guest did not get in, from 192.0.2.7: the peer says that our certificate has expired",
    ];
    alone(Out::Code(0x12d), said);
}

#[test]
fn silent() {
    let said =
        &["warn QUIC: a guest did not get in, from 192.0.2.7: its handshake did not end in time"];
    alone(Out::Silent, said);
}

#[test]
fn rules() {
    let said = &[
        "warn QUIC: a guest did not get in, from 192.0.2.7: the peer has broken the rules of QUIC",
    ];
    alone(Out::Beyond, said);
    let said = &[
        "warn QUIC: a guest did not get in, from 192.0.2.7: the peer says that we have broken the rules of QUIC",
    ];
    alone(Out::Code(0xa), said);
}

/// who goes of its own will has not failed
#[test]
fn will() {
    alone(Out::Code(0), &[]);
    alone(Out::Code(0xc), &[]);
}

/// one line at once, the next a minute later with all who failed since, and a reason before silence
struct Minute;
impl wire::Play for Minute {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        hello(net, &mut guest(tls::ALPN, 9));
        net.after(599_000);
        other(net, 1);
        assert_eq!(dope_test::Told::said().len(), 1);
        for last in 2..5 {
            leaves(net, last, 0x130);
        }
        net.after(1_001);
        net.pass();
        assert_eq!(net.drive.work.host.closed.len(), 5, "the silent one too");
        net.after(58_000);
        leaves(net, 5, 0x130);
        assert_eq!(dope_test::Told::said(), [""; 0], "within the minute");
        net.after(1_000);
        let mut peer = guest(tls::ALPN, 6);
        hello(net, &mut peer);
        net.after(600_001);
        net.pass();
        assert_eq!(
            dope_test::Told::said(),
            [
                "warn QUIC: 6 more guests did not get in, the last from 192.0.2.5: the peer does not trust who signed our certificate"
            ]
        );
    }
}

#[test]
fn minute() {
    wire::run(Minute, Some(stream::Side::Client));
}

/// what the log says of guests who knock four times each; none of them hears a byte
fn knocks(net: &mut wire::Wide<'_, '_, '_>, guests: &[u8]) -> Vec<String> {
    let guests = guests.iter().map(|&last| {
        let mut peer = guest(tls::ALPN, last);
        let hello = peer.end.page(net.now).expect("a hello");
        (peer, hello)
    });
    let guests: Vec<_> = guests.collect();
    for wait in [0, 1_000, 2_000, 4_000] {
        net.after(wait);
        for (peer, hello) in &guests {
            peer.give(net, hello);
        }
        net.pass();
        for sent in net.sent() {
            assert!(!guests.iter().any(|guest| guest.0.from == sent.to));
        }
    }
    dope_test::Told::said()
}

/// all places are held: who knocks is one guest however often it does
struct Full;
impl wire::Broad for Full {
    fn play(self, net: &mut wire::Wide<'_, '_, '_>) {
        use crate::common::far::dial;
        let mut all: Vec<_> = (0..100).map(|n| dial(net, n)).collect();
        assert_eq!(dope_test::Told::said(), [""; 0]);
        let first =
            "warn QUIC: a guest did not get in, from 192.0.2.107: all 100 connections are taken";
        assert_eq!(knocks(net, &[107, 108, 109]), [first]);
        net.after(60_000);
        let next = "warn QUIC: 3 more guests did not get in, the last from 192.0.2.110: all 100 connections are taken";
        assert_eq!(knocks(net, &[110]), [next]);

        // one goes, and there is a place again
        let (app, code, reason) = (true, 0u8.into(), &[][..]);
        all[0].send(net, &[rfc::Frame::Close { app, code, reason }]);
        net.after(10_000);
        net.pass();
        dial(net, 120);
        assert_eq!(dope_test::Told::said(), [""; 0]);
        assert_eq!(net.drive.work.host.closed.len(), 1);
    }
}

#[test]
fn full() {
    use crate::common::wire::broad;
    broad(Full, Some(stream::Side::Client));
}

/// a guest who has shown its address, and there are no bytes for its handshake
struct Short;
impl wire::Play for Short {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        net.drive.drain(12 << 10);
        let mut peer = guest(tls::ALPN, 7);
        hello(net, &mut peer);
        assert_eq!(
            dope_test::Told::said(),
            [""; 0],
            "it is asked to come again"
        );
        hello(net, &mut peer);
        let said =
            ["warn QUIC: a guest did not get in, from 192.0.2.7: the worker has no memory for it"];
        assert_eq!(dope_test::Told::said(), said);
        assert_eq!(net.drive.work.host.opened, [0, 0]);
    }
}

#[test]
fn short() {
    wire::run(Short, Some(stream::Side::Client));
}

/// a crowd of first packets with nobody behind them: some get a place, the others are asked to come again
struct Flood;
impl wire::Play for Flood {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut lines = Vec::new();
        for second in 0..130u8 {
            for one in 0..50u8 {
                let mut peer = guest(tls::ALPN, one);
                let number = u64::from(second) * 100 + u64::from(one);
                peer.end.to = (0x5566_0000_0000_0000 + number).into();
                peer.from = (&std::net::SocketAddr::from(([198, 51, second, one], 4433))).into();
                peer.give(net, &far::initial(&peer, 0, &[rfc::Frame::Ping]));
            }
            net.pass();
            net.sent();
            lines.extend(dope_test::Told::said());
            net.after(1_000);
        }
        let closed = &net.drive.work.host.closed;
        assert!(closed.len() > 100, "{} only", closed.len());
        assert_eq!(lines.len(), 3, "{lines:?}");
        let count = |line: &String| {
            let mut words = line.split(' ').skip(2);
            words.next().map_or(0, |word| word.parse().unwrap_or(1))
        };
        let told: usize = lines.iter().map(count).sum();
        assert!(
            (100..=closed.len()).contains(&told),
            "{told} of {}",
            closed.len()
        );
        far::serves(net, 1);
    }
}

#[test]
fn flood() {
    wire::run(Flood, Some(stream::Side::Client));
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
            peer.give(net, &hello);
            net.pass();
            net.sent().iter().any(|sent| sent.bytes[0] & 0xf0 == 0xf0)
        };
        let rows = (0..100).position(|last| is_asked(net, last, 1));
        let rows = rows.expect("no hand is free");
        assert!(is_asked(net, 100, 0), "nor for a right guest");
        assert_eq!(dope_test::Told::said(), [""; 0]);
        net.after(600_001);
        net.pass();
        assert_eq!(net.drive.work.host.closed.len(), rows);
        let said = [
            "warn QUIC: a guest did not get in, from 192.0.2.0: its handshake did not end in time",
        ];
        assert_eq!(dope_test::Told::said(), said);
        assert!(!is_asked(net, 101, 0), "the hands are free again");
    }
}

#[test]
fn garbage() {
    wire::run(Garbage, Some(stream::Side::Client));
}

/// a server that we do not trust is told to who dials, not to the log
struct Ours;
impl wire::Play for Ours {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::params;
        let mut peer = far::Far::serve(params(), net);
        peer.shake(net);
        net.pass();
        assert_eq!(net.drive.work.host.closed.len(), 1);
        assert_eq!(dope_test::Told::said(), [""; 0]);
    }
}

#[test]
fn ours() {
    use crate::common::wire::chain;
    chain(Ours, 1, false, Some(stream::Side::Server));
}
