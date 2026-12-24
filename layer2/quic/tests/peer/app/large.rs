use crate::common::{far, rfc, wire};
use dope_quic::stream;

fn params() -> rfc::Params {
    let mut said = far::params();
    said.data = 1 << 30;
    said.stream = [1 << 24; 3];
    said
}

fn start(net: &mut wire::Wire<'_, '_, '_>) -> far::Far {
    let mut peer = far::connect(net, params());
    peer.ack(net);
    peer.send(net, &[far::part(0, 0, b"L1024", true)]);
    peer
}

struct Refused;
impl wire::Play for Refused {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::echo::answer;
        net.drive.work.host.client.ask(b"L64");
        net.until(1000, 1);
        net.drive.work.host.client.ask(b"L256");
        let mut wide = 0;
        let mut narrow = false;
        for _ in 0..50 {
            net.after(1);
            net.pass();
            while let Some(batch) = net.refuse(stream::Side::Server) {
                let size = batch.packets.iter().map(|packet| packet.1.len()).max();
                if size > Some(1200) {
                    wide += 1;
                } else {
                    narrow = true;
                }
            }
            if narrow {
                break;
            }
            for sent in net.sent() {
                net.give(&sent);
            }
        }
        assert!(wide > 0 && narrow, "{wide}");
        for _ in 0..2000 {
            net.pass();
            for sent in net.sent() {
                assert!(sent.bytes.len() <= 1200 || sent.from == stream::Side::Client);
                net.give(&sent);
            }
            net.after(net.rest.get().min(50));
        }
        assert_eq!(net.drive.work.host.closed, [""; 0]);
        assert_eq!(net.drive.work.host.answers.len(), 2);
        assert!(net.drive.work.host.answers[1] == answer(b"L256"));
    }
}

#[test]
fn refused() {
    wire::run(Refused, None);
}

struct Busy;
impl wire::Play for Busy {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::Far::client(params(), 0);
        while peer.ready.is_none() {
            peer.shake(net);
            peer.pass(net);
        }
        peer.shake(net);
        let asks: Vec<_> = (0..8).map(|n| far::part(n, 0, b"L1024", true)).collect();
        peer.send(net, &asks);
        let mut count = 0;
        while count < 1000 {
            count += peer.heard.len();
            if peer.heard.iter().any(|packet| packet.size > 1200) {
                return;
            }
            peer.heard.clear();
            net.after(1);
            peer.ack(net);
        }
        panic!("{count} packets, none wider than the least");
    }
}

#[test]
fn busy() {
    wire::run(Busy, Some(stream::Side::Client));
}

struct Whole;
impl wire::Play for Whole {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::seen::Seen;
        let mut peer = start(net);
        for _ in 0..6 {
            peer.ack(net);
        }
        let mut sends = Vec::new();
        let mut seen = Seen::default();
        for _ in 0..8 {
            use std::mem::take;
            for packet in take(&mut peer.heard) {
                seen.note(packet.number, net.now);
                let ack = seen.ack(32, net.now).map(rfc::Frame::Ack);
                let page = peer.seal(&[ack.expect("ACK")]);
                peer.give(net, &page);
                let before = peer.heard.len();
                peer.pass(net);
                sends.push(peer.heard.len() - before);
            }
        }
        sends.retain(|&count| count != 0);
        let all: usize = sends.iter().sum();
        assert!(all >= 7 * sends.len(), "{sends:?}");
    }
}

#[test]
fn whole() {
    wire::run(Whole, Some(stream::Side::Client));
}

struct Even;
impl wire::Play for Even {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::connect(net, far::params());
        peer.ack(net);
        let ask = [7; 1140];
        for n in 0..8 {
            let size = 1120 + 5 * (n as usize % 4);
            let packet = peer.seal(&[far::part(n, 0, &ask[..size], true)]);
            peer.give(net, &packet);
        }
        net.pass();
        let sends: Vec<_> = net
            .batches(stream::Side::Server)
            .map(|b| b.packets.len())
            .collect();
        assert_eq!(sends, [7]);
    }
}

#[test]
fn even() {
    wire::run(Even, Some(stream::Side::Client));
}

struct Rides;
impl wire::Play for Rides {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = start(net);
        let mut count = [0; 2];
        for _ in 0..20 {
            peer.heard.clear();
            for _ in 0..2 {
                peer.turn(net, &[rfc::Frame::Ping]);
            }
            peer.pass(net);
            for packet in &peer.heard {
                let frames = packet.frames();
                let is_ack = |f: &rfc::Frame<'_>| matches!(f, rfc::Frame::Ack(_));
                let is_bare =
                    |f: &rfc::Frame<'_>| matches!(f, rfc::Frame::Ack(_) | rfc::Frame::Padding);
                count[0] += usize::from(frames.iter().any(is_ack));
                count[1] += usize::from(frames.iter().all(is_bare));
            }
        }
        assert_eq!(count, [20, 0]);
    }
}

#[test]
fn rides() {
    wire::run(Rides, Some(stream::Side::Client));
}
