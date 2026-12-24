use crate::common::{far, rfc, wire};
use dope_quic::stream;

struct Guests<const FULL: bool>;
impl<const FULL: bool> wire::Play for Guests<FULL> {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut all: Vec<_> = (0..64).map(|n| far::guest(far::params(), n)).collect();
        net.pass();
        let mut live = 0;
        let mut most = 0;
        for peer in &mut all {
            use dope_test::alloc::Span;
            let pages = FULL.then(|| peer.end.hello(net.now));
            let span = Span::begin();
            if let Some(pages) = &pages {
                for page in pages {
                    peer.give(net, page);
                    net.pass();
                }
            } else {
                let gap = rfc::Frame::Crypto {
                    offset: 60_000u16.into(),
                    bytes: &[0],
                };
                peer.give(net, &far::initial(peer, 0, &[gap]));
                net.pass();
            }
            drop(net.sent());
            let used = span.finish();
            live = live + used.bytes - used.released;
            most = most.max(live);
        }
        assert!(
            most <= Self::MEMORY / 2,
            "{most} bytes for unfinished handshakes"
        );
        net.after(1001);
        far::serves(net, 100);
    }
}

#[test]
fn gaps() {
    wire::run(Guests::<false>, Some(stream::Side::Client));
}

#[test]
fn half() {
    wire::run(Guests::<true>, Some(stream::Side::Client));
}

fn mine(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far) {
    net.pass();
    let mut sent = net.sent();
    sent.retain(|packet| packet.to == peer.from);
    for packet in sent {
        peer.open(&packet, net);
    }
}

fn greedy(net: &mut wire::Wire<'_, '_, '_>, number: u64) -> far::Far {
    let mut said = far::params();
    said.stream = [1; 3];
    let mut peer = far::guest(said, number);
    peer.meet::<3>(net);
    peer.ack(net);
    for index in 0..8 {
        peer.send(net, &[far::part(index, 0, b"S4", true)]);
        peer.ack(net);
    }
    for _ in 0..3 {
        net.after(30);
        peer.pass(net);
        peer.ack(net);
    }
    peer
}

struct Slow;
impl wire::Play for Slow {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut all: Vec<_> = (0..60).map(|n| greedy(net, n)).collect();
        for peer in &mut all {
            peer.heard = Vec::new();
        }
        far::serves(net, 100);
        let mut late = far::dial(net, 101);
        late.send(net, &[far::part(0, 0, b"S1", true)]);
        assert_eq!(far::heard(&late), 1024);
        late.ack(net);
        late.heard.clear();
        late.send(net, &[far::part(1, 0, b"S4", true)]);
        late.ack(net);
        for peer in &mut all {
            let close = rfc::Frame::Close {
                app: true,
                code: 7u8.into(),
                reason: &[],
            };
            let packet = peer.seal(&[close]);
            peer.give(net, &packet);
        }
        for _ in 0..5 {
            late.pass(net);
            net.after(1);
        }
        assert_eq!(far::heard(&late), 4096);
    }
}

#[test]
fn slow() {
    wire::run(Slow, Some(stream::Side::Client));
}

struct Edit;
impl wire::Play for Edit {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let all: Vec<_> = (0..60).map(|n| greedy(net, n)).collect();
        for (n, gap) in [2000, 1000, 500, 250, 125, 60, 30, 15]
            .into_iter()
            .enumerate()
        {
            let mut peer = far::dial(net, 100 + n as u64);
            for index in 0..8 {
                let packet = peer.seal(&[far::part(index, gap, b"g", false)]);
                peer.give(net, &packet);
                mine(net, &mut peer);
            }
        }
        let mut late = far::dial(net, 200);
        let mut ask = [0; 1000];
        ask[..4].copy_from_slice(b"oddX");
        for _ in 0..2 {
            let packet = late.seal(&[far::part(0, 0, &ask, false)]);
            late.give(net, &packet);
            mine(net, &mut late);
        }
        let packet = late.seal(&[far::part(0, 1000, b"end", true)]);
        late.give(net, &packet);
        mine(net, &mut late);
        assert_eq!(net.drive.work.host.odd.lies, 0);
        assert_eq!(far::heard(&late), 5);
        drop(all);
    }
}

#[test]
fn edit() {
    wire::run(Edit, Some(stream::Side::Client));
}

struct Pages;
impl wire::Play for Pages {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut all: Vec<_> = (0..20).map(|n| far::dial(net, n)).collect();
        for peer in &mut all {
            let packet = peer.seal(&[far::part(0, 0, b"L64", true)]);
            peer.give(net, &packet);
        }
        for _ in 0..12 {
            net.pass();
            drop(net.sent());
            net.after(100);
        }
        let mut late = far::guest(far::params(), 100);
        for _ in 0..6 {
            late.shake(net);
            mine(net, &mut late);
        }
        let packet = late.seal(&[far::part(0, 0, b"S1", true)]);
        late.give(net, &packet);
        for _ in 0..12 {
            mine(net, &mut late);
            net.after(100);
        }
        assert!(far::heard(&late) >= 1024);
    }
}

#[test]
fn pages() {
    wire::run(Pages, Some(stream::Side::Client));
}

struct Stock;
impl wire::Play for Stock {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use dope_manifold::keep;
        net.drive.work.host.stock = keep::Stock::new(0);
        for i in 0..5 {
            net.drive.work.host.client.ask(&[i; 100]);
        }
        net.until(1000, 5);
        assert_eq!(net.drive.work.host.closed, [""; 0]);
        assert_eq!(net.drive.work.host.answers.len(), 5);
    }
}

#[test]
fn stock() {
    wire::run(Stock, None);
}

struct Crowd;
impl wire::Play for Crowd {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        for n in 0..40u16 {
            use std::net::SocketAddr;
            let mut peer = far::Far::client(far::params(), n.into());
            peer.from = (&SocketAddr::from(([127, 0, 0, 9], n + 1))).into();
            let one = far::initial(&peer, 0, &[]);
            peer.give(net, &one);
            net.pass();
            net.sent();
        }
        far::serves(net, 100);
        assert_eq!(net.drive.work.host.opened, [0, 1]);
    }
}

#[test]
fn crowd() {
    wire::run(Crowd, Some(stream::Side::Client));
}
