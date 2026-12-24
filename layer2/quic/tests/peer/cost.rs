use crate::common::{echo, far, wire};
use dope_quic::stream;

struct Warm;
impl wire::Play for Warm {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use dope_test::{alloc::Span, play::What};
        // the played network's log grows too: its allocations are subtracted
        let mut log = Vec::new();
        log.push(What::Listen);
        log.push(What::Listen);
        let mut calls = 0;
        let mut ring = 0;
        for n in 0..1400 {
            if n == 400 {
                calls = 0;
                ring = 0;
            }
            let bytes = [n as u8; 32];
            net.drive.work.host.client.ask(&bytes);
            for _ in 0..32 {
                let span = Span::begin();
                net.pass();
                calls += span.finish().allocs;
                let mut sent = false;
                for from in [stream::Side::Client, stream::Side::Server] {
                    let batches: Vec<_> = net.batches(from).collect();
                    for batch in batches {
                        let span = Span::begin();
                        log.push(What::Packets);
                        ring += span.finish().allocs;
                        sent = true;
                        for (_, bytes) in batch.packets {
                            use crate::common::wire::Sent;
                            net.give(&Sent {
                                from,
                                to: batch.to,
                                bytes,
                            });
                        }
                    }
                }
                if !sent && net.rest.get() > 0 {
                    if net.rest.get() > 100 {
                        break;
                    }
                    net.after(net.rest.get());
                }
            }
            assert_eq!(
                net.drive.work.host.answers.pop().as_deref(),
                Some(&bytes[..])
            );
        }
        let span = Span::begin();
        // what the echo itself allocates
        for _ in 0..1000 {
            use std::hint::black_box;
            let mut got = Vec::new();
            got.extend_from_slice(black_box(&[1; 32]));
            let say = echo::answer(&got);
            let mut answer = Vec::new();
            answer.extend_from_slice(&say);
            black_box(answer);
        }
        let heap = span.finish().allocs;
        assert_eq!(calls, heap + ring, "echo {heap}, ring log {ring}");
    }
}

#[test]
fn warm() {
    wire::run(Warm, None);
}

fn open(net: &mut wire::Wire<'_, '_, '_>) {
    net.until(100, usize::MAX);
    assert_eq!(net.drive.work.host.opened, [1, 1]);
    assert!(net.drive.work.host.closed.is_empty());
}

fn exchange<const WAIT: bool>(net: &mut wire::Wire<'_, '_, '_>, bytes: &[u8]) -> [usize; 2] {
    net.drive.work.host.client.ask(bytes);
    let mut total = [0; 2];
    for _ in 0..100 {
        let sent = net.settle();
        for i in 0..2 {
            total[i] += sent[i];
        }
        if !WAIT || net.rest.get() > 100 {
            break;
        }
        net.after(net.rest.get());
    }
    assert_eq!(net.drive.work.host.answers.len(), 1);
    assert_eq!(net.drive.work.host.answers.pop(), Some(echo::answer(bytes)));
    total
}

struct Hello;
impl wire::Play for Hello {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        net.drive.work.host.client.asks.extend([b"hi".to_vec()]);
        let sent = net.settle();
        assert_eq!(
            net.drive.work.host.opened,
            [1, 1],
            "{:?}",
            net.drive.work.host.closed
        );
        assert_eq!(net.drive.work.host.answers, [b"hi"]);
        assert_eq!(sent, [6, 4]);
    }
}

#[test]
fn hello() {
    wire::run(Hello, None);
}

struct Bulk<const COLD: bool>;
impl<const COLD: bool> wire::Play for Bulk<COLD> {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        if COLD {
            net.drive.work.host.client.ask(b"L1024");
            let took = net.until(1000, 1);
            assert!(took < 200, "{took} ms");
            assert!(net.drive.work.host.closed.is_empty());
            assert_eq!(net.drive.work.host.answers, [echo::answer(b"L1024")]);
            return;
        }
        open(net);
        let [client, server] = exchange::<true>(net, b"L1024");
        let acks = client - 1;
        assert!(acks * 2 <= server, "{acks} ACKs for {server} datagrams");
        assert!(server <= 1_048_576 / 1090, "{server} datagrams");
    }
}

#[test]
fn bulk() {
    wire::run(Bulk::<true>, None);
    wire::run(Bulk::<false>, None);
}

struct Small<const WAIT: bool>;
impl<const WAIT: bool> wire::Play for Small<WAIT> {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        if WAIT {
            open(net);
        } else {
            exchange::<false>(net, b"first");
        }
        let begun = net.now;
        let mut peak = 0;
        for n in 0..100 {
            let [client, server] = exchange::<WAIT>(net, &[n; 32]);
            peak = peak.max(server + client);
        }
        assert!(peak <= 4, "{peak} datagrams");
        if !WAIT {
            assert_eq!(net.now, begun);
        }
    }
}

#[test]
fn small() {
    wire::run(Small::<false>, None);
    wire::run(Small::<true>, None);
}

struct Rest;
impl wire::Play for Rest {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        open(net);
        assert!(net.rest.get() >= 30_000, "{} ms", net.rest.get());
    }
}

#[test]
fn rest() {
    wire::run(Rest, None);
}

fn request(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far, bytes: &[u8]) {
    use crate::common::far::part;
    let packet = peer.seal(&[part(0, 0, bytes, true)]);
    peer.give(net, &packet);
}

fn load(net: &mut wire::Wire<'_, '_, '_>, n: u64, want: &[u8]) -> usize {
    use crate::common::rfc::Frame;
    let mut peer = far::dial(net, n);
    let full = want.len() == 1 << 20;
    request(net, &mut peer, if full { b"L1024" } else { b"L64" });
    let mut at = 0;
    let mut turns = 0;
    loop {
        net.after(1);
        peer.pass(net);
        turns += 1;
        assert!(turns <= 1000, "client {n} stalled at {at}");
        assert!(!peer.heard.is_empty(), "client {n} stalled at {at}");
        at = far::reply(&peer, None, want, at, true);
        peer.heard.clear();
        if at == want.len() || !full && at >= want.len() / 2 {
            break;
        }
        peer.turn(net, &[]);
    }
    if !full {
        assert!(at < want.len());
    }
    peer.send(
        net,
        &[Frame::Close {
            app: true,
            code: 7u8.into(),
            reason: &[],
        }],
    );
    net.after(10_000);
    net.pass();
    assert!(net.sent().is_empty());
    assert_eq!(
        net.drive.work.host.closed.pop().as_deref(),
        Some("Server Peer { app: true, code: Varint(7), reason: [] }")
    );
    turns
}

struct Pages;
impl wire::Play for Pages {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let full = echo::answer(b"L1024");
        let part = echo::answer(b"L64");
        let first = load(net, 0, &full);
        for n in 1..=300 {
            load(net, n, &part);
        }
        let last = load(net, 301, &full);
        assert!(last <= first, "{first} ms then {last} ms");
    }
}

#[test]
fn pages() {
    wire::run(Pages, Some(stream::Side::Client));
}

struct Crowd;
impl wire::Play for Crowd {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::rig::PAGES;
        let mut peers: Vec<_> = (0..100).map(|n| far::dial(net, n)).collect();
        assert_eq!(net.drive.work.host.opened, [0, 100]);
        let want = echo::answer(b"L16");
        let mut got = [0; 100];
        for group in peers.chunks_mut(PAGES) {
            for peer in group {
                request(net, peer, b"L16");
            }
            net.pass();
        }
        for turn in 1..=1000 {
            for sent in net.sent() {
                let i = usize::from(sent.to.into_std().port() - 1000);
                peers[i].open(&sent, net);
            }
            for (peer, at) in peers.iter_mut().zip(&mut got) {
                if !peer.heard.is_empty() {
                    *at = far::reply(peer, None, &want, *at, true);
                    peer.heard.clear();
                    peer.turn(net, &[]);
                }
            }
            if got.iter().all(|&count| count == want.len()) {
                let least = 100 * want.len() / (PAGES * 1400);
                assert!(turn <= least + 3, "{turn} turns, {least} would do");
                return;
            }
            net.after(1);
            net.pass();
        }
        panic!("stalled at {got:?}")
    }
}

#[test]
fn crowd() {
    wire::run(Crowd, Some(stream::Side::Client));
}
