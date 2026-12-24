use crate::common::{far, rfc, wire};
use dope_quic::{codec, stream};
use dope_sys::socket::addr;

struct Size;
impl wire::Play for Size {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        let cut = rfc::Frame::Reset {
            id: far::id(stream::Side::Client, stream::Dir::Bi, 0),
            code: 1u8.into(),
            size: 3u8.into(),
        };
        peer.send(net, &[far::part(0, 5, &[7; 1000], false)]);
        peer.send(net, &[cut]);
        let closed = &net.drive.work.host.closed;
        assert_eq!(closed.len(), 1);
        assert!(closed[0].starts_with("Server Broken(Wire(Size"));
        far::serves(net, 1);
    }
}

#[test]
fn size() {
    wire::run(Size, Some(stream::Side::Client));
}

struct Fails;
impl wire::Play for Fails {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut said = far::params();
        said.stream = [10; 3];
        let mut peer = far::connect(net, said);
        peer.send(net, &[far::part(0, 0, b"E", true)]);
        assert_eq!(net.drive.work.host.closed, ["Server App(Varint(6))"]);
        far::serves(net, 1);
    }
}

#[test]
fn fails() {
    wire::run(Fails, Some(stream::Side::Client));
}

fn count(peer: &far::Far, first: u64) -> usize {
    let mut all = Vec::new();
    for frame in far::frames(peer) {
        if let rfc::Frame::Ack(ack) = frame {
            all.extend(
                ack.runs
                    .into_iter()
                    .flatten()
                    .filter(|&number| number >= first),
            );
        }
    }
    all.sort_unstable();
    all.dedup();
    all.len()
}

struct Slots;
impl wire::Play for Slots {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::Far::serve(far::params(), net);
        peer.meet::<10>(net);
        peer.heard.clear();
        peer.send(net, &[rfc::Frame::Done]);
        for i in 0..40 {
            net.drive.work.host.client.ask(&[i]);
        }
        peer.pass(net);
        let first = peer.next;
        let kinds = [(stream::Dir::Bi, 8), (stream::Dir::Uni, 3)];
        for (dir, count) in kinds {
            for index in 0..count {
                let frame = rfc::Frame::Stream {
                    id: far::id(stream::Side::Server, dir, index),
                    offset: codec::Varint::ZERO,
                    bytes: b"a",
                    fin: false,
                };
                peer.send(net, &[frame]);
            }
        }
        net.after(25);
        peer.pass(net);
        assert_eq!(count(&peer, first), 11);
        assert!(net.drive.work.host.closed.is_empty());
    }
}

#[test]
fn slots() {
    wire::run(Slots, Some(stream::Side::Server));
}

struct Full;
impl wire::Play for Full {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        for at in (1..17).step_by(2) {
            peer.send(net, &[far::part(1, at, &[1], false)]);
        }
        let ask = far::part(0, 0, b"now", true);
        peer.send(net, &[ask.clone(), far::part(1, 100, &[1], false)]);
        assert!(far::frames(&peer).any(|f| f == ask));
    }
}

#[test]
fn full() {
    wire::run(Full, Some(stream::Side::Client));
}

struct Memory;
impl wire::Play for Memory {
    const MEMORY: usize = 4 << 20;

    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut all: Vec<_> = (0..60).map(|n| far::dial(net, n)).collect();
        let mut kept = 0;
        for peer in &mut all {
            let first = peer.next;
            for index in 0..8 {
                peer.send(net, &[far::part(index, 4095, b"a", false)]);
            }
            net.after(25);
            peer.pass(net);
            kept += count(peer, first);
        }
        assert_eq!(kept, 480, "a byte behind a gap costs the gap");
    }
}

#[test]
fn memory() {
    wire::run(Memory, Some(stream::Side::Client));
}

struct Once;
impl wire::Play for Once {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let peer = far::Far::client(far::params(), 0);
        let bad = rfc::Frame::Crypto {
            offset: codec::Varint::ZERO,
            bytes: &[1, 0, 0, 1, 0],
        };
        let close = rfc::Frame::Close {
            app: false,
            code: codec::Varint::ZERO,
            reason: &[],
        };
        peer.give(net, &far::initial(&peer, 0, &[bad]));
        peer.give(net, &far::initial(&peer, 1, &[close]));
        net.pass();
        net.pass();
        assert_eq!(
            net.drive.work.host.closed.len(),
            1,
            "{:?}",
            net.drive.work.host.closed
        );
    }
}

#[test]
fn once() {
    wire::run(Once, Some(stream::Side::Client));
}

struct Told;
impl wire::Play for Told {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut said = far::params();
        let token = [9; 16];
        said.ids.reset = Some(token);
        let mut peer = far::Far::serve(said, net);
        peer.meet::<10>(net);
        peer.heard.clear();
        peer.send(net, &[rfc::Frame::Done]);
        peer.send(
            net,
            &[rfc::Frame::Max(rfc::Limit::Stream(
                far::id(stream::Side::Server, stream::Dir::Uni, 0),
                codec::Varint::ZERO,
            ))],
        );
        assert_eq!(net.drive.work.host.closed.len(), 1);
        let mut reset = [0x47; 42];
        reset[26..].copy_from_slice(&token);
        peer.give(net, &reset);
        net.pass();
        assert_eq!(
            net.drive.work.host.closed.len(),
            1,
            "{:?}",
            net.drive.work.host.closed
        );
    }
}

#[test]
fn told() {
    wire::run(Told, Some(stream::Side::Server));
}

struct Place;
impl wire::Play for Place {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::guest;
        let mut all: Vec<_> = (0..100).map(|n| far::dial(net, n)).collect();
        assert_eq!(net.drive.work.host.opened, [0, 100]);
        net.after(599_950);
        all[0].send(net, &[rfc::Frame::Done]);
        net.after(60);
        let mut next = guest(far::params(), 100);
        next.shake(net);
        net.pass();
        let closed = &net.drive.work.host.closed;
        let first = closed.iter().filter(|how| !how.contains("Late")).count();
        assert_eq!((first, closed.len()), (1, 100), "{closed:?}");
        assert!(net.sent().iter().any(|sent| sent.to == next.from));
    }
}

#[test]
fn place() {
    wire::run(Place, Some(stream::Side::Client));
}

struct Slow;
impl wire::Play for Slow {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let peer = far::Far::client(far::params(), 0);
        for number in 0..4 {
            peer.give(net, &far::initial(&peer, number, &[rfc::Frame::Ping]));
            net.pass();
            net.sent();
            net.after(200_010);
        }
        assert_eq!(net.drive.work.host.closed, ["Server Late"]);
    }
}

#[test]
fn slow() {
    wire::run(Slow, Some(stream::Side::Client));
}

struct Spin;
impl wire::Play for Spin {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::rig::address;
        let mut peer = far::dial(net, 0);
        peer.from = address(7);
        peer.send(net, &[rfc::Frame::Ping]);
        let mut count = 0;
        let end = net.now.ns() + 1_000_000_000;
        while net.now.ns() < end {
            count += 1;
            assert!(count < 100, "{count} turns within a second");
            net.after(net.rest.get().min(1000));
            net.pass();
        }
    }
}

#[test]
fn spin() {
    wire::run(Spin, Some(stream::Side::Client));
}

struct Wide;
fn narrow(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far) -> usize {
    let mut lost = 0;
    net.pass();
    for sent in net.sent() {
        if sent.bytes.len() > 1200 {
            lost += 1;
        } else {
            peer.open(&sent, net);
        }
    }
    lost
}

impl wire::Play for Wide {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::Far::client(far::params(), 0);
        let mut lost = 0;
        for _ in 0..3 {
            peer.shake(net);
            lost += narrow(net, &mut peer);
        }
        for turn in 0..200 {
            let mut asks = vec![rfc::Frame::Ping];
            if turn < 8 {
                asks.push(far::part(turn, 0, b"a", true));
            }
            let page = peer.seal(&asks);
            peer.give(net, &page);
            lost += narrow(net, &mut peer);
            peer.heard.clear();
            peer.turn(net, &[]);
            lost += narrow(net, &mut peer);
            net.after(5);
            if lost > 6 {
                break;
            }
        }
        assert!(lost > 6, "{lost} probes");
        peer.heard.clear();
        peer.send(net, &[far::part(8, 0, b"L64", true)]);
        for _ in 0..10 {
            net.after(5);
            peer.pass(net);
        }
        let sent = peer.heard.iter().map(|p| p.size).sum::<usize>();
        assert!(sent > 10_000, "{sent} bytes in the first window");
    }
}

#[test]
fn wide() {
    wire::run(Wide, Some(stream::Side::Client));
}

struct Probe;
impl wire::Play for Probe {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut said = far::params();
        said.datagram = 1452;
        let mut peer = far::Far::serve(said, net);
        peer.meet::<10>(net);
        peer.heard.clear();
        peer.send(net, &[rfc::Frame::Done]);
        for _ in 0..10 {
            net.after(20);
            peer.pass(net);
            peer.ack(net);
        }
        net.drive.work.host.mode.flood = true;
        net.drive.work.host.client.ask(b"go");
        for _ in 0..50 {
            net.pass();
            net.after(1);
        }
        let sent = net.sent();
        assert!(sent.iter().any(|sent| sent.bytes.len() > 1200), "narrow");
        let mut count = 0;
        for _ in 0..200 {
            net.after(10);
            net.pass();
            let sent = net.sent();
            count += sent.len();
        }
        assert!(count >= 8, "{count} datagrams ask again");
    }
}

#[test]
fn probe() {
    wire::run(Probe, Some(stream::Side::Server));
}

struct Leak;
impl wire::Play for Leak {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut all: Vec<_> = (0..34).map(|n| far::dial(net, n)).collect();
        for round in 0..80 {
            let mut last = far::dial(net, 100 + round);
            for peer in &mut all {
                peer.next += 1;
                let packet = peer.seal(&[rfc::Frame::Ping]);
                peer.give(net, &packet);
            }
            let packet = last.seal(&[rfc::Frame::Done]);
            last.give(net, &packet);
            net.pass();
            for _ in 0..4 {
                net.sent();
                net.pass();
            }
            net.after(10_000);
            net.pass();
        }
        let mut count = 0;
        for peer in &mut all[..6] {
            use crate::common::far::Heard;
            peer.heard.clear();
            peer.send(net, &[far::part(0, 0, b"L64", true)]);
            for _ in 0..10 {
                net.after(5);
                peer.pass(net);
            }
            let data = |p: &&Heard| p.size > 1000;
            count += peer.heard.iter().filter(data).count();
        }
        assert!(count >= 50, "only {count} pages are left");
    }
}

#[test]
fn leak() {
    wire::run(Leak, Some(stream::Side::Client));
}

struct Alone;
impl wire::Play for Alone {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::Far::serve(far::params(), net);
        peer.meet::<10>(net);
        peer.heard.clear();
        peer.send(net, &[rfc::Frame::Done]);
        net.drive.work.host.client.dir = stream::Dir::Uni;
        net.drive.work.host.client.ask(b"one way");
        peer.pass(net);
        peer.ack(net);
        let id = far::id(stream::Side::Client, stream::Dir::Uni, 0);
        let mut heard = 0;
        for frame in far::frames(&peer) {
            match frame {
                rfc::Frame::Stream { bytes, .. } => {
                    assert_eq!(bytes, b"one way");
                    heard += 1;
                }
                rfc::Frame::Max(rfc::Limit::Stream(..))
                | rfc::Frame::Reset { .. }
                | rfc::Frame::Stop { .. } => panic!("{id:?}: {frame:?}"),
                _ => {}
            }
        }
        assert_eq!(heard, 1);
    }
}

#[test]
fn alone() {
    wire::run(Alone, Some(stream::Side::Server));
}

struct Pool;
impl wire::Play for Pool {
    /// the places of eight streams for each of 64 guests lie in it as well
    const MEMORY: usize = 4 << 20;

    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut all: Vec<_> = (0..64).map(|n| far::dial(net, n)).collect();
        let bytes = [7; 1000];
        for peer in &mut all[..31] {
            for index in 0..8 {
                peer.send(net, &[far::part(index, 4095, b"a", false)]);
            }
        }
        for peer in &mut all[..31] {
            for index in 0..8 {
                for at in [0, 1000, 2000, 3000] {
                    peer.send(net, &[far::part(index, at, &bytes, false)]);
                }
                peer.send(net, &[far::part(index, 4000, &bytes[..95], false)]);
            }
            peer.ack(net);
        }
        for peer in &mut all[31..62] {
            let bits = [0, 1, 2, 3, 4, 5, 6, 7].map(|index| far::part(index, 1, b"a", false));
            peer.send(net, &bits);
        }
        let mut kept = 0;
        for peer in &mut all[62..] {
            let first = peer.next;
            for index in 0..8 {
                peer.send(net, &[far::part(index, 4095, b"a", false)]);
            }
            net.after(25);
            peer.pass(net);
            kept += count(peer, first);
        }
        assert_eq!(kept, 16, "a byte behind a gap costs a byte");
        assert_eq!(net.drive.work.host.closed, [""; 0]);
    }
}

#[test]
fn pool() {
    wire::run(Pool, Some(stream::Side::Client));
}

fn ping(peer: &mut far::Far, size: usize, count: u64) -> Vec<u8> {
    use crate::common::cipher::TAG;
    let mut body = vec![rfc::Frame::Ping];
    body.extend((0..count).map(|n| rfc::Frame::Ask(n.to_be_bytes())));
    let used = rfc::SHORT + 4 + TAG + 1 + 9 * count as usize;
    body.resize(body.len() + size - used, rfc::Frame::Padding);
    let page = peer.seal(&body);
    assert_eq!(page.len(), size);
    page
}

fn host(number: u8) -> addr::Internet {
    use std::net::SocketAddr;
    (&SocketAddr::from(([127, 0, 0, number], 7))).into()
}

fn away(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far, packet: &[u8]) {
    peer.give(net, packet);
    net.pass();
    for sent in net.sent() {
        assert!(sent.bytes.len() <= 1452);
        if sent.bytes[0] & 0x40 == 0 {
            peer.open(&sent, net);
        }
    }
}

struct Head(bool);
impl wire::Play for Head {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        for index in 0..8 {
            peer.send(net, &[far::part(index, 0, b"a", true)]);
            net.after(5);
            peer.ack(net);
        }
        if self.0 {
            peer.from = host(2);
        }
        peer.ticket = Some([1; 31]);
        for index in 8..12 {
            peer.heard.clear();
            let packet = ping(&mut peer, 800, 0);
            away(net, &mut peer, &packet);
            let data = far::frames(&peer).find_map(|frame| match frame {
                rfc::Frame::Ask(data) => Some(data),
                _ => None,
            });
            if let Some(data) = data {
                let packet = peer.seal(&[rfc::Frame::Answer(data)]);
                away(net, &mut peer, &packet);
            }
            peer.next += 1;
            let ask = far::part(index, 0, b"L4", true);
            let packet = peer.seal(&[ask]);
            away(net, &mut peer, &packet);
            net.after(5);
            away(net, &mut peer, &[]);
            let data = far::frames(&peer).any(|f| matches!(f, rfc::Frame::Stream { .. }));
            assert!(data, "{index}: {:?}", net.drive.work.host.closed);
            peer.turn(net, &[]);
            away(net, &mut peer, &[]);
        }
        assert!(net.drive.work.host.closed.is_empty());
    }
}

#[test]
fn head() {
    wire::run(Head(false), Some(stream::Side::Client));
    wire::run(Head(true), Some(stream::Side::Client));
}

struct Triple(usize);
impl wire::Play for Triple {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        let home = peer.from;
        peer.from = host(2);
        let mut given = self.0;
        let page = ping(&mut peer, self.0, 0);
        peer.give(net, &page);
        let mut sent = 0;
        for turn in 0..60 {
            if turn == 30 {
                let page = peer.seal(&[rfc::Frame::Done]);
                given += page.len();
                peer.give(net, &page);
            }
            if turn > 30 {
                let mut junk = vec![0x40; 21];
                junk[1..rfc::SHORT].copy_from_slice(peer.end.to.as_ref());
                net.come(stream::Side::Server, home, &junk);
            }
            net.pass();
            let away = net.sent().into_iter().filter(|p| p.to == peer.from);
            sent += away.map(|p| p.bytes.len()).sum::<usize>();
            assert!(sent <= 3 * given, "{sent} bytes for {given}, turn {turn}");
            net.after(3);
        }
        assert!(sent > given);
    }
}

#[test]
fn triple() {
    for size in [37, 40, 100, 400, 800, 1000] {
        wire::run(Triple(size), Some(stream::Side::Client));
    }
}

struct Asks;
impl wire::Play for Asks {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        let answers = |peer: &far::Far| {
            let answer = |f: &rfc::Frame<'_>| matches!(f, rfc::Frame::Answer(_));
            far::frames(peer).filter(answer).count()
        };
        for _ in 0..200 {
            let packet = ping(&mut peer, 110, 8);
            peer.give(net, &packet);
            peer.pass(net);
        }
        let count = answers(&peer);
        assert!((8..=48).contains(&count), "{count} answers on the way");
        peer.ack(net);
        peer.heard.clear();
        let packet = ping(&mut peer, 110, 1);
        peer.give(net, &packet);
        peer.pass(net);
        assert_eq!(answers(&peer), 1);
    }
}

#[test]
fn asks() {
    wire::run(Asks, Some(stream::Side::Client));
}

struct Blind;
impl wire::Play for Blind {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut said = far::params();
        said.data = 1 << 30;
        said.stream = [1 << 30; 3];
        let mut peer = far::connect(net, said);
        peer.ack(net);
        let ask = peer.seal(&[far::part(0, 0, b"L20000", true)]);
        peer.give(net, &ask);
        let mut came = ask.len();
        let mut sent = 0;
        for _ in 0..4000 {
            net.after(1);
            net.pass();
            for lost in net.sent() {
                sent += lost.bytes.len();
                peer.seen.note(peer.seen.next(), net.now);
            }
            if !net.drive.work.host.closed.is_empty() {
                break;
            }
            came += peer.turn(net, &[]);
        }
        assert_eq!(
            net.drive.work.host.closed,
            ["Server Broken(Wire(Protocol, 0))"],
            "{sent} bytes for {came}"
        );
        assert!(sent < 1 << 20, "{sent}");
    }
}

#[test]
fn blind() {
    wire::run(Blind, Some(stream::Side::Client));
}

struct Late;
impl wire::Play for Late {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        let update = rfc::Frame::Crypto {
            offset: codec::Varint::ZERO,
            bytes: &[24, 0, 0, 1, 0],
        };
        peer.send(net, &[update]);
        let mut codes = far::frames(&peer).filter_map(|frame| match frame {
            rfc::Frame::Close { app, code, .. } => Some((app, code.get())),
            _ => None,
        });
        assert_eq!(codes.next(), Some((false, 0x10a)));
    }
}

#[test]
fn late() {
    wire::run(Late, Some(stream::Side::Client));
}
