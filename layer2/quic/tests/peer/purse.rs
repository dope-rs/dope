use crate::common::{echo, far, rfc, wire};
use dope_quic::stream;
use dope_test::alloc;

struct Guests<const FULL: bool>;
impl<const FULL: bool> wire::Play for Guests<FULL> {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut all: Vec<_> = (0..64).map(|n| far::guest(far::params(), n)).collect();
        net.pass();
        let mut live = 0;
        let mut most = 0;
        for peer in &mut all {
            let pages = FULL.then(|| peer.end.hello(net.now));
            let span = alloc::Span::begin();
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

/// all that `fills` completes
const WHOLE: usize = 8 * 3002;

/// 24 KB behind gaps, some 49 KB of ours with the places of eight streams
fn holes(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far) {
    for index in 0..8 {
        for offset in [1u32, 1001, 2001] {
            peer.send(net, &[far::part(index, offset, &[7; 1000], false)]);
        }
    }
}

/// fills the gaps; how much of it comes back
fn fills(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far) -> usize {
    for index in 0..8 {
        peer.send(net, &[far::part(index, 0, &[7], false)]);
        peer.ack(net);
        peer.send(net, &[far::part(index, 3001, &[7], true)]);
        peer.ack(net);
    }
    far::heard(peer)
}

/// what a peer sends is never refused; when the pool runs low one goes by lot, whole, and the others keep all
struct Lot;
impl wire::Play for Lot {
    const MEMORY: usize = 300 << 10;

    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut all: Vec<_> = (0..20).map(|n| far::dial(net, n)).collect();
        for peer in &mut all {
            holes(net, peer);
        }
        let closed = net.drive.work.host.closed.clone();
        assert!(
            closed.iter().all(|how| how.ends_with("Spare")),
            "{closed:?}"
        );
        assert_eq!(closed.len(), 15, "five fit in seven eighths of the pool");
        let back = all.iter_mut().map(|peer| fills(net, peer));
        assert_eq!(back.filter(|&count| count == WHOLE).count(), 5);
        far::serves(net, 100);
    }
}

#[test]
fn lot() {
    wire::run(Lot, Some(stream::Side::Client));
}

/// one pass, and what our side holds more behind it
fn round(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far) -> i64 {
    let span = alloc::Span::begin();
    net.pass();
    let used = span.finish();
    let mut sent = net.sent();
    sent.retain(|packet| packet.to == peer.from);
    for packet in &sent {
        peer.open(packet, net);
    }
    used.bytes as i64 - used.released as i64
}

/// what our side holds for a guest with a stream: what was bought for him, before that the loan of a handshake besides
struct Seat;
impl wire::Play for Seat {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::rig::SEAT;
        const GUESTS: i64 = 40;
        let mut live = 0;
        let mut most = 0;
        for n in 0..GUESTS as u64 {
            let mut peer = far::guest(far::params(), n);
            let before = live;
            for _ in 0..3 {
                peer.shake(net);
                live += round(net, &mut peer);
                most = most.max(live - before);
            }
            let ask = peer.seal(&[far::part(0, 0, b"S1", true)]);
            peer.give(net, &ask);
            live += round(net, &mut peer);
            peer.turn(net, &[]);
            live += round(net, &mut peer);
            let half = peer.seal(&[far::part(1, 0, &[b'S'; 1000], false)]);
            peer.give(net, &half);
            live += round(net, &mut peer);
        }
        assert!(live <= GUESTS * SEAT as i64, "{} at rest", live / GUESTS);
        assert!(most <= SEAT as i64 + (24 << 10), "{most} in a handshake");
    }
}

#[test]
fn seat() {
    for certs in [1, 8] {
        use crate::common::wire::chain;
        chain(Seat, certs, true, Some(stream::Side::Client));
    }
}

/// who has not moved a sixteenth of what he holds for `READ` goes before all others, however often he pings
struct Still;
impl wire::Play for Still {
    const MEMORY: usize = 300 << 10;

    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut all: Vec<_> = (0..4).map(|n| far::dial(net, n)).collect();
        for peer in &mut all {
            holes(net, peer);
        }
        // more than half of the pool is lent, so it is watched who moves
        for _ in 0..5 {
            net.after(150_000);
            for (n, peer) in all.iter_mut().enumerate() {
                if n == 0 {
                    peer.send(net, &[rfc::Frame::Ping]);
                } else {
                    holes(net, peer);
                }
            }
        }
        for n in 4..6 {
            assert_eq!(net.drive.work.host.closed.len(), 0);
            let mut peer = far::dial(net, n);
            holes(net, &mut peer);
            all.push(peer);
        }
        assert_eq!(net.drive.work.host.closed, ["Server Spare"]);
        for (n, peer) in all.iter_mut().enumerate() {
            let back = if n == 0 { 0 } else { WHOLE };
            assert_eq!(fills(net, peer), back);
        }
    }
}

#[test]
fn still() {
    wire::run(Still, Some(stream::Side::Client));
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
    for _ in 0..3 {
        peer.shake(net);
        peer.pass(net);
    }
    if peer.ready.is_none() {
        return peer;
    }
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

/// a newcomer who is cut by the lot in his handshake tries again
fn comes(net: &mut wire::Wire<'_, '_, '_>, first: u64) {
    let opened = net.drive.work.host.opened[1];
    for n in first..first + 5 {
        let mut peer = far::guest(far::params(), n);
        for _ in 0..3 {
            peer.shake(net);
            peer.pass(net);
        }
        if net.drive.work.host.opened[1] != opened {
            peer.ack(net);
            peer.heard.clear();
            peer.send(net, &[far::part(0, 0, b"abc", true)]);
            assert_eq!(far::heard(&peer), 3);
            return;
        }
    }
    panic!("nobody comes in");
}

/// guests who take nothing of their answers do not hold the door shut: some of them go for whoever comes
struct Slow;
impl wire::Play for Slow {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let all: Vec<_> = (0..60).map(|n| greedy(net, n)).collect();
        let closed = &net.drive.work.host.closed;
        assert!(closed.iter().all(|how| how == "Server Spare"), "{closed:?}");
        assert!(closed.len() >= 60 - 16, "half the pool is sixteen of them");
        comes(net, 100);
        drop(all);
    }
}

#[test]
fn slow() {
    wire::run(Slow, Some(stream::Side::Client));
}

/// bytes that the application has written over are not given to it again when they come twice
struct Edit;
impl wire::Play for Edit {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut late = far::dial(net, 0);
        let mut ask = [0; 1000];
        ask[..4].copy_from_slice(b"oddX");
        for (at, bytes, fin) in [(0, &ask[..], false), (0, &ask, false), (1000, b"end", true)] {
            late.send(net, &[far::part(0, at, bytes, fin)]);
        }
        assert_eq!(net.drive.work.host.odd.lies, 0);
        assert_eq!(far::heard(&late), 5);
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

/// without room for a second stream they are served one after the other
struct One;
impl wire::Play for One {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        net.until(1000, 0);
        net.drive.drain(echo::Slot::SIZE / 2);
        for i in 0..5 {
            net.drive.work.host.client.ask(&[i; 100]);
        }
        net.until(1000, 5);
        assert_eq!(net.drive.work.host.closed, [""; 0]);
        assert_eq!(net.drive.work.host.answers.len(), 5);
    }
}

#[test]
fn one() {
    wire::run(One, None);
}

/// forty requests at once over the least purse that a server starts with: all are answered and none refused
struct Forty;
impl wire::Play for Forty {
    const MEMORY: usize = 56 << 10;

    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        for i in 0..40 {
            net.drive.work.host.client.ask(&[i; 3000]);
        }
        net.until(30_000, 40);
        let host = &net.drive.work.host;
        assert_eq!(host.closed, [""; 0]);
        assert_eq!((host.answers.len(), host.notes.resets.len()), (40, 0));
    }
}

#[test]
fn forty() {
    wire::run(Forty, None);
}

/// a second request behind a stream that stays in the only place: not acknowledged, and answered when that one has ended
struct Behind;
impl wire::Play for Behind {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        peer.send(net, &[far::part(0, 0, b"ab", false)]);
        peer.ack(net);
        net.drive.drain(echo::Slot::SIZE / 2);
        let ask = [far::part(1, 0, b"abc", true)];
        for _ in 0..3 {
            peer.send(net, &ask);
            net.after(1000);
        }
        assert_eq!(far::heard(&peer), 0);
        peer.send(net, &[far::part(0, 2, b"c", true)]);
        peer.ack(net);
        assert_eq!(far::heard(&peer), 3);
        peer.send(net, &ask);
        assert_eq!(far::heard(&peer), 6);
        assert_eq!(net.drive.work.host.closed, [""; 0]);
    }
}

#[test]
fn behind() {
    wire::run(Behind, Some(stream::Side::Client));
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
        comes(net, 100);
        assert_eq!(net.drive.work.host.opened, [0, 1]);
    }
}

#[test]
fn crowd() {
    wire::run(Crowd, Some(stream::Side::Client));
}
