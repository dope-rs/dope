use crate::common::{echo, far, rfc, wire};
use dope_quic::{codec, stream};

struct Rule {
    bits: u8,
    body: Vec<u8>,
    code: (u64, &'static str),
}

impl wire::Play for Rule {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::connect(net, far::params());
        let page = peer.bent(self.bits, (peer.next, 4), &self.body);
        peer.give(net, &page);
        peer.pass(net);
        let closes = far::frames(&peer).filter_map(|frame| match frame {
            rfc::Frame::Close { app, code, .. } => Some((app, code.get())),
            _ => None,
        });
        let closed = &net.drive.work.host.closed;
        let (number, name) = self.code;
        let want = format!("Server Broken(Wire({name}, ");
        assert!(
            closes.eq([(false, number)]) && matches!(&closed[..],[line] if line.starts_with(&want)),
            "bits {:#x} body {:02x?} expected {number:#x} ({name}), got {:?} {closed:?}",
            self.bits,
            self.body,
            far::frames(&peer).collect::<Vec<_>>()
        );
    }
}

#[test]
fn rules() {
    let first = [&[0x18, 1, 0, 1, 8][..], &[1; 16]].concat();
    let clash = [&first[..], &[0x18, 1, 0, 1, 9], &[1; 16]].concat();
    let third = [&first[..], &[0x18, 2, 0, 1, 9], &[2; 16]].concat();
    let empty = [&[0x18, 1, 0, 0][..], &[1; 16]].concat();
    let long = [&[0x18, 1, 0, 21][..], &[1; 37]].concat();
    let extra = [&[11, 0, 3][..], b"L64", &[12, 0, 3, 1]].concat();
    let short = [&[10, 0, 10][..], b"0123456789", &[4, 0, 1, 5]].concat();
    for (bits, body, code) in [
        (0, vec![0x0c, 0, 0x50, 0, 1], (3, "Flow")),
        (0, [&[12, 0][..], &[0xff; 8], &[1]].concat(), (3, "Flow")),
        (0, vec![8, 32, 1], (4, "Streams")),
        (0, vec![8, 14, 1], (4, "Streams")),
        (0, vec![8, 1, 1], (5, "State")),
        (0, vec![8, 3, 1], (5, "State")),
        (0, vec![0x11, 2, 1], (5, "State")),
        (0, vec![5, 2, 1], (5, "State")),
        (0, vec![4, 3, 1, 0], (5, "State")),
        (0, vec![0x11, 1, 1], (5, "State")),
        (0, vec![0x15, 3, 1], (5, "State")),
        (0, vec![0x15, 1, 1], (5, "State")),
        (0, vec![0x15, 32, 1], (4, "Streams")),
        (0, extra, (6, "Size")),
        (0, short, (6, "Size")),
        (0, vec![15, 0, 10, 0, 13, 0, 9], (6, "Size")),
        (0, vec![0x21], (7, "Frame")),
        (0, vec![10, 0, 2, 1], (7, "Frame")),
        (0, empty, (7, "Frame")),
        (0, long, (7, "Frame")),
        (0, vec![0x1e], (0x0a, "Protocol")),
        (0, vec![7, 1, 1], (0x0a, "Protocol")),
        (0, vec![2, 63, 0, 0, 0], (0x0a, "Protocol")),
        (0, vec![0x30; 1201], (0x0a, "Protocol")),
        (
            0,
            [&[0x31, 0x44, 0xae][..], &[0; 1198]].concat(),
            (0x0a, "Protocol"),
        ),
        (0, vec![], (0x0a, "Protocol")),
        (0x18, vec![1], (0x0a, "Protocol")),
        (0, clash, (0x0a, "Protocol")),
        (0, third, (9, "Ids")),
        (0, vec![0x19, 2], (0x0a, "Protocol")),
    ] {
        let rule = Rule { bits, body, code };
        wire::run(rule, Some(stream::Side::Client));
    }
}

struct Order(u64);

impl wire::Play for Order {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::connect(net, far::params());
        let mut dice = wire::dice(self.0);
        let ask = &echo::answer(b"L3")[..3000];
        let mut parts = (0..10).cycle().take(20).collect::<Vec<_>>();
        while !parts.is_empty() {
            let index = dice.roll(parts.len());
            let at = parts.swap_remove(index) * 300;
            let part = far::part(0, at as u32, &ask[at..at + 300], at == 2700);
            peer.send(net, &[part]);
        }
        far::reply(&peer, Some(0), ask, 0, true);
    }
}

#[test]
fn order() {
    for seed in 1..=50 {
        wire::run(Order(seed), Some(stream::Side::Client));
    }
}

struct Gaps;

impl wire::Play for Gaps {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::connect(net, far::params());
        let first = peer.next;
        for at in (1..40).step_by(2) {
            peer.send(net, &[far::part(0, at, &[at as u8], at == 39)]);
        }
        net.after(25);
        peer.pass(net);
        for at in (0..16).step_by(2).chain(16..40) {
            peer.send(net, &[far::part(0, at, &[at as u8], at == 39)]);
        }
        let mut seen = false;
        let full = first + 8..first + 20;
        for frame in far::frames(&peer) {
            if let rfc::Frame::Ack(ack) = frame {
                for range in ack.runs {
                    seen |= range.contains(&(first + 7));
                    assert!(range.end <= full.start || range.start >= full.end);
                }
            }
        }
        assert!(seen && net.drive.work.host.closed.is_empty());
        far::reply(&peer, Some(0), &(0..40).collect::<Vec<_>>(), 0, true);
    }
}

#[test]
fn gaps() {
    wire::run(Gaps, Some(stream::Side::Client));
}

struct Half;

impl wire::Play for Half {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::connect(net, far::params());
        peer.ack(net);
        peer.send(net, &[far::part(0, 0, b"wait", false)]);
        net.after(1000);
        peer.pass(net);
        assert!(!far::frames(&peer).any(|f| matches!(f, rfc::Frame::Stream { .. })));
        peer.send(net, &[far::part(0, 4, &[], true)]);
        far::reply(&peer, Some(0), b"wait", 0, true);
    }
}

#[test]
fn half() {
    wire::run(Half, Some(stream::Side::Client));
}

fn limit(value: u32) -> rfc::Limit {
    rfc::Limit::Stream(codec::Varint::ZERO.into(), value.into())
}

struct Credit;

impl wire::Play for Credit {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut params = far::params();
        params.stream = [1000; 3];
        let mut peer = far::connect(net, params);
        let want = echo::answer(b"L4");
        peer.send(net, &[far::part(0, 0, b"L4", true)]);
        for (size, next) in [(1000, 3000), (3000, 100_000)] {
            far::reply(&peer, Some(0), &want[..size as usize], 0, false);
            let blocked = rfc::Frame::Blocked(limit(size));
            assert_eq!(far::frames(&peer).filter(|f| *f == blocked).count(), 1);
            peer.send(net, &[rfc::Frame::Max(limit(next))]);
        }
        far::reply(&peer, Some(0), &want, 0, true);
    }
}

#[test]
fn credit() {
    wire::run(Credit, Some(stream::Side::Client));
}

struct Shared;

impl wire::Play for Shared {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut params = far::params();
        params.data = 1500;
        let mut peer = far::connect(net, params);
        let asks = [0, 1].map(|index| far::part(index, 0, b"L4", true));
        peer.send(net, &asks);
        let mut total = 0;
        let mut blocked = None;
        for frame in far::frames(&peer) {
            match frame {
                rfc::Frame::Stream { bytes, .. } => total += bytes.len(),
                rfc::Frame::Blocked(limit) => assert!(blocked.replace(limit).is_none()),
                _ => {}
            }
        }
        assert_eq!(total, 1500);
        assert_eq!(blocked, Some(rfc::Limit::Data(1500u16.into())));
        let more = rfc::Limit::Data(20_000u16.into());
        peer.send(net, &[rfc::Frame::Max(more)]);
        let want = echo::answer(b"L4");
        for id in [0, 4] {
            far::reply(&peer, Some(id), &want, 0, true);
        }
    }
}

#[test]
fn shared() {
    wire::run(Shared, Some(stream::Side::Client));
}

struct Grant;

impl wire::Play for Grant {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::connect(net, far::params());
        let mut data = 65_536;
        let mut streams = 8;
        let mut counts = [0; 2];
        let ask = [42; 4000];
        for i in 0..40 {
            for at in (0..4000).step_by(1000) {
                let part = far::part(i.into(), at as u32, &ask[at..at + 1000], at == 3000);
                peer.send(net, &[part]);
            }
            far::reply(&peer, Some(i * 4), &ask, 0, true);
            peer.ack(net);
            for frame in far::frames(&peer) {
                let (limit, n, index) = match frame {
                    rfc::Frame::Max(rfc::Limit::Data(n)) => (&mut data, n, 0),
                    rfc::Frame::Max(rfc::Limit::Streams(stream::Dir::Bi, n)) => {
                        (&mut streams, n, 1)
                    }
                    _ => continue,
                };
                assert!(n.get() > *limit);
                *limit = n.get();
                counts[index] += 1;
            }
            peer.heard.clear();
            let used = u64::from(i) + 1;
            assert!(data >= (used + 1) * 4000 && streams > used + 1);
        }
        assert!(
            counts.into_iter().all(|n| n < 40),
            "MAX_DATA {} MAX_STREAMS {}",
            counts[0],
            counts[1]
        );
    }
}

#[test]
fn grant() {
    wire::run(Grant, Some(stream::Side::Client));
}

/// a larger window set in a turn is granted at once and never reduced
struct Ahead;

impl wire::Play for Ahead {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::Far;
        let mut peer = far::connect(net, far::params());
        let given = |peer: &Far| {
            let frames = far::frames(peer).filter_map(|frame| match frame {
                rfc::Frame::Max(rfc::Limit::Stream(id, count)) => Some((id.index(), count.get())),
                _ => None,
            });
            frames.collect::<Vec<_>>()
        };
        for (window, index, want) in [
            (None, 0, vec![]),
            (Some(50_000), 1, vec![(1, 50_004)]),
            (None, 2, vec![(1, 50_004)]),
        ] {
            net.drive.work.host.mode.window = window;
            peer.send(net, &[far::part(index, 0, b"wait", false)]);
            peer.ack(net);
            assert_eq!(given(&peer), want, "{window:?}");
        }
        let want = [b"wait", &[1; 50_000][..]].concat();
        for (at, part) in (0..).zip(want[4..].chunks(1000)) {
            peer.send(net, &[far::part(1, 4 + at * 1000, part, at == 49)]);
        }
        for _ in 0..10 {
            peer.ack(net);
        }
        far::reply(&peer, Some(4), &want, 0, true);
        assert_eq!(given(&peer), [(1, 50_004), (1, 52_100)]);
    }
}

#[test]
fn ahead() {
    wire::run(Ahead, Some(stream::Side::Client));
}

fn cut(code: u8, size: u16) -> rfc::Frame<'static> {
    rfc::Frame::Reset {
        id: codec::Varint::ZERO.into(),
        code: code.into(),
        size: size.into(),
    }
}

struct Reset;

impl wire::Play for Reset {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::connect(net, far::params());
        peer.send(net, &[far::part(0, 0, b"half", false)]);
        peer.send(net, &[cut(5, 4)]);
        assert_eq!(far::frames(&peer).filter(|f| *f == cut(5, 0)).count(), 1);
        let starts = [1, 2, 3, 4, 5, 6, 7, 8].map(|index| far::part(index, 0, b"a", false));
        peer.send(net, &starts[..3]);
        peer.ack(net);
        let grant = rfc::Limit::Streams(stream::Dir::Bi, 9u8.into());
        assert!(far::frames(&peer).any(|f| f == rfc::Frame::Max(grant)));
        peer.send(net, &starts[3..]);
        assert!(net.drive.work.host.closed.is_empty());
        for index in 1..=8 {
            peer.send(net, &[far::part(index.into(), 1, b"b", true)]);
            far::reply(&peer, Some(index * 4), b"ab", 0, true);
        }
    }
}

#[test]
fn reset() {
    wire::run(Reset, Some(stream::Side::Client));
}

struct Stop;

impl wire::Play for Stop {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut params = far::params();
        params.stream = [4000; 3];
        let mut peer = far::connect(net, params);
        peer.ack(net);
        peer.send(net, &[far::part(0, 0, b"L64", true)]);
        far::reply(&peer, Some(0), &echo::answer(b"L64")[..4000], 0, false);
        peer.heard.clear();
        let id = codec::Varint::ZERO.into();
        let code = 9u8.into();
        peer.send(net, &[rfc::Frame::Stop { id, code }]);
        let packet = peer
            .heard
            .iter()
            .find(|p| p.frames().contains(&cut(9, 4000)))
            .expect("reset");
        let number = u8::try_from(packet.number).expect("number");
        peer.send(net, &[rfc::Frame::Raw(&[2, number, 0, 0, 0])]);
        for ms in [2, 100, 1000] {
            net.after(ms);
            peer.pass(net);
        }
        assert!(!far::frames(&peer).any(|f| matches!(f, rfc::Frame::Stream { .. })));
        assert!(net.drive.work.host.closed.is_empty());
    }
}

#[test]
fn stop() {
    wire::run(Stop, Some(stream::Side::Client));
}

struct Again;

impl wire::Play for Again {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use std::mem::take;
        let mut peer = far::connect(net, far::params());
        peer.ack(net);
        peer.send(net, &[far::part(0, 0, b"L8", true)]);
        far::reply(&peer, Some(0), &echo::answer(b"L8"), 0, true);
        let sent = take(&mut peer.heard);
        let lost = sent[1].number;
        let top = peer.seen.next() - 1;
        let ranges = [2, top as u8, 0, 1, (top - lost - 1) as u8, 0, 0];
        peer.send(net, &[rfc::Frame::Raw(&ranges)]);
        net.after(2);
        peer.pass(net);
        let data = |f: &rfc::Frame<'_>| matches!(f, rfc::Frame::Stream { .. });
        let want = sent[1].frames();
        assert!(want.iter().any(data));
        assert!(peer.heard.iter().all(|p| p.number > top));
        assert!(
            far::frames(&peer)
                .filter(data)
                .eq(want.into_iter().filter(data))
        );
    }
}

#[test]
fn again() {
    wire::run(Again, Some(stream::Side::Client));
}

struct Mixed;

impl wire::Play for Mixed {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::connect(net, far::params());
        let top = (peer.seen.next() - 1) as u8;
        let bytes = [2, top, 0, 0, top];
        let batch = [
            rfc::Frame::Raw(&bytes),
            far::part(0, 0, b"first", true),
            far::part(1, 0, b"other", true),
            rfc::Frame::Max(rfc::Limit::Data((1u32 << 21).into())),
            rfc::Frame::Ping,
            rfc::Frame::Datagram(b"last"),
        ];
        peer.send(net, &batch);
        net.after(25);
        peer.pass(net);
        far::reply(&peer, Some(0), b"first", 0, true);
        far::reply(&peer, Some(4), b"other", 0, true);
        let mut acks = far::frames(&peer).filter(|f| matches!(f, rfc::Frame::Ack(_)));
        assert!(acks.nth(1).is_none());
    }
}

#[test]
fn mixed() {
    wire::run(Mixed, Some(stream::Side::Client));
}

struct Window;

impl wire::Play for Window {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut params = far::params();
        params.mtu = 1200;
        let mut peer = far::connect(net, params);
        peer.ack(net);
        peer.send(net, &[far::part(0, 0, b"L64", true)]);
        net.after(2);
        peer.pass(net);
        assert_eq!(peer.heard.len(), 10);
        assert!(peer.heard.iter().all(|p| p.size == 1185));
        peer.heard.clear();
        peer.ack(net);
        assert!(
            far::frames(&peer)
                .any(|f| matches!(f, rfc::Frame::Stream { bytes, .. } if !bytes.is_empty()))
        );
    }
}

#[test]
fn window() {
    wire::run(Window, Some(stream::Side::Client));
}

struct Leak;
impl wire::Play for Leak {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::dial;
        let mut peer = dial(net, 0);
        let mut limit = 65_536;
        for index in 0..40 {
            use crate::common::far::id;
            let first = peer.heard.len();
            net.drive.work.host.odd.turns = 0;
            peer.send(net, &[far::part(index, 0, b"oddT", false)]);
            let end = rfc::Frame::Reset {
                id: id(stream::Side::Client, stream::Dir::Bi, index),
                code: 1u8.into(),
                size: 4096u16.into(),
            };
            assert!((index + 1) * 4096 <= limit, "stuck after {index} streams");
            peer.send(net, &[end]);
            for ring in net.drive.work.host.odd.rings.drain(..) {
                ring.wake();
            }
            peer.pass(net);
            peer.ack(net);
            for frame in peer.heard[first..].iter().flat_map(|p| p.frames()) {
                if let rfc::Frame::Max(rfc::Limit::Data(more)) = frame {
                    limit = more.get();
                }
            }
        }
        assert!(
            net.drive.work.host.closed.is_empty(),
            "{:?}",
            net.drive.work.host.closed
        );
    }
}

#[test]
fn leak() {
    wire::run(Leak, Some(stream::Side::Client));
}
