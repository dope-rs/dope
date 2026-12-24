use crate::common::{far, rfc, rig, wire};
use dope_quic::{codec, stream};

fn edge(dice: &mut dope_test::Dice) -> codec::Varint {
    const EDGES: [u64; 7] = [0, 1, 4096, 65_536, 1 << 20, (1 << 60) - 1, (1 << 62) - 1];
    let value = match dice.roll(4) {
        0 => dice.pick(&EDGES) + dice.roll(3) as u64,
        1 => dice.roll(70_000) as u64,
        _ => dice.roll(16) as u64,
    };
    codec::Varint::most(value)
}

struct Storm(u64, wire::Harm);

impl wire::Play for Storm {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::wire::Noise;
        let Self(seed, harm) = self;
        let mut noise = Noise::new(seed);
        noise.harm = harm;
        let dice = &mut noise.dice;
        let (count, size, kb) = if matches!(harm, wire::Harm::Loss(_)) {
            noise.twice = dice.roll(20);
            noise.delay = 200 + dice.roll(20_000) as u64;
            noise.more = dice.roll(3000) as u64;
            (12, 6000, 60)
        } else {
            (8, 5000, 40)
        };
        let mut wants = Vec::new();
        for i in 0..1 + dice.roll(count) as u8 {
            use crate::common::echo::answer;
            let ask = match dice.roll(3) {
                0 => {
                    let n = 1 + dice.roll(size);
                    match harm {
                        wire::Harm::Loss(_) => vec![i; n],
                        _ => wire::fill(dice, n).collect(),
                    }
                }
                1 => format!("L{}", dice.roll(kb)).into_bytes(),
                _ if matches!(harm, wire::Harm::Loss(_)) => vec![b'a' + i],
                _ => vec![i],
            };
            wants.push(answer(&ask));
            net.drive.work.host.client.asks.push_back(ask);
        }
        let took = net.noise(&mut noise, 600_000, wants.len());
        let host = &mut net.drive.work.host;
        assert_eq!(
            host.answers.len(),
            wants.len(),
            "seed {seed} {harm:?}: {took} ms, opened {:?}, closed {:?}",
            host.opened,
            host.closed
        );
        match harm {
            wire::Harm::Loss(loss) if loss < 10 => {
                assert_eq!(host.opened, [1, 1], "seed {seed}");
                assert!(host.closed.is_empty(), "seed {seed}: {:?}", host.closed);
            }
            wire::Harm::Bent | wire::Harm::Copies => {
                assert!(
                    host.closed.iter().all(|line| line.ends_with("Late")),
                    "seed {seed}: {:?}",
                    host.closed
                );
            }
            wire::Harm::Loss(_) => {}
        }
        wants.sort();
        host.answers.sort();
        assert!(host.answers == wants, "seed {seed}: other bytes");
    }
}

fn storm(count: u64, harm: wire::Harm, keys: Option<u64>) {
    for seed in 0..count {
        let case = Storm(seed, harm);
        match keys {
            Some(limit) => wire::keys(case, [limit, u64::MAX], None),
            None => wire::run(case, None),
        }
    }
}

#[test]
fn bent() {
    storm(300, wire::Harm::Bent, None);
}

#[test]
fn copies() {
    storm(200, wire::Harm::Copies, None);
}

#[test]
fn none() {
    storm(50, wire::Harm::Loss(0), None);
}

#[test]
fn some() {
    storm(200, wire::Harm::Loss(5), None);
}

#[test]
fn much() {
    storm(400, wire::Harm::Loss(25), None);
}

#[test]
fn keys() {
    storm(200, wire::Harm::Loss(2), Some(200));
}

struct Junk<const BOTH: bool>;
impl<const BOTH: bool> wire::Play for Junk<BOTH> {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut dice = wire::dice(if BOTH { 7 } else { 17 });
        let mut heads = [[0x40; 9]; 2];
        let mut page = [0; 1452];
        for i in 0..if BOTH { 2000 } else { 400 } {
            if BOTH && i % 40 == 0 {
                net.drive.work.host.client.ask(&[i as u8; 100]);
            }
            for n in 0..50 {
                let end = if BOTH {
                    [stream::Side::Client, stream::Side::Server][dice.roll(2)]
                } else {
                    stream::Side::Server
                };
                let len = 1 + dice.roll(page.len());
                for byte in &mut page[..len] {
                    *byte = dice.roll(256) as u8;
                }
                let port = if BOTH {
                    if dice.is_hit(50) {
                        let count = len.min(9);
                        page[..count].copy_from_slice(&heads[end as usize][..count]);
                    }
                    100 + dice.roll(60_000) as u16
                } else {
                    let kind = (50 * i + n) % 4;
                    page[0] = page[0] & 63 | [0x40, 0xc0, 0xc0, 0][kind];
                    if matches!(kind, 1 | 2) {
                        page[1..5].copy_from_slice(&(kind as u32).to_be_bytes());
                    }
                    dice.roll(65535) as u16 + 1
                };
                net.come(end, rig::address(port), &page[..len]);
            }
            if BOTH {
                net.after(1);
            }
            net.pass();
            let mut resets = 0;
            for sent in net.sent() {
                let to = wire::other(sent.from);
                if BOTH && sent.to == wire::Wire::homes()[to as usize] {
                    if sent.bytes[0] & 0x80 == 0 {
                        heads[to as usize].copy_from_slice(&sent.bytes[..9]);
                    }
                    net.give(&sent);
                } else if BOTH {
                    assert!(sent.bytes.len() <= 600);
                    resets += usize::from(sent.bytes.len() == 42);
                } else {
                    let at = if sent.bytes[0] < 0x40 { 31 } else { 0 };
                    resets += usize::from(sent.bytes[at] < 128);
                }
            }
            assert!(resets <= 8);
        }
        if !BOTH {
            use crate::app::Echo;
            Echo.play(net);
            return;
        }
        net.until(5000, 50);
        assert_eq!(net.drive.work.host.answers.len(), 50);
        assert_eq!(net.drive.work.host.closed, [""; 0]);
    }
}

#[test]
fn junk() {
    wire::run(Junk::<true>, None);
    wire::run(Junk::<false>, Some(stream::Side::Client));
}

struct Frames {
    seed: u64,
}

fn frame<'a>(dice: &mut dope_test::Dice, data: &'a [u8]) -> rfc::Frame<'a> {
    use crate::common::rfc::Limit;
    use dope_quic::stream::{Dir, Id};
    let id = Id::from(edge(dice));
    let bytes = &data[..dice.roll(data.len())];
    let dir = dice.pick(&[Dir::Bi, Dir::Uni]);
    let (one, two) = (edge(dice), edge(dice));
    match dice.roll(20) {
        0 => rfc::Frame::Ping,
        1 => rfc::Frame::Padding,
        2 => rfc::Frame::Reset {
            id,
            code: one,
            size: two,
        },
        3 => rfc::Frame::Stop { id, code: one },
        4 => rfc::Frame::Max(Limit::Data(one)),
        5 => rfc::Frame::Max(Limit::Stream(id, one)),
        6 => rfc::Frame::Max(Limit::Streams(dir, codec::Varint::most(one.get() & 0xffff))),
        7 => rfc::Frame::Blocked(Limit::Stream(id, one)),
        8 => rfc::Frame::Issue {
            index: one.max(two),
            prior: one.min(two),
            id: (dice.roll(1 << 40) as u64).into(),
            token: [dice.roll(256) as u8; 16],
        },
        9 => rfc::Frame::Retire(one),
        10 => rfc::Frame::Ask([dice.roll(256) as u8; 8]),
        11 => rfc::Frame::Answer([dice.roll(256) as u8; 8]),
        12 => rfc::Frame::Datagram(bytes),
        13 if dice.is_hit(20) => rfc::Frame::Close {
            app: dice.is_hit(50),
            code: one,
            reason: bytes,
        },
        14 if dice.is_hit(10) => rfc::Frame::Crypto { offset: one, bytes },
        _ => rfc::Frame::Stream {
            id,
            offset: two,
            bytes,
            fin: dice.is_hit(20),
        },
    }
}

impl wire::Play for Frames {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let seed = self.seed;
        let mut dice = wire::dice(seed);
        let data = [0; 200].map(|_| dice.roll(256) as u8);
        let mut peer = far::Far::client(far::params(), 0);
        peer.from = rig::address(9);
        let mut asked = 0;
        for i in 0..80 {
            if i % 10 == 0 {
                asked += 1;
                net.drive.work.host.client.ask(&[i; 50]);
            }
            if i < 8 {
                peer.shake(net);
            } else if peer.ready.is_some() {
                let mut frames = Vec::new();
                for _ in 0..1 + dice.roll(5) {
                    frames.push(frame(&mut dice, &data));
                }
                let mut bytes = peer.seal(&frames);
                if dice.is_hit(10) {
                    let count = 1 + dice.roll(60);
                    let junk: Vec<_> = wire::fill(&mut dice, count).collect();
                    bytes = peer.raw(&junk);
                }
                peer.give(net, &bytes);
            }
            net.after(5);
            net.pass();
            for sent in net.sent() {
                if sent.to == peer.from {
                    if sent.bytes.len() != 42 {
                        peer.open(&sent, net);
                    }
                } else {
                    net.give(&sent);
                }
            }
        }
        net.until(5000, asked);
        let host = &net.drive.work.host;
        assert_eq!(host.answers.len(), asked, "seed {seed} {:?}", host.closed);
        assert!(host.closed.len() <= 1, "seed {seed} {:?}", host.closed);
    }
}

#[test]
fn frames() {
    for seed in 0..500 {
        wire::run(Frames { seed }, None);
    }
}

struct Acks {
    seed: u64,
}

impl wire::Play for Acks {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::connect;
        let seed = self.seed;
        let mut dice = wire::dice(seed);
        let mut peer = connect(net, far::params());
        peer.send(net, &[far::part(0, 0, b"L256", true)]);
        let mut wrong = false;
        for _ in 0..100 {
            use crate::common::rfc::Ack;
            net.after(dice.roll(30) as u64);
            let next = peer.seen.next();
            let mut top = (next - 1).saturating_sub(dice.roll(20) as u64);
            if dice.is_hit(1) {
                wrong = true;
                top = next + 40 + dice.roll(100) as u64;
            }
            let delay = dice.roll(1 << 20) as u64;
            let mut low = top - dice.roll(top.min(10) as usize + 1) as u64;
            let mut runs: Vec<_> = Some(low..top + 1).into_iter().collect();
            for _ in 0..dice.roll(10) {
                let (gap, more) = (dice.roll(5) as u64, dice.roll(5) as u64);
                let Some(start) = low.checked_sub(gap + 2 + more) else {
                    break;
                };
                runs.push(start..start + more + 1);
                low = start;
            }
            let ack = rfc::Frame::Ack(Ack { delay, runs });
            peer.heard.clear();
            peer.send(net, &[ack]);
            assert!(peer.heard.len() <= 40, "seed {seed}: {}", peer.heard.len());
            let closed = far::frames(&peer).any(|f| matches!(f, rfc::Frame::Close { .. }));
            assert_eq!(closed, wrong, "seed {seed}");
            if closed {
                assert!(net.drive.work.host.closed[0].contains("Protocol"));
                return;
            }
        }
        assert_eq!(net.drive.work.host.closed, [""; 0], "seed {seed}");
    }
}

#[test]
fn acks() {
    for seed in 0..200 {
        wire::run(Acks { seed }, Some(stream::Side::Client));
    }
}

struct Pieces {
    seed: u64,
}

impl wire::Play for Pieces {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::cipher::first;
        use dope_tls::rustls::Side;
        let mut dice = wire::dice(self.seed);
        let mut peer = far::Far::client(far::params(), 0);
        peer.from = rig::address(9);
        let keys = first(&peer.end.to, Side::Client).local;
        let keys = (&*keys.header, &*keys.packet);
        let mut hello = Vec::new();
        for page in peer.end.hello(net.now) {
            use crate::common::{cipher, rfc::Head};
            let Head::Long { body, .. } = Head::read(&page) else {
                panic!("hello")
            };
            let open = cipher::open(keys, &page, body.start, 0).expect("open");
            for frame in rfc::Frame::all(&open.frames) {
                if let rfc::Frame::Crypto { bytes, .. } = frame {
                    hello.extend_from_slice(bytes);
                }
            }
        }
        let harm = dice.roll(3);
        for number in 0u32..40 {
            use crate::common::far::initial;
            const ROOM: usize = 1100;
            let mut body = Vec::new();
            for _ in 0..1 + dice.roll(4) {
                let start = dice.roll(hello.len());
                let end = (start + 1 + dice.roll(600)).min(hello.len());
                let mut bytes = hello[start..end].to_vec();
                if harm == 1 && dice.is_hit(5) {
                    bytes[0] ^= 1 << dice.roll(8);
                }
                let offset = (start as u32).into();
                let bytes = &bytes[..];
                if body.len() + 8 + bytes.len() <= ROOM {
                    rfc::Frame::Crypto { offset, bytes }.write(&mut body);
                }
            }
            let page = initial(&peer, number, &[rfc::Frame::Raw(&body)]);
            peer.give(net, &page);
            net.after(5);
            net.pass();
            for sent in net.sent() {
                if sent.to != peer.from {
                    net.give(&sent);
                }
            }
        }
        net.drive.work.host.client.ask(b"after");
        net.until(5000, 1);
        assert_eq!(
            net.drive.work.host.answers,
            [b"after"],
            "seed {}",
            self.seed
        );
    }
}

#[test]
fn pieces() {
    for seed in 0..200 {
        wire::run(Pieces { seed }, None);
    }
}

struct Flood;
impl wire::Play for Flood {
    const MEMORY: usize = 4 << 20;

    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::Far::client(far::params(), 0);
        let hello = peer.end.hello(net.now);
        let mut answers = 0;
        let mut retries = 0;
        for turn in 0..200u16 {
            for i in 0..25u16 {
                let mut page = hello[0].clone();
                let number = u32::from(turn) * 25 + u32::from(i);
                page[6..10].copy_from_slice(&number.to_be_bytes());
                let from = rig::address(1000 + turn * 25 + i);
                net.come(stream::Side::Server, from, &page);
            }
            if turn == 100 {
                net.drive.work.host.client.ask(b"real");
            }
            net.after(1);
            net.pass();
            for sent in net.sent() {
                if sent.to == wire::Wire::homes()[wire::other(sent.from) as usize] {
                    net.give(&sent);
                } else if sent.bytes[0] & 0x30 == 0x30 {
                    retries += 1;
                } else {
                    answers += 1;
                }
            }
            assert!(
                turn < 120 || net.drive.work.host.answers.len() == 1,
                "{turn}"
            );
        }
        assert!(answers <= 70, "{answers}");
        assert!(retries >= 4900, "{retries}");
    }
}

#[test]
fn flood() {
    wire::run(Flood, None);
}

struct Gaps;
impl wire::Play for Gaps {
    const MEMORY: usize = 2 << 20;

    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut all = Vec::new();
        for n in 0..50 {
            use crate::common::far::guest;
            let mut peer = guest(far::params(), n);
            peer.meet::<4>(net);
            peer.heard.clear();
            all.push(peer);
        }
        let bytes = [7; 1000];
        let mut taken = 0;
        for peer in &mut all {
            for index in 0..8 {
                for offset in [1u32, 1001, 2001, 3001] {
                    peer.send(net, &[far::part(index, offset, &bytes, false)]);
                }
            }
            net.after(30);
            peer.pass(net);
            let last = far::frames(peer).filter_map(|frame| match frame {
                rfc::Frame::Ack(ack) => Some(ack),
                _ => None,
            });
            let runs = last.last().map_or(0, |ack| {
                ack.runs.iter().map(|run| run.end - run.start).sum::<u64>()
            });
            taken += runs;
        }
        assert!(taken < 1100, "{taken} packets of 1,000 bytes were kept");
        assert!(taken > 900, "{taken}");
    }
}

#[test]
fn gaps() {
    wire::run(Gaps, Some(stream::Side::Client));
}
