use crate::common::{cipher, far, rfc, rig, wire};
use dope_quic::{codec, stream};

fn new(index: u8, prior: u8, id: u64, token: u8) -> rfc::Frame<'static> {
    rfc::Frame::Issue {
        index: index.into(),
        prior: prior.into(),
        id: rfc::Cid::of(0, id),
        token: [token; 16],
    }
}

fn retire(index: u8) -> rfc::Frame<'static> {
    rfc::Frame::Retire(index.into())
}

/// IDs issued by our side, with their reset tokens checked
fn issued(peer: &far::Far) -> Vec<(u64, rfc::Cid)> {
    let ids = far::frames(peer).filter_map(|frame| match frame {
        rfc::Frame::Issue {
            index,
            prior,
            id,
            token,
        } => {
            assert_eq!(prior, codec::Varint::ZERO);
            assert_eq!(token, cipher::reset(b"private key", "host", &id));
            Some((index.get(), id))
        }
        _ => None,
    });
    ids.collect()
}

fn retired(peer: &far::Far) -> Vec<u64> {
    let all = far::frames(peer).filter_map(|frame| match frame {
        rfc::Frame::Retire(index) => Some(index.get()),
        _ => None,
    });
    all.collect()
}

/// the IDs retired in answer to these frames, and the ID the answer goes to
fn turn(
    net: &mut wire::Wire<'_, '_, '_>,
    peer: &mut far::Far,
    frames: &[rfc::Frame<'_>],
) -> (Vec<u64>, rfc::Cid) {
    use crate::common::{rfc::SHORT, wire::Sent};
    peer.heard.clear();
    let page = peer.seal(frames);
    peer.give(net, &page);
    net.pass();
    let sent = net.sent();
    let id = |sent: &Sent| rfc::Cid::new(&sent.bytes[1..SHORT]);
    let to = id(sent.first().expect("an answer"));
    for sent in &sent {
        assert_eq!(id(sent), to);
        peer.open(sent, net);
    }
    (retired(peer), to)
}

fn is_closed(net: &wire::Wire<'_, '_, '_>, peer: &far::Far, code: u8, name: &str) {
    let closes = far::frames(peer).filter_map(|frame| match frame {
        rfc::Frame::Close { app, code, .. } => Some((app, code.get())),
        _ => None,
    });
    assert!(closes.eq([(false, code.into())]), "{:?}", peer.heard);
    let [why] = &net.drive.work.host.closed[..] else {
        panic!("{:?}", net.drive.work.host.closed)
    };
    assert!(
        why.starts_with(&format!("Server Broken(Wire({name}, ")),
        "{why}"
    );
}

struct Own(u64);
impl wire::Play for Own {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut said = far::params();
        said.ids.most = self.0;
        let mut peer = far::guest(said, 0);
        peer.meet::<3>(net);
        let one = peer.end.to;
        let [(1, two)] = issued(&peer)[..] else {
            panic!("a second ID at once: {:?}", peer.heard)
        };
        assert_ne!(one, two);
        peer.ack(net);
        peer.heard.clear();
        peer.end.to = two;
        peer.send(net, &[retire(0)]);
        let [(2, three)] = issued(&peer)[..] else {
            panic!("a new one for the first: {:?}", peer.heard)
        };
        peer.heard.clear();
        peer.send(net, &[retire(0)]);
        assert!(issued(&peer).is_empty(), "the first is gone already");
        peer.send(net, &[retire(2)]);
        assert!(matches!(issued(&peer)[..], [(3, _)]), "{:?}", peer.heard);
        assert_eq!(net.drive.work.host.closed, [""; 0]);
        for gone in [one, three] {
            let page = [&[0x40], gone.as_ref(), &[7; 60]].concat();
            net.come(stream::Side::Server, rig::address(9), &page);
            net.pass();
            let [sent]: [_; 1] = net.sent().try_into().expect("a reset");
            assert_eq!(
                sent.bytes[26..],
                cipher::reset(b"private key", "host", &gone)
            );
        }
    }
}

#[test]
fn own() {
    for most in [2, 3] {
        wire::run(Own(most), Some(stream::Side::Client));
    }
}

/// retires an ID never issued, or the one the packet is sent to
struct Wrong(u8, bool);
impl wire::Play for Wrong {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::guest(far::params(), 0);
        peer.meet::<3>(net);
        let [(1, two)] = issued(&peer)[..] else {
            panic!("a second ID: {:?}", peer.heard)
        };
        if self.1 {
            peer.end.to = two;
        }
        peer.heard.clear();
        peer.send(net, &[retire(self.0)]);
        is_closed(net, &peer, 0xa, "Protocol");
    }
}

#[test]
fn wrong() {
    for (index, is_next) in [(99, false), (0, false), (1, true)] {
        wire::run(Wrong(index, is_next), Some(stream::Side::Client));
    }
}

struct Prior;
impl wire::Play for Prior {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        let id = |id| rfc::Cid::of(0, id);
        let steps = [
            (vec![new(1, 1, 11, 1)], vec![0], id(11)),
            (vec![new(4, 1, 14, 4), rfc::Frame::Ping], vec![], id(11)),
            (vec![new(4, 4, 14, 4)], vec![1], id(14)),
            (vec![new(2, 1, 12, 2)], vec![2], id(14)),
        ];
        for (frames, gone, to) in steps {
            if gone.is_empty() {
                let page = peer.seal(&frames);
                peer.give(net, &page);
                net.after(25);
            } else {
                assert_eq!(turn(net, &mut peer, &frames), (gone, to), "{frames:?}");
                continue;
            }
            let ask = far::part(0, 0, b"where", true);
            assert_eq!(turn(net, &mut peer, &[ask]), (gone, to), "{frames:?}");
        }
        assert_eq!(net.drive.work.host.closed, [""; 0]);
    }
}

#[test]
fn prior() {
    wire::run(Prior, Some(stream::Side::Client));
}

/// more IDs than the two we store
struct Many;
impl wire::Play for Many {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        peer.send(net, &[new(1, 0, 1, 1)]);
        assert_eq!(net.drive.work.host.closed, [""; 0]);
        peer.heard.clear();
        peer.send(net, &[new(2, 0, 2, 2)]);
        is_closed(net, &peer, 9, "Ids");
    }
}

/// each ID replaces the one before; retirements wait while nothing can be sent
struct Rush(u64, bool);
impl wire::Play for Rush {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::connect;
        const OWED: u64 = 256;
        let Self(count, is_shut) = self;
        let mut said = far::params();
        said.stream = [1 << 20; 3];
        let mut peer = connect(net, said);
        peer.ack(net);
        if is_shut {
            use crate::common::far::heard;
            peer.send(net, &[far::part(0, 0, b"L64", true)]);
            assert!(heard(&peer) > 10_000);
        }
        peer.heard.clear();
        let issue = |index: u64| rfc::Frame::Issue {
            index: codec::Varint::most(index),
            prior: codec::Varint::most(index),
            id: rfc::Cid::of(0, index),
            token: [index as u8; 16],
        };
        let all: Vec<_> = (1..=count).map(issue).collect();
        for part in all.chunks(30) {
            let page = peer.seal(part);
            peer.give(net, &page);
        }
        peer.pass(net);
        if count > OWED {
            return is_closed(net, &peer, 1, "Internal");
        }
        assert_eq!(retired(&peer).is_empty(), is_shut);
        peer.ack(net);
        peer.ack(net);
        assert_eq!(retired(&peer), (0..count).collect::<Vec<_>>());
        assert_eq!(net.drive.work.host.closed, [""; 0]);
    }
}

#[test]
fn many() {
    let side = Some(stream::Side::Client);
    wire::run(Many, side);
    for (count, is_shut) in [(4, false), (5, false), (5, true), (256, true), (257, true)] {
        wire::run(Rush(count, is_shut), side);
    }
}

/// a repeated frame is ignored, a reused ID or number with other values is an error
struct Copy(Option<rfc::Frame<'static>>);
impl wire::Play for Copy {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        for _ in 0..2 {
            peer.send(net, &[new(1, 0, 11, 1)]);
        }
        assert_eq!(net.drive.work.host.closed, [""; 0]);
        assert!(retired(&peer).is_empty());
        peer.heard.clear();
        if let Some(frame) = self.0 {
            peer.send(net, &[frame]);
            is_closed(net, &peer, 0xa, "Protocol");
        }
    }
}

/// a peer with an empty ID must not issue others
struct Bare;
impl wire::Play for Bare {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::{end::End, tls::client};
        let mut peer = far::guest(far::params(), 0);
        let own = rfc::Cid::default();
        let mut said = far::params();
        said.ids.own = Some(own);
        let (config, to) = (client(None).into(), 0x1234.into());
        peer.end = End::raw(&config, said.write(), to, own);
        peer.meet::<3>(net);
        peer.ack(net);
        peer.heard.clear();
        peer.send(net, &[new(1, 0, 11, 1)]);
        is_closed(net, &peer, 0xa, "Protocol");
    }
}

#[test]
fn copy() {
    let side = Some(stream::Side::Client);
    wire::run(Copy(None), side);
    let bent = [
        new(1, 0, 12, 1),
        new(1, 0, 11, 2),
        new(2, 0, 11, 1),
        new(2, 0, 0x9900, 0),
    ];
    for frame in bent {
        wire::run(Copy(Some(frame)), side);
    }
    wire::run(Bare, side);
}

/// a reset token is valid from its arrival until its ID is retired
struct Reset {
    more: Vec<rfc::Frame<'static>>,
    token: u8,
    counts: bool,
}

impl wire::Play for Reset {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut said = far::params();
        said.ids.reset = Some([7; 16]);
        let mut peer = far::Far::serve(said, net);
        peer.meet::<10>(net);
        peer.send(net, &[rfc::Frame::Done]);
        for frame in &self.more {
            use std::slice::from_ref;
            peer.send(net, from_ref(frame));
        }
        let mut page = vec![0x40; 42];
        page[26..].fill(self.token);
        peer.give(net, &page);
        net.pass();
        let want = if self.counts {
            &["Client Reset"][..]
        } else {
            &[]
        };
        assert_eq!(net.drive.work.host.closed, want, "{:?}", self.more);
    }
}

#[test]
fn reset() {
    let one = new(1, 0, 11, 5);
    let turned = new(1, 1, 11, 5);
    let next = new(2, 2, 12, 6);
    for (more, token, counts) in [
        (vec![], 7, true),
        (vec![], 5, false),
        (vec![one.clone()], 5, true),
        (vec![one.clone()], 7, true),
        (vec![one], 6, false),
        (vec![turned.clone()], 7, false),
        (vec![turned.clone()], 5, true),
        (vec![turned, next.clone()], 5, false),
        (vec![next], 6, true),
    ] {
        let case = Reset {
            more,
            token,
            counts,
        };
        wire::run(case, Some(stream::Side::Server));
    }
}

/// a worker's number leads each ID, packets for other workers are ignored
struct Lead(u16, u16);
impl wire::Play for Lead {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let Self(number, count) = self;
        let mut seen = Vec::new();
        for n in 0..4 {
            let mut peer = far::guest(far::params(), n);
            peer.meet::<3>(net);
            let ids = issued(&peer);
            for id in ids.into_iter().map(|(_, id)| id).chain([peer.end.to]) {
                let bytes = id.as_ref();
                assert_eq!(bytes.len(), 12);
                assert_eq!(bytes[..4], u32::from(number).to_be_bytes());
                assert!(!seen.contains(&id));
                seen.push(id);
            }
        }
        let before = net.drive.work.host.notes.tally;
        for other in [number, (number + 1) % count] {
            let id = rfc::Cid::of(other.into(), 7);
            let page = [&[0x40], id.as_ref(), &[7; 60]].concat();
            net.come(stream::Side::Server, rig::address(9), &page);
            net.pass();
            assert_eq!(net.sent().len(), usize::from(other == number));
        }
        let tally = net.drive.work.host.notes.tally;
        let strays = u64::from(count > 1);
        assert_eq!(tally.stray - before.stray, strays);
        assert_eq!(tally.resets - before.resets, 2 - strays);
    }
}

#[test]
fn worker() {
    use dope_quic::endpoint::Worker;
    assert_eq!((Worker::new(0, 0), Worker::new(3, 3)), (None, None));
    for (number, count) in [(0, 1), (1, 2), (6, 7), (47, 48), (65_534, u16::MAX)] {
        let worker = Worker::new(number, count).expect("one of them");
        let case = Lead(number, count);
        wire::worker(case, Some(stream::Side::Client), worker);
    }
}

#[test]
fn secret() {
    let id = rfc::Cid::of(1, 0x0102_0304_0506_0708);
    let want = [
        88, 158, 187, 219, 61, 62, 112, 158, 156, 184, 155, 125, 137, 216, 2, 228,
    ];
    assert_eq!(cipher::reset(b"secret", "one", &id), want);
    assert_ne!(cipher::reset(b"secret", "two", &id), want);
    assert_ne!(cipher::reset(b"other", "one", &id), want);
}
