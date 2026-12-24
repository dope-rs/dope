use crate::{
    common::{far, rfc, wire},
    path::pace,
};
use dope_quic::{codec, stream};
use std::{collections, mem, ops, slice};

/// parameters that keep every packet at 1200 bytes
fn slim() -> rfc::Params {
    rfc::Params {
        mtu: 1200,
        ..far::params()
    }
}

/// a peer that has acknowledged everything so far
fn begin(net: &mut wire::Wire<'_, '_, '_>, said: rfc::Params) -> far::Far {
    use crate::common::far::connect;
    let mut peer = connect(net, said);
    peer.ack(net);
    peer.heard.clear();
    peer
}

/// sends an ACK for these ranges, highest first
fn ack(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far, runs: &[ops::Range<u64>]) {
    use crate::common::rfc::Ack;
    let runs = runs.to_vec();
    peer.heard.clear();
    peer.send(net, &[rfc::Frame::Ack(Ack { delay: 0, runs })]);
}

fn number(packet: &far::Heard) -> ops::Range<u64> {
    packet.number..packet.number + 1
}

/// frames to be resent, without those of reset streams
fn kept<'a>(packets: &'a [far::Heard], gone: &[u64]) -> Vec<rfc::Frame<'a>> {
    let mut all: Vec<_> = packets.iter().flat_map(far::Heard::frames).collect();
    all.retain(|frame| match frame {
        rfc::Frame::Stream { id, .. } => !gone.contains(&u64::from(*id)),
        rfc::Frame::Reset { .. }
        | rfc::Frame::Stop { .. }
        | rfc::Frame::Max(_)
        | rfc::Frame::Issue { .. }
        | rfc::Frame::Retire(_)
        | rfc::Frame::Done => true,
        _ => false,
    });
    all
}

/// all frames except ACK and padding
fn told(packets: &[far::Heard]) -> Vec<rfc::Frame<'_>> {
    let mut all: Vec<_> = packets.iter().flat_map(far::Heard::frames).collect();
    all.retain(|frame| !matches!(frame, rfc::Frame::Ack(_) | rfc::Frame::Padding));
    all
}

struct Holes;
impl wire::Play for Holes {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::heard;
        let mut peer = begin(net, slim());
        peer.send(net, &[far::part(0, 0, b"L64", true)]);
        let next = heard(&peer) as u64;
        let mut sent = mem::take(&mut peer.heard);
        assert_eq!(sent.len(), 10);
        let first = sent[0].number;
        ack(
            net,
            &mut peer,
            &[first + 7..first + 10, first + 2..first + 5],
        );
        sent.retain(|packet| [0, 1, 5, 6].contains(&(packet.number - first)));
        assert_eq!(told(&peer.heard[..4]), kept(&sent, &[]));
        let news = told(&peer.heard[4..]);
        assert!(
            matches!(news[0], rfc::Frame::Stream { offset, .. } if offset.get() == next),
            "the stream goes on behind them"
        );
    }
}

#[test]
fn holes() {
    wire::run(Holes, Some(stream::Side::Client));
}

/// ten packets, ten microseconds apart, one stream each
fn ten(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far) -> Vec<far::Heard> {
    for index in 0..10 {
        if index != 0 {
            pace::later(net, 10_000);
        }
        peer.send(net, &[far::part(index, 0, &[index as u8; 9], true)]);
    }
    let sent = mem::take(&mut peer.heard);
    assert_eq!(sent.len(), 10);
    sent
}

struct Third;
impl wire::Play for Third {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = begin(net, slim());
        let start = net.now.ns();
        let sent = ten(net, &mut peer);
        let one = [number(&sent[7])];
        ack(net, &mut peer, &one);
        assert_eq!(told(&peer.heard), kept(&sent[..5], &[]));
        for n in [5, 6] {
            let due = start + 10_000 * n as u64 + 1_000_000;
            net.now = dope_test::Clock::at(due - 1);
            ack(net, &mut peer, &one);
            assert_eq!(told(&peer.heard), []);
            net.now = dope_test::Clock::at(due);
            ack(net, &mut peer, &one);
            assert_eq!(told(&peer.heard), kept(&sent[n..=n], &[]));
        }
        pace::later(net, 20_000_000);
        ack(net, &mut peer, &one);
        assert_eq!(
            told(&peer.heard),
            [],
            "what went behind 7 is not lost by its ACK"
        );
    }
}

#[test]
fn third() {
    wire::run(Third, Some(stream::Side::Client));
}

struct Late;
impl wire::Play for Late {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::path::pace::apart;
        use dope::timer::Span;
        const TRIP: u64 = 80_000_000;
        let (mut peer, trip) = apart(net, slim(), TRIP);
        assert_eq!(trip.loss(), 90_000_000);
        let start = net.now.ns();
        peer.send(net, &[far::part(0, 0, b"first", true)]);
        net.after(1);
        peer.send(net, &[far::part(1, 0, b"other", true)]);
        let sent = mem::take(&mut peer.heard);
        pace::later(net, TRIP);
        ack(net, &mut peer, &[number(&sent[1])]);
        assert_eq!(told(&peer.heard), []);
        assert_eq!(net.rest, Span::ms(9));
        net.now = dope_test::Clock::at(start + 89_999_999);
        peer.pass(net);
        assert_eq!(told(&peer.heard), []);
        net.now = dope_test::Clock::at(start + 90_000_000);
        peer.pass(net);
        assert_eq!(told(&peer.heard), kept(&sent[..1], &[]));
    }
}

#[test]
fn late() {
    wire::run(Late, Some(stream::Side::Client));
}

struct Long;
impl wire::Play for Long {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::path::pace::{flood, more};
        let (mut peer, _) = flood(net, 0);
        let mut window = 10;
        let mut flight = more(net, &mut peer, &[rfc::Frame::Padding]);
        while flight.len() < 20_000 {
            window += flight.len();
            pace::later(net, 1_000);
            flight = more(net, &mut peer, &[pace::ack(&flight)]);
            assert!(
                (flight.len()..flight.len() + 21).contains(&window),
                "{window}"
            );
        }
        let mut count = flight.len();
        for two in flight.chunks(2) {
            (window, count) = (window + 2, count - 2);
            let new = more(net, &mut peer, &[pace::ack(two)]);
            let is_mail = |frame: &rfc::Frame<'_>| matches!(frame, rfc::Frame::Datagram(_));
            assert!(
                told(&peer.heard).iter().all(is_mail),
                "nothing of it is lost"
            );
            if !new.is_empty() {
                assert_eq!(count + new.len(), window);
                return;
            }
        }
    }
}

#[test]
fn long() {
    wire::run(Long, Some(stream::Side::Server));
}

struct Storm(u64);
impl wire::Play for Storm {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::path::pace::Trip;
        use std::collections::BTreeMap;
        let mut dice = wire::dice(self.0);
        let mut peer = begin(net, slim());
        let mut trip = Trip::new();
        for _ in 0..3 {
            trip.hear(1, 0);
        }
        let mut book = BTreeMap::new();
        let mut ours = collections::BTreeSet::new();
        let (mut top, mut index, mut last) = (0, 0, net.now.ns());
        let said = |packet: &far::Heard| {
            let mut bytes = Vec::new();
            for frame in kept(slice::from_ref(packet), &[]) {
                frame.write(&mut bytes);
            }
            bytes
        };
        for turn in 0..1_000 {
            let now = net.now.ns();
            if book.is_empty() || now - last > 15_000_000 || book.len() < 16 && dice.roll(5) < 3 {
                peer.heard.clear();
                peer.send(net, &[far::part(index, 0, &[turn as u8; 9], true)]);
                index += 1;
                last = now;
                for packet in &peer.heard {
                    ours.insert(packet.number);
                    book.insert(packet.number, (now, said(packet)));
                }
                continue;
            }
            if dice.roll(2) == 0 {
                pace::later(net, dice.roll(40) as u64 * 25_000);
            }
            let now = net.now.ns();
            let end = peer.seen.next().saturating_sub(dice.roll(8) as u64);
            let low = end.saturating_sub(1 + dice.roll(6) as u64);
            let mut runs = Vec::<ops::Range<u64>>::new();
            for number in (low..end).rev().filter(|number| ours.contains(number)) {
                match runs.last_mut() {
                    Some(run) if run.start == number + 1 => run.start = number,
                    _ => runs.push(number..number + 1),
                }
            }
            let Some(end) = runs.first().map(|run| run.end) else {
                continue;
            };
            if let Some((at, _)) = book.get(&(end - 1)) {
                trip.hear(((now - at) / 1000).max(1), 0);
            }
            if book
                .first_key_value()
                .is_some_and(|(first, _)| *first < end)
            {
                top = top.max(end);
            }
            book.retain(|number, _| !(low..end).contains(number));
            let before = now.saturating_sub(trip.loss());
            let is_lost = |number: &u64, (at, _): &mut (u64, Vec<u8>)| {
                *number < top && (top - number > 3 || *at <= before)
            };
            let lost: Vec<_> = book
                .extract_if(.., is_lost)
                .map(|(_, (_, said))| said)
                .collect();
            ack(net, &mut peer, &runs);
            let again: Vec<_> = peer.heard.iter().map(said).collect();
            assert_eq!(again, lost, "seed {}, turn {turn}", self.0);
            for packet in &peer.heard {
                last = now;
                ours.insert(packet.number);
                book.insert(packet.number, (now, said(packet)));
            }
        }
        assert_eq!(net.drive.work.host.closed, [""; 0]);
    }
}

#[test]
fn storm() {
    for seed in 0..20 {
        wire::run(Storm(seed), Some(stream::Side::Client));
    }
}

/// makes all of these lost by acknowledging four later packets
fn lose(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far) -> Vec<far::Heard> {
    let sent = mem::take(&mut peer.heard);
    let first = peer.seen.next();
    for _ in 0..4 {
        net.drive.work.host.mode.mail = 1;
        peer.send(net, &[rfc::Frame::Padding]);
    }
    let last = peer.seen.next();
    assert_eq!(last - first, 4);
    ack(net, peer, slice::from_ref(&(first..last)));
    sent
}

struct Kinds;
impl Kinds {
    /// requests that make us send every frame type, one round of losses per row
    fn asks<'a>() -> Vec<Vec<rfc::Frame<'a>>> {
        use crate::common::rfc::Cid;
        let way = |index| rfc::Frame::Stream {
            id: far::id(stream::Side::Client, stream::Dir::Uni, index),
            offset: codec::Varint::ZERO,
            bytes: b"one way",
            fin: true,
        };
        let id = |index| far::id(stream::Side::Client, stream::Dir::Bi, index);
        let stop = rfc::Frame::Stop {
            id: id(1),
            code: 9u8.into(),
        };
        let issue = rfc::Frame::Issue {
            index: 1u8.into(),
            prior: codec::Varint::ZERO,
            id: Cid::of(0, 0x9901),
            token: [7; 16],
        };
        let last = rfc::Frame::Issue {
            index: 2u8.into(),
            prior: 1u8.into(),
            id: Cid::of(0, 0x9902),
            token: [8; 16],
        };
        let part = |at| far::part(3, at, &[7; 1000], false);
        vec![
            vec![
                far::part(0, 0, b"short", true),
                far::part(1, 0, b"longer than ten", true),
            ],
            vec![far::part(2, 0, b"oddT", false), stop],
            vec![way(0), way(1)],
            vec![part(0)],
            vec![part(1000)],
            vec![part(2000)],
            vec![
                far::part(4, 0, b"more", true),
                far::part(5, 0, b"more", true),
            ],
            vec![
                far::part(6, 0, &[1; 20], true),
                far::part(7, 0, &[1; 20], true),
            ],
            vec![issue, last, rfc::Frame::Ask([3; 8])],
            vec![rfc::Frame::Padding],
        ]
    }

    /// unidirectional streams until MAX_DATA is sent
    fn fill(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far) {
        for index in 2..64 {
            use crate::common::{far::frames, rfc::Limit};
            let id = far::id(stream::Side::Client, stream::Dir::Uni, index);
            let (offset, bytes, fin) = (codec::Varint::ZERO, &[0; 1100][..], true);
            peer.send(
                net,
                &[rfc::Frame::Stream {
                    id,
                    offset,
                    bytes,
                    fin,
                }],
            );
            let is_told = |frame| matches!(frame, rfc::Frame::Max(Limit::Data(_)));
            if frames(peer).any(is_told) {
                return;
            }
            peer.ack(net);
            peer.heard.clear();
        }
        panic!("MAX_DATA did not come")
    }
}

impl wire::Play for Kinds {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut said = slim();
        said.stream = [10; 3];
        said.data = 40;
        let mut peer = far::Far::client(said, 0);
        peer.meet::<10>(net);
        let mut seen = collections::BTreeSet::new();
        for asks in [Vec::new()].into_iter().chain(Self::asks()) {
            if let [rfc::Frame::Padding] = asks[..] {
                Self::fill(net, &mut peer);
            } else if !asks.is_empty() {
                net.drive.work.host.mode.mail = 1;
                let page = peer.seal(&asks);
                peer.give(net, &page);
                peer.pass(net);
            }
            let sent = lose(net, &mut peer);
            let is_mail = |frame: &rfc::Frame<'_>| matches!(frame, rfc::Frame::Datagram(_));
            let mut again = told(&peer.heard);
            again.retain(|frame| !is_mail(frame));
            assert_eq!(again, kept(&sent, &[]), "{asks:?}");
            for frame in sent.iter().flat_map(far::Heard::frames) {
                let name = format!("{frame:?}");
                let end = name.find(['{', '[']).unwrap_or(name.len());
                seen.insert(name[..end].trim_end_matches(['(', ' ']).to_owned());
            }
            peer.ack(net);
            peer.heard.clear();
        }
        let want = [
            "Ack(Ack",
            "Answer",
            "Blocked(Data(Varint(40)))",
            "Datagram",
            "Done",
            "Issue",
            "Padding",
            "Reset",
            "Stop",
            "Stream",
        ];
        assert!(want.iter().all(|name| seen.contains(*name)), "{seen:?}");
        for name in [
            "Blocked(Stream",
            "Max(Data",
            "Max(Stream(",
            "Max(Streams(Bi",
            "Max(Streams(Uni",
            "Retire",
        ] {
            assert!(
                seen.iter().any(|seen| seen.starts_with(name)),
                "{name}: {seen:?}"
            );
        }
    }
}

#[test]
fn kinds() {
    wire::run(Kinds, Some(stream::Side::Client));
}

struct Gone;
impl wire::Play for Gone {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut said = slim();
        said.stream = [500; 3];
        let mut peer = begin(net, said);
        peer.send(
            net,
            &[
                far::part(0, 0, b"L1", true),
                far::part(1, 0, b"whole", true),
            ],
        );
        assert_eq!(kept(&peer.heard, &[]).len(), 2);
        let (id, code) = (codec::Varint::ZERO.into(), 9u8.into());
        peer.send(net, &[rfc::Frame::Stop { id, code }]);
        let sent = lose(net, &mut peer);
        let again = told(&peer.heard);
        assert_eq!(again, kept(&sent, &[0]));
        assert_eq!(again[0], far::part(1, 0, b"whole", true));
        assert!(matches!(again[1], rfc::Frame::Reset { .. }));
    }
}

#[test]
fn gone() {
    wire::run(Gone, Some(stream::Side::Client));
}

/// refuses packets as too large, returns them decrypted
fn refuse(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far) -> Vec<far::Heard> {
    peer.heard.clear();
    while let Some(batch) = net.refuse(stream::Side::Server) {
        for (_, bytes) in batch.packets {
            use crate::common::wire::Sent;
            let (from, to) = (stream::Side::Server, batch.to);
            peer.open(&Sent { from, to, bytes }, net);
        }
    }
    mem::take(&mut peer.heard)
}

/// splits the frames of a lost packet: those that fit in `room`, and the rest
fn sift<'a>(packet: &'a far::Heard, gone: &[u64], mut room: usize) -> [Vec<rfc::Frame<'a>>; 2] {
    let (mut first, mut rest) = (Vec::new(), Vec::new());
    let mut bytes = &packet.bytes[..];
    while !bytes.is_empty() {
        let left = bytes.len();
        let frame = rfc::Frame::read(&mut bytes);
        let size = left - bytes.len();
        let one = slice::from_ref(&frame);
        let is_kept = match one {
            [rfc::Frame::Stream { id, .. }] => !gone.contains(&u64::from(*id)),
            _ => matches!(
                one,
                [rfc::Frame::Max(_) | rfc::Frame::Reset { .. } | rfc::Frame::Stop { .. }]
            ),
        };
        if !is_kept {
            continue;
        }
        if !rest.is_empty() {
            rest.push(frame);
            continue;
        }
        if size <= room {
            room -= size;
            first.push(frame);
            continue;
        }
        let rfc::Frame::Stream {
            id,
            offset,
            bytes: data,
            fin,
        } = frame
        else {
            rest.push(frame);
            continue;
        };
        let head = 1 + codec::Varint::from(id).size();
        let head = head + if offset.get() == 0 { 0 } else { offset.size() };
        let space = room.saturating_sub(head);
        let count = if space <= 32 {
            0
        } else {
            fit(space).min(data.len())
        };
        if count == data.len() {
            first.push(rfc::Frame::Stream {
                id,
                offset,
                bytes: data,
                fin,
            });
            room = 0;
            continue;
        }
        if count != 0 {
            let bytes = &data[..count];
            first.push(rfc::Frame::Stream {
                id,
                offset,
                bytes,
                fin: false,
            });
        }
        let offset = codec::Varint::new(offset.get() + count as u64).expect("offset");
        let bytes = &data[count..];
        rest.push(rfc::Frame::Stream {
            id,
            offset,
            bytes,
            fin,
        });
    }
    [first, rest]
}

/// largest length that fits in `room` together with its length prefix
fn fit(room: usize) -> usize {
    let count = room.saturating_sub(2);
    if count < 64 {
        (room - 1).min(63)
    } else {
        count
    }
}

/// every refused packet is resent in any order, split over two packets if needed
fn pieces(
    net: &mut wire::Wire<'_, '_, '_>,
    peer: &mut far::Far,
    sent: &[far::Heard],
    gone: &[u64],
) {
    let mut want: Vec<_> = sent.iter().map(|packet| sift(packet, gone, 1152)).collect();
    want.retain(|[first, _]| !first.is_empty());
    let mut rest = Vec::new();
    for _ in 0..100 {
        peer.pass(net);
        let heard = mem::take(&mut peer.heard);
        for packet in &heard {
            assert!(packet.size <= 1200, "{}", packet.size);
            let frames = told(slice::from_ref(packet));
            if rest.is_empty() {
                let at = want.iter().position(|[first, _]| frames.starts_with(first));
                let Some(at) = at else {
                    assert!(want.is_empty(), "{:?} is no piece", brief(&frames));
                    return;
                };
                [_, rest] = want.swap_remove(at);
            } else {
                assert!(
                    frames.starts_with(&rest),
                    "{:?} for {:?}",
                    brief(&frames),
                    brief(&rest)
                );
                rest.clear();
            }
        }
        if want.is_empty() && rest.is_empty() {
            return;
        }
        let numbers: Vec<_> = heard.iter().map(|packet| packet.number).collect();
        if numbers.is_empty() {
            net.after(1);
        } else {
            let page = peer.seal(&[pace::ack(&numbers)]);
            peer.give(net, &page);
        }
    }
    panic!("{} packets are missing", want.len());
}

struct Cut;
impl wire::Play for Cut {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = begin(net, far::params());
        let ask = peer.seal(&[far::part(0, 0, b"L64", true)]);
        peer.give(net, &ask);
        net.pass();
        let sent = refuse(net, &mut peer);
        assert!(sent.len() >= 8 && sent.iter().all(|packet| packet.size > 1400));
        let [first, rest] = sift(&sent[1], &[], 1152);
        let sizes = [&first, &rest].map(|frames| match frames[..] {
            [rfc::Frame::Stream { bytes, .. }] => bytes.len(),
            _ => 0,
        });
        assert_eq!(sizes[0], 1152 - 1 - 1 - 2 - 2);
        assert!(sizes[1] > 200);
        pieces(net, &mut peer, &sent, &[]);
    }
}

#[test]
fn cut() {
    wire::run(Cut, Some(stream::Side::Client));
}

/// after the first frame there is room for the second header and this many bytes
struct Small(usize);
impl wire::Play for Small {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = begin(net, far::params());
        let (one, two) = (vec![1; 1152 - 4 - 2 - self.0], [2; 200]);
        let page = peer.seal(&[far::part(0, 0, &one, true), far::part(1, 0, &two, true)]);
        peer.give(net, &page);
        net.pass();
        let sent = refuse(net, &mut peer);
        assert_eq!(kept(&sent, &[]).len(), 2);
        let pages = [&sent[0]].map(|packet| sift(packet, &[], 1152));
        let [[first, rest]] = &pages;
        let whole = [far::part(1, 0, &two, true)];
        if self.0 <= 32 {
            assert_eq!((first.len(), &rest[..]), (1, &whole[..]));
        } else {
            let (head, tail) = two.split_at(fit(self.0));
            assert_eq!(first[1], far::part(1, 0, head, false));
            let from = head.len() as u32;
            assert_eq!(rest[..], [far::part(1, from, tail, true)]);
        }
        pieces(net, &mut peer, &sent, &[]);
    }
}

#[test]
fn small() {
    for space in 0..66 {
        wire::run(Small(space), Some(stream::Side::Client));
    }
}

struct Narrow(u64);
impl Narrow {
    const MOST: [usize; 3] = [60, 300, 1100];
}

impl wire::Play for Narrow {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut dice = wire::dice(self.0);
        let mut peer = begin(net, far::params());
        let mut asks = Vec::new();
        for index in 0..8 {
            let bytes = vec![index as u8; 1 + dice.roll(Self::MOST[self.0 as usize % 3])];
            asks.push((index, if index == 3 { b"L20".to_vec() } else { bytes }));
        }
        for (index, bytes) in &asks {
            let page = peer.seal(&[far::part(*index, 0, bytes, true)]);
            peer.give(net, &page);
        }
        net.pass();
        let mut gone = Vec::new();
        if dice.roll(2) == 0 {
            gone.push(12);
            let id = far::id(stream::Side::Client, stream::Dir::Bi, 3);
            let page = peer.seal(&[rfc::Frame::Stop {
                id,
                code: 9u8.into(),
            }]);
            peer.give(net, &page);
        }
        let sent = refuse(net, &mut peer);
        pieces(net, &mut peer, &sent, &gone);
        assert_eq!(net.drive.work.host.closed, [""; 0]);
    }
}

#[test]
fn narrow() {
    for seed in 0..300 {
        wire::run(Narrow(seed), Some(stream::Side::Client));
    }
}

/// frames as text, without their data
fn brief(frames: &[rfc::Frame<'_>]) -> Vec<String> {
    let brief = |frame: &rfc::Frame<'_>| match frame {
        rfc::Frame::Stream {
            id,
            offset,
            bytes,
            fin,
        } => {
            format!("{} {}+{} {fin}", u64::from(*id), offset.get(), bytes.len())
        }
        frame => format!("{frame:?}"),
    };
    frames.iter().map(brief).collect()
}
