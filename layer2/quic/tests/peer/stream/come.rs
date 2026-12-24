use crate::common::{echo, far, rfc, wire};
use dope::timer;
use dope_quic::stream;
use std::{collections, ops};

/// effect of a frame from the peer
#[derive(Clone, Copy, Debug)]
pub(super) enum Want {
    /// a turn with this input, and whether it ends there
    Turn(&'static [u8], bool),
    /// acknowledged, without a turn
    Kept,
    /// not acknowledged
    Lost,
    /// the connection closes with this error
    Ends(&'static str, u64),
}

pub(super) struct Step {
    pub(super) says: rfc::Frame<'static>,
    /// bytes the app reads in its turn
    pub(super) takes: usize,
    pub(super) want: Want,
}

pub(super) struct Run(pub(super) Vec<Step>);

impl wire::Play for Run {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        run(net, &mut peer, self.0);
    }
}

pub(super) fn play(steps: impl Into<Vec<Step>>) {
    wire::run(Run(steps.into()), Some(stream::Side::Client));
}

/// sends an ACK and these frames, then listens for 25 ms
pub(super) fn give(net: &mut impl wire::Line, peer: &mut far::Far, frames: &[rfc::Frame<'_>]) {
    peer.heard.clear();
    peer.turn(net, frames);
    peer.pass(net);
    net.after(25);
    peer.pass(net);
}

/// whether the last packet of the peer is acknowledged
fn is_told(peer: &far::Far) -> bool {
    let last = peer.next - 1;
    far::frames(peer).any(|f| match f {
        rfc::Frame::Ack(ack) => ack.runs.iter().any(|run| run.contains(&last)),
        _ => false,
    })
}

/// sends frames that must be acknowledged
pub(super) fn tell(net: &mut impl wire::Line, peer: &mut far::Far, frames: &[rfc::Frame<'_>]) {
    give(net, peer, frames);
    assert!(is_told(peer), "{frames:?}");
}

pub(super) fn run(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far, steps: Vec<Step>) {
    for (at, Step { says, takes, want }) in steps.into_iter().enumerate() {
        use std::slice::from_ref;
        let host = &mut net.drive.work.host;
        host.mode.reads = Some([takes].into());
        host.notes.saw.clear();
        give(net, peer, from_ref(&says));
        let host = &net.drive.work.host;
        let saw: Vec<_> = host
            .notes
            .saw
            .iter()
            .map(|s| (&s.bytes[..], s.ended))
            .collect();
        let turn = match want {
            Want::Turn(bytes, ended) => vec![(bytes, ended)],
            _ => Vec::new(),
        };
        assert_eq!(saw, turn, "step {at}: {says:?}");
        if let Want::Ends(name, code) = want {
            ends(net, peer, name, code);
        } else {
            let is_heard = !matches!(want, Want::Lost);
            assert_eq!(is_told(peer), is_heard, "step {at}: {says:?}");
            assert_eq!(host.closed, [""; 0], "step {at}: {says:?}");
        }
    }
}

pub(super) fn ends(net: &wire::Wire<'_, '_, '_>, peer: &far::Far, name: &str, code: u64) {
    is_over(&net.drive.work.host.closed, peer, name, code);
}

/// checks that the connection closed with this error and the peer was told
pub(super) fn is_over(closed: &[String], peer: &far::Far, name: &str, code: u64) {
    let want = format!(" Broken(Wire({name}, ");
    assert!(
        matches!(closed, [line] if line.contains(&want)),
        "{closed:?}"
    );
    let mut codes = far::frames(peer).filter_map(|f| match f {
        rfc::Frame::Close { app, code, .. } => Some((app, code.get())),
        _ => None,
    });
    assert_eq!(codes.next(), Some((false, code)));
}

fn data(at: u32, bytes: &'static [u8], fin: bool, takes: usize, want: Want) -> Step {
    let says = far::part(0, at, bytes, fin);
    Step { says, takes, want }
}

fn on(index: u64, at: u32, bytes: &'static [u8], want: Want) -> Step {
    let says = far::part(index, at, bytes, false);
    let takes = 0;
    Step { says, takes, want }
}

fn cut(size: u16, want: Want) -> Step {
    let says = rfc::Frame::Reset {
        id: far::id(stream::Side::Client, stream::Dir::Bi, 0),
        code: 9u8.into(),
        size: size.into(),
    };
    let takes = 0;
    Step { says, takes, want }
}

/// all limits raised by the endpoint
pub(super) fn grants(peer: &far::Far) -> Vec<rfc::Limit> {
    let limits = far::frames(peer).filter_map(|f| match f {
        rfc::Frame::Max(limit) => Some(limit),
        _ => None,
    });
    limits.collect()
}

pub(super) fn whole(grants: &[rfc::Limit]) -> Vec<u64> {
    let limits = grants.iter().filter_map(|limit| match limit {
        rfc::Limit::Data(limit) => Some(limit.get()),
        _ => None,
    });
    limits.collect()
}

/// sends `count` bytes that the app reads at once, returns the MAX_DATA values
pub(super) fn pour(
    net: &mut wire::Wire<'_, '_, '_>,
    peer: &mut far::Far,
    index: u64,
    (from, count): (u32, u32),
) -> Vec<u64> {
    let mut all = Vec::new();
    let end = from + count;
    let mut at = from;
    while at < end {
        let size = (end - at).min(1000);
        net.drive.work.host.mode.reads = Some([usize::MAX].into());
        let part = far::part(index, at, &[7; 1000][..size as usize], false);
        tell(net, peer, &[part]);
        all.extend(whole(&grants(peer)));
        at += size;
    }
    all
}

#[test]
fn order() {
    play([
        data(0, b"ab", false, 2, Want::Turn(b"ab", false)),
        data(2, b"cd", true, 2, Want::Turn(b"cd", true)),
        data(0, b"ab", false, 0, Want::Kept),
        data(2, b"cd", true, 0, Want::Kept),
    ]);
}

#[test]
fn rest() {
    play([
        data(0, b"abcd", false, 1, Want::Turn(b"abcd", false)),
        data(4, b"ef", false, 0, Want::Turn(b"bcdef", false)),
        data(6, b"", true, 5, Want::Turn(b"bcdef", true)),
        data(6, b"", true, 0, Want::Kept),
    ]);
}

#[test]
fn mixed() {
    play([
        data(4, b"ef", true, 0, Want::Kept),
        data(2, b"cd", false, 0, Want::Kept),
        data(0, b"ab", false, 0, Want::Turn(b"abcdef", true)),
    ]);
}

#[test]
fn copy() {
    play([
        data(0, b"abcd", false, 4, Want::Turn(b"abcd", false)),
        data(0, b"XXXX", false, 0, Want::Kept),
        data(1, b"XXX", false, 0, Want::Kept),
        data(1, b"XXXe", false, 0, Want::Turn(b"e", false)),
        data(7, b"hi", false, 0, Want::Kept),
        data(7, b"XX", false, 0, Want::Kept),
        data(3, b"XXfgXXj", true, 0, Want::Turn(b"efghij", true)),
        data(3, b"XXfgXXj", true, 0, Want::Kept),
    ]);
}

#[test]
fn parts() {
    let mut steps: Vec<_> = (1..17)
        .step_by(2)
        .map(|at| data(at, b"b", false, 0, Want::Kept))
        .collect();
    steps.extend([
        data(17, b"X", true, 0, Want::Lost),
        data(0, b"a", false, 0, Want::Turn(b"ab", false)),
        data(17, b"b", true, 0, Want::Kept),
        data(
            2,
            &[b'a'; 15],
            false,
            0,
            Want::Turn(b"ababababababababab", true),
        ),
    ]);
    play(steps);
}

#[test]
fn size() {
    let end = Want::Ends("Size", 6);
    let last = || data(5, b"", true, 0, Want::Kept);
    play([last(), data(5, b"a", false, 0, end)]);
    play([last(), data(4, b"", true, 0, end)]);
    play([last(), cut(6, end)]);
    let front = data(0, b"abcdef", false, 0, Want::Turn(b"abcdef", false));
    play([front, data(0, b"abcde", true, 0, end)]);
}

#[test]
fn flow() {
    let end = Want::Ends("Flow", 3);
    play([data(4092, b"abcde", true, 0, end)]);
    play([data(4096, b"a", false, 0, end)]);
    play([cut(4097, end)]);
    play([data(4092, b"abcd", true, 0, Want::Kept)]);
}

struct Mute;
impl wire::Play for Mute {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::params;
        let mut said = params();
        said.stream[2] = 3;
        let mut peer = far::Far::serve(said, net);
        peer.meet::<10>(net);
        let host = &mut net.drive.work.host;
        host.client.dir = stream::Dir::Uni;
        host.client.ask(b"out");
        host.client.ask(b"outer");
        tell(net, &mut peer, &[rfc::Frame::Done]);
        let id = |index| far::id(stream::Side::Client, stream::Dir::Uni, index);
        let mut out = Vec::new();
        for f in far::frames(&peer) {
            if let rfc::Frame::Stream { id, bytes, fin, .. } = f {
                out.push((id, bytes, fin));
            }
        }
        assert_eq!(out, [(id(0), &b"out"[..], true), (id(1), b"out", false)]);
        assert_eq!(grants(&peer), []);
        let data = rfc::Frame::Stream {
            id: id(1),
            offset: 0u8.into(),
            bytes: b"a",
            fin: false,
        };
        give(net, &mut peer, &[data]);
        ends(net, &peer, "State", 5);
    }
}

#[test]
fn mute() {
    wire::run(Mute, Some(stream::Side::Server));
}

struct Grant;
impl wire::Play for Grant {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        net.drive.work.host.mode.reads = Some([1024, 1023, 0, 1, 2048].into());
        for (at, bytes) in [
            (0, 1024),
            (1024, 1024),
            (2048, 1024),
            (3072, 1024),
            (4095, 1),
        ] {
            let fin = bytes == 1;
            let part = far::part(0, at, &[7; 1024][..bytes], fin);
            tell(net, &mut peer, &[part]);
            let id = far::id(stream::Side::Client, stream::Dir::Bi, 0);
            let limit = rfc::Limit::Stream(id, 6144u16.into());
            let want = if at == 3072 { &[limit][..] } else { &[] };
            assert_eq!(grants(&peer), want, "{at}");
        }
        let left = net.drive.work.host.notes.saw.last();
        assert!(left.is_some_and(|saw| saw.bytes.len() == 2048 && saw.ended));
    }
}

#[test]
fn grant() {
    wire::run(Grant, Some(stream::Side::Client));
}

/// half of the window, where MAX_DATA is sent
const HALF: u32 = 32_768;

struct Reset;
impl wire::Play for Reset {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        let front = data(0, b"abcdefghij", false, 4, Want::Turn(b"abcdefghij", false));
        run(net, &mut peer, vec![front, cut(12, Want::Kept)]);
        let id = far::id(stream::Side::Client, stream::Dir::Bi, 0);
        let answer = rfc::Frame::Reset {
            id,
            code: 9u8.into(),
            size: 0u8.into(),
        };
        assert!(far::frames(&peer).any(|f| f == answer));
        run(net, &mut peer, vec![cut(12, Want::Kept)]);
        assert_eq!(net.drive.work.host.notes.resets, [id]);
        assert_eq!(pour(net, &mut peer, 1, (0, HALF - 13)), []);
        assert_eq!(pour(net, &mut peer, 1, (HALF - 13, 1)), [98_304]);
    }
}

#[test]
fn reset() {
    let front = data(0, b"abcdefghij", false, 4, Want::Turn(b"abcdefghij", false));
    play([front, cut(9, Want::Ends("Size", 6))]);
    wire::run(Reset, Some(stream::Side::Client));
}

struct Quit;
impl wire::Play for Quit {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        let mut bytes = [b'.'; 1024];
        bytes[..4].copy_from_slice(b"oddT");
        let mut given = Vec::new();
        for index in 0..8 {
            net.drive.work.host.odd.turns = 0;
            for (at, size) in [
                (0, 1024),
                (1024, 1024),
                (2048, 1024),
                (3072, 1023),
                (4095, 1),
            ] {
                assert_eq!(given, []);
                let part = far::part(index, at, &bytes[..size], size == 1);
                tell(net, &mut peer, &[part]);
                let stop = rfc::Frame::Stop {
                    id: far::id(stream::Side::Client, stream::Dir::Bi, index),
                    code: 5u8.into(),
                };
                assert_eq!(far::frames(&peer).any(|f| f == stop), at == 0);
                given.extend(grants(&peer));
            }
            assert_eq!(net.drive.work.host.odd.turns, 1);
        }
        assert_eq!(given, [rfc::Limit::Data(98_304u32.into())]);
    }
}

#[test]
fn quit() {
    wire::run(Quit, Some(stream::Side::Client));
}

/// a connection may buffer 16 KiB here
struct Tight(Vec<Step>);
impl wire::Play for Tight {
    const MEMORY: usize = 65_536;

    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        run(net, &mut peer, self.0);
    }
}

/// `count` pieces of 1,000 bytes with a gap before each, 1,064 bytes of memory each
fn holes(first: u64, count: u32) -> impl Iterator<Item = Step> {
    let place = move |n| (first + u64::from(n / 3), 1 + n % 3 * 1001);
    (0..count).map(move |n| on(place(n).0, place(n).1, &[7; 1000], Want::Kept))
}

#[test]
fn room() {
    let (kept, lost) = (Want::Kept, Want::Lost);
    let mut fresh: Vec<_> = holes(0, 15).collect();
    fresh.extend([
        on(5, 1, &[7; 785], lost),
        on(5, 1, &[7; 784], kept),
        on(6, 1, b"a", lost),
    ]);
    let mut longer: Vec<_> = holes(0, 15).collect();
    longer.extend([on(0, 3003, &[7; 849], lost), on(0, 3003, &[7; 848], kept)]);
    let mut twice = vec![on(0, 1, &[7; 1000], kept), on(0, 1001, &[7; 3], kept)];
    twice.push(on(0, 2003, &[7; 1000], kept));
    twice.extend(holes(1, 12));
    twice.extend([on(5, 1, &[7; 913], lost), on(5, 1, &[7; 912], kept)]);
    let turn = |bytes| Want::Turn(bytes, false);
    // the buffer of unread data doubles up to its window of 4,096 bytes
    let mut front = vec![
        on(0, 0, &[7; 1100], turn(&[7; 1100])),
        on(0, 1100, &[7; 1001], turn(&[7; 2101])),
        on(0, 2101, &[7; 200], turn(&[7; 2301])),
    ];
    front.extend(holes(1, 11));
    front.extend([
        on(5, 1, &[7; 1105], lost),
        on(5, 1, &[7; 1104], kept),
        on(6, 1, b"a", lost),
    ]);
    for steps in [fresh, longer, twice, front] {
        wire::run(Tight(steps), Some(stream::Side::Client));
    }
    play([
        on(0, 1, &[7; 1000], kept),
        on(0, 1001, &[7; 3], kept),
        on(0, 1004, &[7; 3], kept),
        data(0, &[7], false, 1007, Want::Turn(&[7; 1007], false)),
    ]);
}

/// a byte after a gap costs 65 bytes: 22 pieces of 564 fit next to 64 of them
#[test]
fn remote() {
    let mut steps = Vec::new();
    for index in 0..8 {
        for part in 0..8 {
            steps.push(on(index, 4095 - 512 * part, b"b", Want::Kept));
        }
    }
    for n in 0..23u32 {
        let want = if n < 22 { Want::Kept } else { Want::Lost };
        let says = rfc::Frame::Stream {
            id: far::id(stream::Side::Client, stream::Dir::Uni, u64::from(n / 8)),
            offset: (1 + n % 8 * 501).into(),
            bytes: &[7; 500],
            fin: false,
        };
        let takes = 0;
        steps.push(Step { says, takes, want });
    }
    wire::run(Tight(steps), Some(stream::Side::Client));
}

/// a stream of the storm: its data, the unsent pieces, and the bytes read
struct Task {
    index: u64,
    bytes: Vec<u8>,
    parts: collections::VecDeque<ops::Range<usize>>,
    read: usize,
    /// end of the contiguous data, and when it arrived
    front: (usize, Option<timer::Tick>),
    ended: bool,
}

impl Task {
    /// random pieces, with overlaps and out of order
    fn new(index: u64, dice: &mut dope_test::Dice) -> Self {
        use crate::common::wire::fill;
        let count = dice.roll(201);
        let bytes = Vec::from_iter(fill(dice, count));
        let mut this = Self {
            index,
            bytes,
            parts: collections::VecDeque::new(),
            read: 0,
            front: (0, None),
            ended: false,
        };
        let mut end = 0;
        loop {
            let start = end - dice.roll(end + 1).min(dice.roll(8));
            end = (end + 1 + dice.roll(16)).min(count);
            this.later(start..end, dice);
            if end == count {
                return this;
            }
        }
    }

    fn later(&mut self, part: ops::Range<usize>, dice: &mut dope_test::Dice) {
        self.parts.push_back(part);
        let last = self.parts.len() - 1;
        self.parts.swap(last, dice.roll(last + 1));
    }

    /// checks one turn of the app against the data
    fn saw(&mut self, saw: &echo::Saw, wants: usize) {
        let end = self.read + saw.bytes.len();
        assert_eq!(saw.bytes, self.bytes[self.read..end], "{}", self.index);
        assert!(!saw.ended || end == self.bytes.len());
        let [landed, now] = saw.times;
        if end > self.front.0 {
            self.front = (end, Some(now));
        }
        let want = if saw.bytes.is_empty() {
            Some(now)
        } else {
            self.front.1
        };
        assert_eq!(Some(landed), want, "{}", self.index);
        self.read += wants.min(saw.bytes.len());
        self.ended |= saw.ended;
    }
}

struct Storm;
impl Storm {
    const STREAMS: u64 = 2_000;

    /// the newest stream limit
    fn allowed(peer: &far::Far) -> u64 {
        let limits = grants(peer).into_iter();
        let limits = limits.map(|limit| match limit {
            rfc::Limit::Streams(stream::Dir::Bi, limit) => limit.get(),
            _ => 0,
        });
        limits.max().unwrap_or(0)
    }

    fn listen(net: &mut wire::Wire<'_, '_, '_>, all: &mut [Task], wants: &[usize]) {
        use std::mem::take;
        for (saw, wants) in take(&mut net.drive.work.host.notes.saw).iter().zip(wants) {
            let task = all.iter_mut().find(|task| task.index == saw.id.index());
            task.expect("a stream that is open").saw(saw, *wants);
        }
    }
}

impl wire::Play for Storm {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut dice = dope_test::Dice(0x81fa_4c63);
        for guest in 0..10 {
            let mut peer = far::dial(net, guest);
            let mut all = Vec::<Task>::new();
            let (mut next, mut limit) = (0, 8);
            while next < Self::STREAMS || !all.is_empty() {
                while all.len() < 8 && next < limit.min(Self::STREAMS) {
                    all.push(Task::new(next, &mut dice));
                    next += 1;
                }
                let mut sent = Vec::new();
                for _ in 0..32 {
                    let at = dice.roll(all.len());
                    let part = all[at].parts.pop_front();
                    sent.extend(part.map(|part| (all[at].index, part)));
                }
                let frames: Vec<_> = sent
                    .iter()
                    .filter_map(|(index, part)| {
                        let task = all.iter().find(|task| task.index == *index)?;
                        let fin = part.end == task.bytes.len();
                        let bytes = &task.bytes[part.clone()];
                        Some(far::part(*index, part.start as u32, bytes, fin))
                    })
                    .collect();
                let wants: Vec<_> = (0..64).map(|_turn| dice.roll(40)).collect();
                net.drive.work.host.mode.reads = Some(wants.iter().copied().collect());
                if !frames.is_empty() {
                    give(net, &mut peer, &frames);
                }
                let told = frames.is_empty() || is_told(&peer);
                Self::listen(net, &mut all, &wants);
                for (index, part) in sent {
                    if !told && let Some(task) = all.iter_mut().find(|task| task.index == index) {
                        task.later(part, &mut dice);
                    }
                }
                limit = limit.max(Self::allowed(&peer));
                if all
                    .iter()
                    .any(|task| task.ended && task.read < task.bytes.len())
                {
                    let wants = [usize::MAX; 64];
                    net.drive.work.host.mode.reads = Some(wants.into());
                    for ring in net.drive.work.host.odd.rings.drain(..) {
                        ring.wake();
                    }
                    tell(net, &mut peer, &[rfc::Frame::Ping]);
                    Self::listen(net, &mut all, &wants);
                    limit = limit.max(Self::allowed(&peer));
                }
                net.drive.work.host.odd.rings.clear();
                all.retain(|task| !task.ended || task.read < task.bytes.len());
            }
            let close = rfc::Frame::Close {
                app: true,
                code: 0u8.into(),
                reason: &[],
            };
            peer.send(net, &[close]);
            let over = net.drive.work.host.closed.pop();
            let want = "Server Peer { app: true, code: Varint(0), reason: [] }";
            assert_eq!(over.as_deref(), Some(want));
            assert_eq!(net.drive.work.host.closed, [""; 0]);
        }
    }
}

#[test]
fn storm() {
    wire::run(Storm, Some(stream::Side::Client));
}
