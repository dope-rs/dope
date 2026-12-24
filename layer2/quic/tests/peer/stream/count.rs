use crate::{
    common::{far, rfc, wire},
    stream::{come, go},
};
use dope_quic::stream;

const BI: stream::Dir = stream::Dir::Bi;
const UNI: stream::Dir = stream::Dir::Uni;

fn data(index: u64, at: u32, bytes: &'static [u8], fin: bool, want: come::Want) -> come::Step {
    let says = far::part(index, at, bytes, fin);
    let takes = usize::MAX;
    come::Step { says, takes, want }
}

fn told(says: rfc::Frame<'static>, want: come::Want) -> come::Step {
    let takes = usize::MAX;
    come::Step { says, takes, want }
}

fn theirs(index: u64) -> stream::Id {
    far::id(stream::Side::Client, BI, index)
}

fn raise(id: stream::Id, limit: u16) -> rfc::Frame<'static> {
    rfc::Frame::Max(rfc::Limit::Stream(id, limit.into()))
}

fn allow(dir: stream::Dir, limit: u16) -> rfc::Frame<'static> {
    rfc::Frame::Max(rfc::Limit::Streams(dir, limit.into()))
}

/// each step, and the stream limits sent after it
struct Limits(Vec<(come::Step, Vec<u64>)>);
impl wire::Play for Limits {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        for (at, (step, want)) in self.0.into_iter().enumerate() {
            come::run(net, &mut peer, vec![step]);
            assert_eq!(go::counts(&peer, BI), want, "step {at}");
        }
    }
}

fn play(steps: impl Into<Vec<(come::Step, Vec<u64>)>>) {
    wire::run(Limits(steps.into()), Some(stream::Side::Client));
}

#[test]
fn order() {
    let open = |index| {
        (
            data(index, 0, b"a", false, come::Want::Turn(b"a", false)),
            vec![],
        )
    };
    let mut steps: Vec<_> = (0..8).map(open).collect();
    let over = come::Want::Ends("Streams", 4);
    steps.push((data(8, 0, b"a", false, over), vec![]));
    play(steps);
}

#[test]
fn over() {
    let whole = |index| data(index, 0, b"a", true, come::Want::Turn(b"a", true));
    let copy = |index| data(index, 0, b"a", true, come::Want::Kept);
    let mut stays = whole(1);
    stays.takes = 0;
    play([
        (whole(0), vec![]),
        (copy(0), vec![]),
        (stays, vec![]),
        (copy(1), vec![]),
        (whole(2), vec![]),
        (whole(3), vec![11]),
        (whole(10), vec![12]),
        (
            data(12, 0, b"a", true, come::Want::Ends("Streams", 4)),
            vec![],
        ),
    ]);
}

struct Below;
impl wire::Play for Below {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        let last = theirs(7);
        let turn = come::Want::Turn(b"a", false);
        let steps = vec![
            told(raise(last, 5000), come::Want::Kept),
            data(0, 0, b"a", false, turn),
            data(1, 0, b"a", false, turn),
        ];
        come::run(net, &mut peer, steps);
        assert_eq!(go::counts(&peer, BI), []);
        let steps = vec![data(3, 0, b"a", true, come::Want::Turn(b"a", true))];
        come::run(net, &mut peer, steps);
        assert_eq!(go::counts(&peer, BI), [9]);

        come::run(net, &mut peer, vec![data(7, 0, b"a", false, turn)]);
        net.drive.work.host.mode.stays = true;
        let cut = rfc::Frame::Reset {
            id: last,
            code: 9u8.into(),
            size: 1u8.into(),
        };
        let late = data(7, 0, b"a", false, come::Want::Kept);
        for step in [told(cut, come::Want::Kept), late] {
            come::run(net, &mut peer, vec![step]);
            assert_eq!(go::counts(&peer, BI), []);
        }
        for want in [&[10][..], &[]] {
            let rings = &net.drive.work.host.odd.rings;
            rings.last().expect("a stream had a turn").wake();
            come::tell(net, &mut peer, &[rfc::Frame::Ping]);
            assert_eq!(go::counts(&peer, BI), want);
        }
        let steps = vec![data(7, 0, b"a", false, come::Want::Kept)];
        come::run(net, &mut peer, steps);
    }
}

#[test]
fn below() {
    wire::run(Below, Some(stream::Side::Client));
}

struct Part;
impl wire::Play for Part {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use dope_manifold::keep::Stock;
        let mut peer = far::dial(net, 0);
        net.drive.work.host.stock = Stock::new(1);
        let steps = vec![
            data(2, 0, b"c", false, come::Want::Lost),
            data(1, 0, b"b", false, come::Want::Turn(b"b", false)),
            data(2, 0, b"c", false, come::Want::Lost),
            data(0, 0, b"a", true, come::Want::Turn(b"a", true)),
            data(2, 0, b"c", false, come::Want::Turn(b"c", false)),
        ];
        come::run(net, &mut peer, steps);
    }
}

#[test]
fn part() {
    wire::run(Part, Some(stream::Side::Client));
}

struct Long;
impl wire::Play for Long {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        let steps = vec![data(0, 0, b"long", false, come::Want::Turn(b"long", false))];
        come::run(net, &mut peer, steps);
        for start in (1..204).step_by(7) {
            let end = start + 7;
            let open: Vec<_> = (start..end).map(|n| far::part(n, 0, b"a", false)).collect();
            let last: Vec<_> = (start..end).map(|n| far::part(n, 1, b"", true)).collect();
            let back: Vec<_> = last.into_iter().rev().collect();
            for (frames, want) in [(open, vec![]), (back, vec![end + 7])] {
                net.drive.work.host.mode.reads = Some([usize::MAX; 7].into());
                come::tell(net, &mut peer, &frames);
                assert_eq!(go::counts(&peer, BI), want, "{start}");
            }
        }
        let steps = vec![data(0, 4, b"end", true, come::Want::Turn(b"end", true))];
        come::run(net, &mut peer, steps);
    }
}

#[test]
fn long() {
    wire::run(Long, Some(stream::Side::Client));
}

/// a server for our dialer, whose requests open the streams
fn serve(net: &mut wire::Wire<'_, '_, '_>, count: [u64; 2]) -> far::Far {
    let mut said = far::params();
    said.count = count;
    let mut peer = far::Far::serve(said, net);
    peer.meet::<10>(net);
    come::tell(net, &mut peer, &[rfc::Frame::Done]);
    peer
}

/// indexes of our streams that sent data
fn opened(peer: &far::Far) -> Vec<u64> {
    use crate::common::far::frames;
    let ids = frames(peer).filter_map(|f| match f {
        rfc::Frame::Stream { id, .. } if id.side() == stream::Side::Client => Some(id.index()),
        _ => None,
    });
    ids.collect()
}

struct Ours;
impl wire::Play for Ours {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = serve(net, [0; 2]);
        for _ in 0..3 {
            net.drive.work.host.client.ask(b"x");
        }
        come::tell(net, &mut peer, &[rfc::Frame::Ping]);
        assert_eq!(opened(&peer), []);
        for (limit, want) in [(2, &[0, 1][..]), (1, &[]), (2, &[]), (3, &[2])] {
            come::tell(net, &mut peer, &[allow(BI, limit)]);
            assert_eq!(opened(&peer), want, "{limit}");
        }
    }
}

#[test]
fn ours() {
    wire::run(Ours, Some(stream::Side::Server));
}

/// 16 slots for both sides: 11 are reserved for the peer until it opens them
struct Spare;
impl wire::Play for Spare {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = serve(net, [100; 2]);
        for _ in 0..12 {
            net.drive.work.host.client.ask(b"x");
        }
        come::tell(net, &mut peer, &[rfc::Frame::Ping]);
        assert_eq!(opened(&peer), [0, 1, 2, 3, 4]);
        let theirs = |index, at, bytes, fin| rfc::Frame::Stream {
            id: far::id(stream::Side::Server, BI, index),
            offset: at,
            bytes,
            fin,
        };
        let zero = 0u8.into();
        let steps = [
            (theirs(0, zero, &b"a"[..], false), &[][..], &[][..]),
            (theirs(0, 1u8.into(), &[], true), &[5], &[]),
            (theirs(1, zero, b"a", true), &[6], &[]),
            (theirs(2, zero, b"a", true), &[7], &[]),
            (theirs(3, zero, b"a", true), &[8], &[12]),
            (theirs(4, zero, b"a", true), &[], &[]),
        ];
        for (at, (says, open, limit)) in steps.into_iter().enumerate() {
            come::tell(net, &mut peer, &[says]);
            assert_eq!(opened(&peer), open, "step {at}");
            assert_eq!(go::counts(&peer, BI), limit, "step {at}");
        }
    }
}

#[test]
fn spare() {
    wire::run(Spare, Some(stream::Side::Server));
}

struct State;
impl wire::Play for State {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::stream::come::{ends, give};
        let mut said = far::params();
        said.stream[2] = 3;
        let mut peer = far::Far::serve(said, net);
        peer.meet::<10>(net);
        let host = &mut net.drive.work.host;
        host.client.dir = UNI;
        host.client.ask(b"outer");
        come::tell(net, &mut peer, &[rfc::Frame::Done]);
        assert_eq!(opened(&peer), [0]);
        let ours = far::id(stream::Side::Client, UNI, 0);
        let (id, code) = (ours, 9u8.into());
        for (says, want) in [
            (raise(ours, 5), &[0][..]),
            (raise(ours, 9), &[]),
            (rfc::Frame::Stop { id, code }, &[]),
        ] {
            come::tell(net, &mut peer, &[says]);
            assert_eq!(opened(&peer), want);
            assert_eq!(net.drive.work.host.closed, [""; 0]);
        }
        let next = far::id(stream::Side::Client, UNI, 1);
        give(net, &mut peer, &[raise(next, 9)]);
        ends(net, &peer, "State", 5);
    }
}

#[test]
fn state() {
    let theirs = far::id(stream::Side::Client, UNI, 0);
    let ours = far::id(stream::Side::Server, UNI, 0);
    let one = |id, want| {
        let says = rfc::Frame::Stream {
            id,
            offset: 0u8.into(),
            bytes: b"a",
            fin: false,
        };
        told(says, want)
    };
    let end = come::Want::Ends("State", 5);
    let stop = |id| rfc::Frame::Stop {
        id,
        code: 9u8.into(),
    };
    let steps = [
        told(raise(theirs, 9), end),
        told(stop(theirs), end),
        told(raise(ours, 9), end),
        told(stop(ours), end),
        one(ours, end),
        one(far::id(stream::Side::Server, BI, 0), end),
    ];
    for step in steps {
        come::play([one(theirs, come::Want::Turn(b"a", false)), step]);
    }
    wire::run(State, Some(stream::Side::Server));
}

struct Full;
impl wire::Play for Full {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = serve(net, [1000, 0]);
        for _ in 0..1000 {
            net.drive.work.host.client.ask(b"x");
        }
        come::tell(net, &mut peer, &[rfc::Frame::Ping]);
        for start in (0..1000).step_by(5) {
            let open: Vec<_> = (start..start + 5).collect();
            assert_eq!(opened(&peer), open);
            let last = open.iter().map(|index| far::part(*index, 0, b"y", true));
            let last: Vec<_> = last.collect();
            come::tell(net, &mut peer, &last);
        }
        assert_eq!(opened(&peer), []);
        assert_eq!(net.drive.work.host.answers, vec![b"y"; 1000]);
    }
}

#[test]
fn full() {
    wire::run(Full, Some(stream::Side::Server));
}

/// MAX_STREAMS frames for 1,000 streams, with `open` streams open at a time
struct Grants(u64, usize);
impl wire::Play for Grants {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let Self(open, want) = self;
        let mut peer = far::dial(net, 0);
        let mut count = 0;
        let mut limit = 8;
        for index in 0..1000 + open {
            assert!(index < limit);
            let mut frames = vec![far::part(index, 0, b"a", false)];
            if index >= open {
                frames.push(far::part(index - open, 1, b"", true));
            }
            net.drive.work.host.mode.reads = Some([usize::MAX; 2].into());
            come::tell(net, &mut peer, &frames);
            let more = go::counts(&peer, BI);
            count += more.len();
            limit = more.last().copied().unwrap_or(limit);
        }
        assert_eq!(count, want, "{open} open");
    }
}

/// with a limit of 100: a grant once half is used and twelve are done, or none is left
struct Many(u64, usize);
impl wire::Broad for Many {
    fn play(self, net: &mut wire::Wide<'_, '_, '_>) {
        use crate::common::far::guest;
        let Self(open, want) = self;
        let mut peer = guest(far::params(), 0);
        peer.meet::<3>(net);
        peer.ack(net);
        let mut count = 0;
        for index in 0..1000 + open {
            let mut frames = vec![far::part(index, 0, b"a", false)];
            if index >= open {
                frames.push(far::part(index - open, 1, b"", true));
            }
            net.drive.work.host.mode.reads = Some([usize::MAX; 2].into());
            come::tell(net, &mut peer, &frames);
            count += go::counts(&peer, BI).len();
        }
        assert_eq!(count, want, "{open} open");
        assert_eq!(net.drive.work.host.closed, [""; 0]);
    }
}

#[test]
fn many() {
    for (open, want) in [(1, 20), (64, 83), (88, 83)] {
        use crate::common::wire::broad;
        broad(Many(open, want), Some(stream::Side::Client));
    }
}

/// a grant once half is used and one stream is done
#[test]
fn grants() {
    for (open, want) in [(1, 333), (4, 1000), (7, 1000)] {
        wire::run(Grants(open, want), Some(stream::Side::Client));
    }
}

#[test]
fn ids() {
    for (side, dir, index, number) in [
        (stream::Side::Client, BI, 0, 0),
        (stream::Side::Server, BI, 0, 1),
        (stream::Side::Client, UNI, 0, 2),
        (stream::Side::Server, UNI, 1, 7),
        (stream::Side::Client, BI, (1 << 60) - 1, (1 << 62) - 4),
    ] {
        let id = stream::Id::new(side, dir, index).expect("an ID");
        assert_eq!(u64::from(id), number);
        assert_eq!((id.side(), id.dir(), id.index()), (side, dir, index));
    }
    assert!(stream::Id::new(stream::Side::Client, BI, 1 << 60).is_none());
}
