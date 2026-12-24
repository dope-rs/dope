use crate::common::{far, rfc, wire};
use dope_quic::stream;

/// size of a stream's packets under a limit: frames fill whole blocks of 16
pub(super) const fn full(most: usize) -> usize {
    (most - 33) / 16 * 16 + 33
}

/// a client with this `mtu`, on a path that drops packets over `most` bytes
pub(super) struct Road {
    peer: far::Far,
    most: usize,
    /// index of the next stream
    index: u64,
}

impl Road {
    /// also returns the sizes probed so far
    pub(super) fn new(net: &mut impl wire::Line, mtu: u64, most: usize) -> (Self, Vec<usize>) {
        use crate::common::{far::params, rfc::Params};
        let said = Params {
            mtu,
            data: 1 << 30,
            ..params()
        };
        let mut this = Self {
            peer: far::Far::client(said, 0),
            most,
            index: 0,
        };
        let mut tried = Vec::new();
        for _ in 0..3 {
            this.peer.shake(net);
            tried.extend(this.pass(net));
        }
        (this, tried)
    }

    /// receives what gets through, returns the sizes of probes and of dropped packets
    pub(super) fn pass(&mut self, net: &mut impl wire::Line) -> Vec<usize> {
        self.peer.heard.clear();
        net.pass();
        let mut wide = Vec::new();
        for sent in net.sent() {
            let size = sent.bytes.len();
            if size > self.most {
                wide.push(size);
                continue;
            }
            self.peer.open(&sent, net);
            let last = self.peer.heard.last();
            let frames = last.map_or(Vec::new(), far::Heard::frames);
            if size > 1200 && matches!(frames[..], [rfc::Frame::Ping, rfc::Frame::Padding]) {
                wide.push(size);
            }
        }
        wide
    }

    /// acknowledges, and requests an echo of `bytes`
    pub(super) fn ask(&mut self, net: &mut impl wire::Line, bytes: &[u8]) -> Vec<usize> {
        self.peer
            .turn(net, &[far::part(self.index, 0, bytes, true)]);
        self.index += 1;
        self.pass(net)
    }

    /// small requests, a millisecond apart, until probing stops
    pub(super) fn rest(&mut self, net: &mut impl wire::Line) -> Vec<usize> {
        let mut all = Vec::new();
        let mut quiet = 0;
        while quiet < 20 {
            let wide = self.ask(net, b"on");
            quiet = if wide.is_empty() { quiet + 1 } else { 0 };
            all.extend(wide);
            net.after(1);
        }
        all
    }

    /// ten minutes without probes, everything is acknowledged at once
    fn sleep(&mut self, net: &mut impl wire::Line) {
        for ms in [50_000; 11].into_iter().chain([49_000]) {
            net.after(ms);
            let mut wide = self.ask(net, b"on");
            self.peer.turn(net, &[]);
            wide.extend(self.pass(net));
            assert_eq!(wide, [], "too early");
        }
        net.after(1_000);
    }

    /// `count` packets over 1200 bytes, a millisecond apart, then a bare ACK
    pub(super) fn earn(&mut self, net: &mut impl wire::Line, count: usize) {
        for _ in 0..count {
            net.after(1);
            assert_eq!(self.ask(net, &[1; 1300]), [], "too early");
            assert!(matches!(self.sizes()[..], [size] if size > 1200));
        }
        self.peer.turn(net, &[]);
    }

    /// sizes of the last packets received
    pub(super) fn sizes(&self) -> Vec<usize> {
        self.peer.heard.iter().map(|packet| packet.size).collect()
    }

    /// acknowledges until nothing is sent, returns the largest size
    fn widest(&mut self, net: &mut impl wire::Line) -> Option<usize> {
        let mut most = None;
        while let Some(size) = self.sizes().into_iter().max() {
            most = most.max(Some(size));
            self.peer.heard.clear();
            self.peer.ack(net);
        }
        most
    }
}

/// the peer's limit, and the size probed
struct Climb(u64, Option<usize>);
impl wire::Play for Climb {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let (mut road, tried) = Road::new(net, self.0, 1500);
        assert!(tried.into_iter().eq(self.1));
        road.peer.send(net, &[far::part(0, 0, b"L64", true)]);
        road.index = 1;
        let size = road.sizes().into_iter().max();
        assert_eq!(size, Some(full(1200)), "it is not answered yet");
        assert_eq!(road.widest(net), Some(full(self.1.unwrap_or(1200))));
        assert_eq!(road.rest(net), []);
        road.sleep(net);
        assert_eq!(road.rest(net), [], "there is nothing to find");
    }
}

#[test]
fn climb() {
    for (mtu, tried) in [
        (65_527, Some(1452)),
        (1452, Some(1452)),
        (1400, Some(1400)),
        (1200, None),
    ] {
        wire::run(Climb(mtu, tried), Some(stream::Side::Client));
    }
}

/// a path MTU, and the binary search for it: a size fails after three losses
struct Search(usize, &'static [(usize, usize)]);
impl Search {
    const ALL: [Self; 2] = [
        Self(
            1400,
            &[
                (1452, 3),
                (1326, 1),
                (1389, 1),
                (1420, 3),
                (1404, 3),
                (1396, 1),
                (1400, 1),
            ],
        ),
        Self(
            1200,
            &[
                (1452, 3),
                (1326, 3),
                (1263, 3),
                (1231, 3),
                (1215, 3),
                (1207, 3),
                (1203, 3),
            ],
        ),
    ];

    fn walk(self, net: &mut impl wire::Line) {
        use std::iter::repeat_n;
        let (mut road, mut tried) = Road::new(net, 65_527, self.0);
        tried.extend(road.rest(net));
        let want = self
            .1
            .iter()
            .flat_map(|(size, count)| repeat_n(*size, *count));
        assert!(tried.iter().copied().eq(want), "{tried:?}");
        road.ask(net, b"L8");
        assert_eq!(road.widest(net), Some(full(self.0)));
        assert_eq!(road.rest(net), []);
        road.sleep(net);
        assert_eq!(road.ask(net, b"on"), [1452], "ten minutes later");
    }
}

impl wire::Play for Search {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        self.walk(net);
    }
}

#[test]
fn search() {
    for case in Search::ALL {
        wire::run(case, Some(stream::Side::Client));
    }
}

/// packets over 1200 bytes are dropped silently
struct Hole;
impl Hole {
    /// drops `count` packets of an answer, returns the sizes dropped and those that delivered it
    fn turn(net: &mut impl wire::Line, road: &mut Road, count: usize) -> [Vec<usize>; 2] {
        use dope_quic::stream::Dir;
        let want = far::id(stream::Side::Client, Dir::Bi, road.index);
        let brings = |packet: &&far::Heard| {
            let mut frames = packet.frames().into_iter();
            frames.any(|frame| matches!(frame, rfc::Frame::Stream { id, .. } if id == want))
        };
        road.most = 1200;
        let mut gone = road.ask(net, &[7; 1300]);
        let mut came = Vec::new();
        for _ in 0..20 {
            if gone.len() == count {
                road.most = 1500;
            }
            net.after(1);
            gone.extend(road.ask(net, b"on"));
            let packets = road.peer.heard.iter().filter(brings);
            came.extend(packets.map(|packet| packet.size));
        }
        [gone, came]
    }
}

impl wire::Play for Hole {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let (mut road, tried) = Road::new(net, 65_527, 1500);
        assert_eq!(tried, [1452]);
        assert_eq!(road.rest(net), []);
        for _ in 0..2 {
            let [gone, came] = Self::turn(net, &mut road, 2);
            assert_eq!((gone.len(), came.len()), (2, 1));
            assert!(came[0] > 1300, "one that came makes two losses good");
        }
        let [gone, came] = Self::turn(net, &mut road, 3);
        assert_eq!((gone.len(), came.len()), (3, 2));
        assert!(
            came.iter().all(|size| *size <= 1200),
            "the third in a row ends it"
        );

        assert_eq!(road.rest(net), []);
        road.sleep(net);
        assert_eq!(road.ask(net, b"on"), [1452], "ten minutes later");
    }
}

#[test]
fn hole() {
    wire::run(Hole, Some(stream::Side::Client));
}

/// the kernel refuses packets as too large
struct Refuse;
impl wire::Play for Refuse {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::heard;
        let (mut road, tried) = Road::new(net, 65_527, 1500);
        assert_eq!(tried, [1452]);
        assert_eq!(road.rest(net), []);
        road.peer
            .turn(net, &[far::part(road.index, 0, b"L4", true)]);
        road.index += 1;
        net.pass();
        let mut count = 0;
        while let Some(batch) = net.refuse(stream::Side::Server) {
            count += batch.packets.len();
        }
        assert_eq!(count, 3);
        road.pass(net);
        assert_eq!(net.rest.get(), 1);
        net.after(1);
        road.pass(net);
        assert_eq!(road.sizes().into_iter().max(), Some(full(1200)));
        assert_eq!(
            heard(&road.peer),
            4096,
            "all of it, at the next millisecond"
        );
        assert_eq!(road.rest(net), []);
        road.sleep(net);
        assert_eq!(road.ask(net, b"on"), [1452], "ten minutes later");
    }
}

#[test]
fn refuse() {
    wire::run(Refuse, Some(stream::Side::Client));
}

/// a probe refused by the kernel counts as lost
struct Known;
impl wire::Play for Known {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let (mut road, _) = Road::new(net, 65_527, 1200);
        road.rest(net);
        road.sleep(net);
        road.peer.turn(net, &[]);
        net.pass();
        let batch = net.refuse(stream::Side::Server).expect("a probe");
        let sizes = batch.packets.iter().map(|(_, bytes)| bytes.len());
        assert!(sizes.eq([1452]));
        assert_eq!(road.rest(net)[..3], [1452, 1452, 1326]);
    }
}

#[test]
fn known() {
    wire::run(Known, Some(stream::Side::Client));
}

/// above 1452 a probe may cost at most 1% of the bytes sent before
struct Rungs {
    /// the peer's limit
    mtu: u64,
    /// the path MTU
    most: usize,
    /// the kernel knows the path MTU
    known: bool,
}

impl wire::Broad for Rungs {
    fn play(self, net: &mut wire::Wide<'_, '_, '_>) {
        let (mut road, tried) = Road::new(net, self.mtu, self.most);
        assert_eq!(tried, [1452]);
        let next = self.mtu.min(8952) as usize;
        let count = (next * 100).div_ceil(1452);
        road.earn(net, count);
        if self.known {
            net.pass();
            let batch = net.refuse(stream::Side::Server).expect("a probe");
            let sizes = batch.packets.iter().map(|(_, bytes)| bytes.len());
            assert!(sizes.eq([next]));
        } else {
            assert_eq!(road.pass(net), [next]);
        }
        assert_eq!(road.rest(net), []);
        road.ask(net, b"L64");
        let most = if self.most < next { 1452 } else { next };
        assert_eq!(road.widest(net), Some(full(most)));
        road.sleep(net);
        if most == next {
            assert_eq!(road.rest(net), [], "there is nothing to find");
        } else {
            road.earn(net, count);
            assert_eq!(
                road.pass(net),
                [next],
                "ten minutes later, and earned again"
            );
        }
    }
}

impl wire::Broad for Search {
    fn play(self, net: &mut wire::Wide<'_, '_, '_>) {
        self.walk(net);
    }
}

#[test]
fn rungs() {
    use crate::common::wire::broad;
    for (mtu, most, known) in [
        (65_527, 9000, false),
        (65_527, 1500, false),
        (65_527, 1500, true),
        (1472, 9000, false),
    ] {
        broad(Rungs { mtu, most, known }, Some(stream::Side::Client));
    }
    for case in Search::ALL {
        broad(case, Some(stream::Side::Client));
    }
}
