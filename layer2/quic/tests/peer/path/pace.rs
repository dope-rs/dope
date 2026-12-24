use crate::common::{far, rfc, wire};
use dope_quic::stream;

/// round-trip time estimate (RFC 9002, 5), in microseconds
#[derive(Clone, Debug)]
pub(super) struct Trip {
    pub(super) smooth: u64,
    vary: u64,
    least: u64,
    last: u64,
    /// the peer's max_ack_delay
    delay: u64,
}

impl Trip {
    pub(super) const fn new() -> Self {
        Self {
            smooth: 0,
            vary: 0,
            least: u64::MAX,
            last: 0,
            delay: 25_000,
        }
    }

    pub(super) fn hear(&mut self, last: u64, delay: u64) {
        self.last = last;
        self.least = self.least.min(last);
        if self.smooth == 0 {
            (self.smooth, self.vary) = (last, last / 2);
            return;
        }
        let delay = delay.min(self.delay);
        let this = if delay <= last - self.least {
            last - delay
        } else {
            last
        };
        self.vary = (3 * self.vary + self.smooth.abs_diff(this)) / 4;
        self.smooth = (7 * self.smooth + this) / 8;
    }

    /// probe timeout in nanoseconds
    pub(super) fn probe(&self) -> u64 {
        (self.smooth + (4 * self.vary).max(1000) + self.delay) * 1000
    }

    /// time threshold for loss in nanoseconds
    pub(super) fn loss(&self) -> u64 {
        (self.smooth.max(self.last) * 1125).max(1_000_000)
    }
}

pub(super) fn later(net: &mut wire::Wire<'_, '_, '_>, ns: u64) {
    net.now = dope_test::Clock::at(net.now.ns() + ns);
}

/// a peer `trip` nanoseconds away, and the expected estimate
pub(super) fn apart(
    net: &mut wire::Wire<'_, '_, '_>,
    said: rfc::Params,
    trip: u64,
) -> (far::Far, Trip) {
    let mut known = Trip::new();
    let mut peer = far::Far::client(said, 0);
    peer.shake(net);
    peer.pass(net);
    later(net, trip);
    peer.shake(net);
    peer.pass(net);
    later(net, trip);
    peer.ack(net);
    peer.heard.clear();
    for _ in 0..3 {
        known.hear((trip / 1000).max(1), 0);
    }
    (peer, known)
}

fn slim() -> rfc::Params {
    use crate::common::far::params;
    rfc::Params {
        mtu: 1200,
        ..params()
    }
}

/// our dialer floods a server `trip` nanoseconds away with datagrams of 1200 bytes
pub(super) fn flood(net: &mut wire::Wire<'_, '_, '_>, trip: u64) -> (far::Far, Trip) {
    let mut known = Trip::new();
    let mut peer = far::Far::serve(slim(), net);
    later(net, trip);
    peer.shake(net);
    peer.pass(net);
    later(net, trip);
    peer.shake(net);
    peer.send(net, &[rfc::Frame::Done]);
    peer.ack(net);
    for _ in 0..3 {
        known.hear((trip / 1000).max(1), 0);
    }
    net.drive.work.host.mode.flood = true;
    (peer, known)
}

/// sends these frames, returns the ack-eliciting packet numbers sent in answer
pub(super) fn more(
    net: &mut wire::Wire<'_, '_, '_>,
    peer: &mut far::Far,
    frames: &[rfc::Frame<'_>],
) -> Vec<u64> {
    let page = peer.seal(frames);
    peer.give(net, &page);
    peer.heard.clear();
    loop {
        let count = peer.heard.len();
        peer.pass(net);
        if count == peer.heard.len() {
            let asks = |packet: &&far::Heard| packet.frames().iter().any(rfc::Frame::is_asking);
            let numbers = peer.heard.iter().filter(asks).map(|packet| packet.number);
            return numbers.collect();
        }
    }
}

/// an ACK for these packet numbers, given in ascending order
pub(super) fn ack(numbers: &[u64]) -> rfc::Frame<'static> {
    use crate::common::rfc::Ack;
    use std::ops::Range;
    let mut runs = Vec::<Range<u64>>::new();
    for &number in numbers.iter().rev() {
        match runs.last_mut() {
            Some(run) if run.start == number + 1 => run.start = number,
            _ => runs.push(number..number + 1),
        }
    }
    rfc::Frame::Ack(Ack { delay: 0, runs })
}

/// checks that nothing is sent before `due` and the timer is set for that millisecond
fn until(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far, due: u64) {
    let due = due.div_ceil(1_000_000) * 1_000_000;
    peer.heard.clear();
    net.now = dope_test::Clock::at(due - 1);
    peer.pass(net);
    assert_eq!(peer.heard.len(), 0, "too early");
    assert_eq!(net.rest.get(), 1);
    net.now = dope_test::Clock::at(due);
}

struct Start;
impl wire::Play for Start {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let (mut peer, _) = flood(net, 0);
        let first = more(net, &mut peer, &[rfc::Frame::Padding]);
        assert_eq!(first.len(), 10, "12,000 bytes");
        assert!(peer.heard.iter().all(|packet| packet.size == 1200));
        let next = more(net, &mut peer, &[ack(&first)]);
        assert_eq!(next.len(), 20, "and as much as was acknowledged");
    }
}

#[test]
fn start() {
    wire::run(Start, Some(stream::Side::Server));
}

struct Idle;
impl wire::Play for Idle {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::connect(net, slim());
        peer.ack(net);
        for _ in 0..10_000 {
            peer.heard.clear();
            net.drive.work.host.mode.mail = 1;
            peer.ack(net);
            assert_eq!(peer.heard.len(), 1);
        }
        peer.ack(net);
        let ask = far::part(0, 0, b"L64", true);
        assert_eq!(more(net, &mut peer, &[ask]).len(), 10, "12,000 bytes still");
    }
}

#[test]
fn idle() {
    wire::run(Idle, Some(stream::Side::Client));
}

struct Once;
impl wire::Play for Once {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        const STEP: u64 = 10_000;
        let (mut peer, _) = flood(net, 0);
        let one = more(net, &mut peer, &[rfc::Frame::Padding]);
        assert_eq!(one.len(), 10);

        later(net, STEP);
        let two = more(net, &mut peer, &[ack(&one[9..])]);
        assert_eq!(
            two.len(),
            3,
            "13,200 / 2 bytes, 7 and 8 are still on their way"
        );
        later(net, 1_000_000);
        let three = more(net, &mut peer, &[ack(&one[9..])]);
        assert_eq!(three.len(), 2, "7 and 8 are lost of the same round");

        later(net, STEP);
        let all = [two, three].concat();
        let four = more(net, &mut peer, &[ack(&all)]);
        assert_eq!(
            four.len(),
            5,
            "6600 + 218 + 211 for the two of the new round"
        );

        later(net, STEP);
        let five = more(net, &mut peer, &[ack(&four[4..])]);
        assert_eq!(five.len(), 1, "(7029 + 204) / 2, two are on their way");
        later(net, 1_000_000);
        let six = more(net, &mut peer, &[ack(&four[4..])]);
        assert_eq!(six.len(), 2);

        for _ in 0..3 {
            later(net, STEP);
            let last = [peer.seen.next() - 1];
            more(net, &mut peer, &[ack(&last)]);
            later(net, 1_000_000);
            more(net, &mut peer, &[ack(&last)]);
        }
        later(net, STEP);
        let all: Vec<_> = (peer.seen.next() - 2..peer.seen.next()).collect();
        let last = more(net, &mut peer, &[ack(&all)]);
        assert!(
            (2..=3).contains(&last.len()),
            "never under 2400: {}",
            last.len()
        );
    }
}

#[test]
fn once() {
    wire::run(Once, Some(stream::Side::Server));
}

/// seven packets, 400 ms apart; the last arrives, the third only if set
struct Black(bool);
impl wire::Play for Black {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        const TRIP: u64 = 250_000_000;
        let (mut peer, mut trip) = apart(net, slim(), TRIP);
        assert!(3 * trip.probe() < 2_000_000_000 && 3 * trip.probe() > 800_000_000);
        let mut sent = Vec::new();
        for turn in 0..7 {
            if turn != 0 {
                net.after(400);
            }
            net.drive.work.host.mode.mail = 1;
            sent.extend(more(net, &mut peer, &[rfc::Frame::Padding]));
        }
        assert_eq!(sent.len(), 7);
        later(net, TRIP);
        let some = if self.0 {
            vec![sent[2], sent[6]]
        } else {
            vec![sent[6]]
        };
        trip.hear(250_000, 0);
        let ask = far::part(0, 0, b"L64", true);
        let flight = more(net, &mut peer, &[ack(&some), ask]);
        assert_eq!(flight.len(), if self.0 { 5 } else { 2 });

        later(net, 400_000_000);
        if !self.0 {
            trip.least = u64::MAX;
        }
        trip.hear(400_000, 25_000);
        let rfc::Frame::Ack(mut ack) = ack(&flight) else {
            panic!("ACK")
        };
        ack.delay = 25_000 / 8;
        assert!(!more(net, &mut peer, &[rfc::Frame::Ack(ack)]).is_empty());
        until(net, &mut peer, net.now.ns() + trip.probe());
        peer.pass(net);
        assert_eq!(peer.heard.len(), 2);
    }
}

#[test]
fn black() {
    for split in [false, true] {
        wire::run(Black(split), Some(stream::Side::Client));
    }
}

/// a path of 47 ms whose window doubles each round; the first range of an ACK refills the pacer
struct Burst;
impl Burst {
    const TRIP: u64 = 47_000_000;
    const COST: u64 = 1200 * 800 * 47_000;

    /// number and size of the packets sent now
    fn more(
        net: &mut wire::Wire<'_, '_, '_>,
        peer: &mut far::Far,
        frame: rfc::Frame<'_>,
    ) -> Vec<(u64, u64)> {
        let numbers = more(net, peer, &[frame]);
        let sizes = |packet: &far::Heard| (packet.number, packet.size as u64);
        let mut all: Vec<_> = peer.heard.iter().map(sizes).collect();
        all.retain(|(number, _)| numbers.contains(number));
        all
    }
}

impl wire::Play for Burst {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let (mut peer, _) = flood(net, Self::TRIP);
        let mut window = 12_000;
        let mut sent = Self::more(net, &mut peer, rfc::Frame::Padding);
        assert_eq!(sent.len(), 10);
        let mut last = net.now.ns();
        for _ in 0..7 {
            net.now = dope_test::Clock::at(last + Self::TRIP);
            let numbers: Vec<_> = sent.iter().map(|(number, _)| *number).collect();
            let mut first = window;
            for (at, (number, size)) in sent.iter().rev().enumerate() {
                if number + at as u64 == numbers[numbers.len() - 1] {
                    first += size;
                }
                window += size;
            }
            let bank = (10 * Self::COST).max(first * 2_000_000);
            sent = Self::more(net, &mut peer, ack(&numbers));
            assert_eq!(
                sent.len() as u64,
                bank / Self::COST,
                "of {window} bytes at once"
            );

            let part = (window / 47 / 1200).clamp(1, 21);
            let left = part * Self::COST - bank % Self::COST;
            let start = net.now.ns();
            let due = start + left.div_ceil(window);
            net.now = dope_test::Clock::at(due - 1);
            assert_eq!(Self::more(net, &mut peer, rfc::Frame::Padding), []);
            net.now = dope_test::Clock::at(due);
            let next = Self::more(net, &mut peer, rfc::Frame::Padding);
            assert_eq!(next.len() as u64, part);
            sent.extend(next);
            last = due;
            while net.rest.get() < 20 {
                net.after(net.rest.get());
                let next = Self::more(net, &mut peer, rfc::Frame::Padding);
                if !next.is_empty() {
                    last = net.now.ns();
                }
                sent.extend(next);
            }
            assert!(last - start < Self::TRIP);
            let count = sent.len() as u64;
            assert!((window / 1200 - part..=window / 1200).contains(&count));
        }
    }
}

#[test]
fn burst() {
    wire::run(Burst, Some(stream::Side::Server));
}

/// round-trip samples and ACK delays in milliseconds
struct Samples;
impl wire::Play for Samples {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut said = slim();
        said.ack = (2, 40);
        let (mut peer, mut trip) = apart(net, said, 100_000_000);
        trip.delay = 40_000;
        for (last, delay) in [
            (100, 0),
            (120, 20),
            (120, 21),
            (90, 4),
            (130, 39),
            (130, 5000),
        ] {
            net.drive.work.host.mode.mail = 1;
            let sent = more(net, &mut peer, &[rfc::Frame::Padding]);
            assert_eq!(sent.len(), 1);
            net.after(last);
            let rfc::Frame::Ack(mut ack) = ack(&sent) else {
                panic!("ACK")
            };
            ack.delay = delay * 1000 / 4;
            assert_eq!(more(net, &mut peer, &[rfc::Frame::Ack(ack)]), []);
            trip.hear(last * 1000, delay * 1000);

            net.drive.work.host.mode.mail = 1;
            more(net, &mut peer, &[rfc::Frame::Padding]);
            until(net, &mut peer, net.now.ns() + trip.probe());
            peer.pass(net);
            assert_eq!(peer.heard.len(), 2, "a probe behind {last} ms");
            let last = [peer.seen.next() - 1];
            net.after(100);
            more(net, &mut peer, &[self::ack(&last)]);
            net.after(1);
            more(net, &mut peer, &[self::ack(&last)]);
            trip.hear(100_000, 0);
        }
        assert_eq!(trip.least, 90_000);
    }
}

#[test]
fn trip() {
    wire::run(Samples, Some(stream::Side::Client));
}

struct Probe;
impl Probe {
    /// unanswered probes, each after twice the time, up to a minute
    fn walk(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far, mut wait: u64, count: usize) {
        let mut at = net.now.ns();
        for turn in 0..count {
            until(net, peer, at + wait.min(60_000_000_000));
            peer.pass(net);
            assert_eq!(peer.heard.len(), 2, "probe {turn}");
            (at, wait) = (net.now.ns(), 2 * wait);
        }
    }
}

impl wire::Play for Probe {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        const TRIP: u64 = 10_000_000;
        let (mut peer, mut trip) = apart(net, slim(), TRIP);
        net.drive.work.host.mode.mail = 1;
        assert_eq!(more(net, &mut peer, &[rfc::Frame::Padding]).len(), 1);
        Self::walk(net, &mut peer, trip.probe(), 14);
        later(net, TRIP);
        trip.hear(10_000, 0);
        net.drive.work.host.mode.mail = 1;
        let last = [peer.seen.next() - 2, peer.seen.next() - 1];
        assert_eq!(more(net, &mut peer, &[ack(&last)]).len(), 1);
        Self::walk(net, &mut peer, trip.probe(), 2);
    }
}

/// our dialer gets no answer
struct Alone;
impl wire::Play for Alone {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        assert_eq!(net.sent().len(), 2);
        assert_eq!(net.rest.get(), 999);
        later(net, 998_999_999);
        net.pass();
        assert_eq!(net.sent().len(), 0);
        later(net, 1);
        net.pass();
        assert_eq!(net.sent().len(), 2);
    }
}

/// one packet is answered only after the probe timeout reached its maximum
struct Slow;
impl wire::Play for Slow {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::connect(net, slim());
        peer.ack(net);
        net.drive.work.host.mode.mail = 1;
        let sent = more(net, &mut peer, &[rfc::Frame::Padding]);
        let start = net.now.ns();
        let mut last = start;
        until(net, &mut peer, start + 26_001_000);
        while net.now.ns() + net.rest.get() * 1_000_000 < start + 500_000_000_000 {
            net.after(net.rest.get());
            net.pass();
            if !net.sent().is_empty() {
                last = net.now.ns();
            }
        }
        net.now = dope_test::Clock::at(start + 500_000_000_000);
        more(net, &mut peer, &[ack(&sent)]);
        until(net, &mut peer, last + 60_000_000_000);
        peer.pass(net);
        assert_eq!(peer.heard.len(), 2);
    }
}

#[test]
fn probe() {
    wire::run(Probe, Some(stream::Side::Client));
    wire::run(Alone, Some(stream::Side::Server));
    wire::run(Slow, Some(stream::Side::Client));
}

/// packets of 8952 bytes in an initial window
struct Wide;
impl wire::Broad for Wide {
    fn play(self, net: &mut wire::Wide<'_, '_, '_>) {
        use crate::path::width::{Road, full};
        let (mut road, _) = Road::new(net, 65_527, 9000);
        road.earn(net, 617);
        assert_eq!(road.pass(net), [8952]);
        road.rest(net);
        road.ask(net, b"L64");
        assert_eq!(
            road.sizes(),
            [full(8952); 2],
            "12,000 bytes have become twice 8952"
        );
    }
}

#[test]
fn wide() {
    use crate::common::wire::broad;
    broad(Wide, Some(stream::Side::Client));
}

/// a full window at this round-trip time, opened by single ACKs
struct Part(u64);
impl wire::Play for Part {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let (mut peer, _) = flood(net, self.0);
        let flight = more(net, &mut peer, &[rfc::Frame::Padding]);
        later(net, self.0);
        let (mut window, mut count, mut total) = (10, 10, 0);
        for one in flight.chunks(1) {
            (window, count) = (window + 1, count - 1);
            let part = (window as u64 / (self.0 / 1_000_000).max(3)).max(1) as usize;
            let want = if count + part <= window {
                window - count
            } else {
                0
            };
            if total + want > 9 {
                return;
            }
            let new = more(net, &mut peer, &[ack(one)]).len();
            assert_eq!(new, want, "{part} at least");
            (count, total) = (count + new, total + new);
        }
    }
}

/// a window of many packets, opened by single ACKs
struct Pages;
impl wire::Play for Pages {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let (mut peer, _) = flood(net, 0);
        let mut window = 10;
        let mut flight = more(net, &mut peer, &[rfc::Frame::Padding]);
        for _ in 0..6 {
            window += flight.len();
            flight = more(net, &mut peer, &[ack(&flight)]);
        }
        let mut count = flight.len();
        for one in flight.chunks(1) {
            (window, count) = (window + 1, count - 1);
            let new = more(net, &mut peer, &[ack(one)]).len();
            let want = if window - count < 21 {
                0
            } else {
                window - count
            };
            assert_eq!(new, want, "a third of 63 pages at once");
            count += new;
        }
    }
}

#[test]
fn part() {
    for trip in [100_000, 3_999_000, 4_000_000, 100_000_000] {
        wire::run(Part(trip), Some(stream::Side::Server));
    }
    wire::run(Pages, Some(stream::Side::Server));
}
