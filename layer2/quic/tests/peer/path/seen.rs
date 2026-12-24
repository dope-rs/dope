use crate::common::{far, rfc, wire};
use dope_quic::stream;
use std::{collections, ops};

/// a peer that has sent packet 0, a bare ACK
fn begin(net: &mut wire::Wire<'_, '_, '_>) -> far::Far {
    use crate::common::far::connect;
    let mut peer = connect(net, far::params());
    peer.ack(net);
    peer.heard.clear();
    peer
}

/// delivers packets with these numbers together, ack-eliciting or not
fn give(net: &mut wire::Wire<'_, '_, '_>, peer: &far::Far, numbers: &[u64], asks: bool) {
    for &number in numbers {
        let page = peer.bent(0, (number, 4), &[u8::from(asks)]);
        peer.give(net, &page);
    }
}

/// sends a new stream in a packet with this number
fn ask(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far, number: u64, index: u64) {
    let mut frames = Vec::new();
    far::part(index, 0, b"seen", true).write(&mut frames);
    peer.give(net, &peer.bent(0, (number, 4), &frames));
    peer.heard.clear();
    peer.pass(net);
}

fn is_heard(peer: &far::Far, index: u64) -> bool {
    far::frames(peer).any(|frame| frame == far::part(index, 0, b"seen", true))
}

/// the packet has this ACK and only padding
fn alone(packet: &far::Heard, want: &[u8]) {
    let (ack, rest) = packet.bytes.split_at(want.len());
    assert_eq!(ack, want);
    assert!(rest.iter().all(|byte| *byte == 0), "{:02x?}", packet.bytes);
    assert!(matches!(packet.frames()[0], rfc::Frame::Ack(_)));
}

/// exactly one packet is sent, with this ACK alone
fn only(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far, want: &[u8]) {
    peer.heard.clear();
    peer.pass(net);
    let [packet] = &peer.heard[..] else {
        panic!("{} packets for {want:?}", peer.heard.len())
    };
    alone(packet, want);
}

fn quiet(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far) {
    peer.heard.clear();
    peer.pass(net);
    assert!(peer.heard.is_empty(), "{:?}", peer.heard);
}

struct Order;
impl wire::Play for Order {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use dope::timer::Span;
        let mut peer = begin(net);
        give(net, &peer, &[1], true);
        quiet(net, &mut peer);
        assert_eq!(net.rest, Span::ms(25));
        give(net, &peer, &[2], true);
        only(net, &mut peer, &[2, 2, 0, 0, 2]);
        let more: Vec<_> = (3..13).collect();
        give(net, &peer, &more, true);
        only(net, &mut peer, &[2, 12, 0, 0, 12]);
        net.after(1000);
        quiet(net, &mut peer);
    }
}

#[test]
fn order() {
    wire::run(Order, Some(stream::Side::Client));
}

struct Wait;
impl wire::Play for Wait {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = begin(net);
        let start = net.now.ns();
        give(net, &peer, &[1], true);
        give(net, &peer, &[2], false);
        for later in [0, 24_999_999] {
            net.now = dope_test::Clock::at(start + later);
            quiet(net, &mut peer);
        }
        net.now = dope_test::Clock::at(start + 25_000_000);
        only(net, &mut peer, &[2, 2, 0x4c, 0x35, 0, 2]);
        give(net, &peer, &[3], false);
        net.after(1000);
        quiet(net, &mut peer);

        let start = net.now.ns();
        give(net, &peer, &[4], true);
        give(net, &peer, &[6], false);
        quiet(net, &mut peer);
        net.now = dope_test::Clock::at(start + 5_000_000);
        net.drive.work.host.mode.mail = 1;
        give(net, &peer, &[5], false);
        peer.pass(net);
        let ack = |frame: &rfc::Frame<'_>| matches!(frame, rfc::Frame::Ack(_));
        let mut bytes = Vec::new();
        for frame in far::frames(&peer).filter(ack) {
            frame.write(&mut bytes);
        }
        assert_eq!(bytes, [2, 6, 0x42, 0x71, 0, 6]);
        assert!(far::frames(&peer).any(|frame| frame == rfc::Frame::Datagram(&[2; 100])));
    }
}

#[test]
fn wait() {
    wire::run(Wait, Some(stream::Side::Client));
}

const GAPS: [u8; 11] = [2, 9, 0, 3, 0, 1, 1, 0, 0, 0, 1];

/// receives 0, 1, 3, 5, 6 and 9 out of order, 5 is ack-eliciting
fn holes(net: &mut wire::Wire<'_, '_, '_>) -> far::Far {
    let mut peer = begin(net);
    give(net, &peer, &[1], false);
    give(net, &peer, &[5], true);
    give(net, &peer, &[6, 3, 9], false);
    only(net, &mut peer, &GAPS);
    peer
}

struct Gaps;
impl wire::Play for Gaps {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = holes(net);
        net.after(1000);
        quiet(net, &mut peer);
    }
}

#[test]
fn gaps() {
    wire::run(Gaps, Some(stream::Side::Client));
}

struct Join;
impl wire::Play for Join {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = begin(net);
        give(net, &peer, &[2, 4], true);
        only(net, &mut peer, &[2, 4, 0, 2, 0, 0, 0, 0, 0]);
        give(net, &peer, &[3], true);
        only(net, &mut peer, &[2, 4, 0, 1, 2, 0, 0]);
        give(net, &peer, &[1], true);
        only(net, &mut peer, &[2, 4, 0, 0, 4]);
    }
}

#[test]
fn join() {
    wire::run(Join, Some(stream::Side::Client));
}

struct Copy;
impl wire::Play for Copy {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = holes(net);
        let junk = net.drive.work.host.notes.tally.junk;
        for (count, number) in [0, 1, 3, 5, 6, 9].into_iter().enumerate() {
            ask(net, &mut peer, number, 0);
            assert!(peer.heard.is_empty(), "{number} counted twice");
            assert_eq!(
                net.drive.work.host.notes.tally.junk,
                junk + 1 + count as u64
            );
        }
        ask(net, &mut peer, 2, 0);
        assert!(is_heard(&peer, 0));
        give(net, &peer, &[4], true);
        only(net, &mut peer, &[2, 9, 0, 1, 0, 1, 6]);
    }
}

#[test]
fn copy() {
    wire::run(Copy, Some(stream::Side::Client));
}

struct Many;
impl wire::Play for Many {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = begin(net);
        let numbers: Vec<_> = (2..=198).step_by(2).collect();
        let mut last = Vec::new();
        for numbers in numbers.chunks(50) {
            give(net, &peer, numbers, true);
            peer.heard.clear();
            peer.pass(net);
            last = peer.heard.pop().expect("ACK").bytes;
        }
        let mut want = vec![2, 0x40, 198, 0, 31, 0];
        want.extend([0; 62]);
        assert_eq!(last[..want.len()], want);
        let runs = (68..100).rev().map(|half| 2 * half..2 * half + 1).collect();
        let rfc::Frame::Ack(ack) = rfc::Frame::read(&mut &last[..]) else {
            panic!("ACK")
        };
        assert_eq!(ack, rfc::Ack { delay: 0, runs });
        for number in [0, 133, 134] {
            ask(net, &mut peer, number, 0);
            assert!(peer.heard.is_empty(), "{number} is too old");
        }
        ask(net, &mut peer, 135, 0);
        assert!(is_heard(&peer, 0));
    }
}

#[test]
fn many() {
    wire::run(Many, Some(stream::Side::Client));
}

struct Forget;
impl wire::Play for Forget {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = begin(net);
        give(net, &peer, &[1, 5, 6, 3], false);
        ask(net, &mut peer, 9, 0);
        assert!(is_heard(&peer, 0));
        let [packet] = &peer.heard[..] else {
            panic!("an answer")
        };
        let ack = packet.frames().into_iter().find_map(|frame| match frame {
            rfc::Frame::Ack(ack) => Some(ack),
            _ => None,
        });
        let mut bytes = Vec::new();
        ack.expect("it rides").write(&mut bytes);
        assert_eq!(bytes, GAPS);
        let told = packet.number;
        give(net, &peer, &[10], true);
        quiet(net, &mut peer);
        let mut frames = one(told);
        frames.push(1);
        peer.give(net, &peer.bent(0, (11, 4), &frames));
        only(net, &mut peer, &[2, 11, 0, 0, 1]);
        for number in [2, 4, 8] {
            ask(net, &mut peer, number, 1);
            assert!(peer.heard.is_empty(), "{number} is behind what is settled");
        }
    }
}

#[test]
fn forget() {
    wire::run(Forget, Some(stream::Side::Client));
}

/// a model of the received packet numbers, kept in a plain set
#[derive(Default)]
struct Book {
    set: collections::BTreeSet<u64>,
    /// lower numbers are ignored
    floor: u64,
    asks: u32,
    soon: bool,
}

impl Book {
    fn next(&self) -> u64 {
        self.set.last().map_or(0, |last| last + 1)
    }

    /// ranges, highest first
    fn runs(&self) -> Vec<ops::Range<u64>> {
        let mut runs = Vec::<ops::Range<u64>>::new();
        for &number in self.set.iter().rev() {
            match runs.last_mut() {
                Some(run) if run.start == number + 1 => run.start = number,
                _ => runs.push(number..number + 1),
            }
        }
        runs
    }

    fn is_new(&self, number: u64) -> bool {
        number >= self.floor && !self.set.contains(&number)
    }

    fn note(&mut self, number: u64, asks: bool) {
        if asks && !self.soon {
            self.asks += 1;
            self.soon = self.asks == 2 || number != self.next();
        }
        self.set.insert(number);
        if let Some(last) = self.runs().get(32) {
            self.floor = last.end;
            self.set = self.set.split_off(&last.end);
        }
    }

    /// the peer has received an ACK for all below `next`
    fn settle(&mut self, next: u64) {
        if next > self.floor {
            self.floor = next;
            self.set = self.set.split_off(&next.min(self.next() - 1));
        }
    }

    /// an ACK with as many ranges as fit in `room`
    fn ack(&mut self, room: usize) -> Option<Vec<u8>> {
        let mut runs = self.runs();
        while !runs.is_empty() {
            let mut out = Vec::new();
            let some = runs.clone();
            (rfc::Ack {
                delay: 0,
                runs: some,
            })
            .write(&mut out);
            if out.len() <= room {
                (self.asks, self.soon) = (0, false);
                return Some(out);
            }
            runs.pop();
        }
        None
    }
}

/// size of the frames before the ACK of a packet, and the ACK
fn split(packet: &far::Heard) -> (usize, Option<&[u8]>) {
    let mut rest = &packet.bytes[..];
    while !rest.is_empty() {
        let at = packet.bytes.len() - rest.len();
        match rfc::Frame::read(&mut rest) {
            rfc::Frame::Ack(_) => {
                let end = packet.bytes.len() - rest.len();
                return (at, Some(&packet.bytes[at..end]));
            }
            rfc::Frame::Padding => return (at, None),
            _ => {}
        }
    }
    (packet.bytes.len(), None)
}

/// an ACK for this packet alone
fn one(number: u64) -> Vec<u8> {
    use crate::path::pace::ack;
    let mut out = Vec::new();
    ack(&[number]).write(&mut out);
    out
}

/// frame bytes in a packet of 1200 bytes, in whole cipher blocks
const ROOM: usize = 1152;
/// stream data that fills it completely
const FULL: usize = ROOM - 4;

/// a peer that accepts packets up to 1200 bytes
fn narrow(net: &mut wire::Wire<'_, '_, '_>, number: u64) -> far::Far {
    use crate::common::far::guest;
    let mut said = far::params();
    (said.mtu, said.data) = (1200, 1 << 30);
    let mut peer = guest(said, number);
    peer.meet::<3>(net);
    peer.ack(net);
    peer.heard.clear();
    peer
}

/// requests an echo of this stream and size, in packet `number`
fn want(net: &mut wire::Wire<'_, '_, '_>, peer: &far::Far, number: u64, echo: (u64, usize)) {
    let mut frames = Vec::new();
    far::part(echo.0, 0, &vec![7; echo.1], true).write(&mut frames);
    peer.give(net, &peer.bent(0, (number, 4), &frames));
}

struct Room(u64);
impl wire::Play for Room {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut dice = wire::dice(self.0);
        let mut peer = narrow(net, 0);
        let mut book = Book::default();
        book.note(0, false);
        let mut told = None;
        for index in 0..100 {
            let mut numbers = Vec::new();
            let mut end = book.next();
            for _ in 0..=dice.roll(32) {
                let start = end + (dice.word() >> dice.pick(&[59, 51, 36, 34])) + 1;
                end = start + 1 + dice.roll(3) as u64;
                numbers.extend(start..end);
            }
            for some in numbers.chunks(50) {
                give(net, &peer, some, false);
                quiet(net, &mut peer);
            }
            for number in numbers {
                book.note(number, false);
            }

            let mut frames = Vec::new();
            let ours = peer.seen.ack(32, net.now).expect("ours");
            ours.write(&mut frames);
            if let Some(next) = told.take() {
                book.settle(next);
            }
            let bytes = vec![index as u8; ROOM - 5 - dice.roll(150)];
            far::part(index, 0, &bytes, true).write(&mut frames);
            peer.give(net, &peer.bent(0, (end + 1, 4), &frames));
            book.note(end + 1, true);
            peer.heard.clear();
            peer.pass(net);

            assert_eq!(
                far::frames(&peer).next(),
                Some(far::part(index, 0, &bytes, true))
            );

            let (used, ack) = split(&peer.heard[0]);
            if ack.is_none() {
                assert_eq!(book.ack(ROOM - used), None, "{used} bytes used");
                peer.heard.remove(0);
            }
            let packet = peer.heard.first().expect("an ACK that is due");
            let (used, ack) = split(packet);
            assert_eq!(ack, book.ack(ROOM - used).as_deref(), "{used} bytes used");
            if packet.frames().iter().any(rfc::Frame::is_asking) {
                told = Some(book.next());
            }
        }
    }
}

#[test]
fn room() {
    for seed in 0..8 {
        wire::run(Room(seed), Some(stream::Side::Client));
    }
}

struct Full;
impl wire::Play for Full {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = narrow(net, 0);
        want(net, &peer, 2, (0, FULL));
        peer.pass(net);
        let [echo, ack] = &peer.heard[..] else {
            panic!("{} packets, 1 is missing", peer.heard.len())
        };
        assert_eq!(split(echo), (ROOM, None));
        alone(ack, &[2, 2, 0, 1, 0, 0, 0]);
        quiet(net, &mut peer);

        let mut peer = narrow(net, 1);
        want(net, &peer, 1, (0, 4));
        want(net, &peer, 2, (1, FULL - 8));
        peer.pass(net);
        let [echo, ack] = &peer.heard[..] else {
            panic!("{} packets for two in their order", peer.heard.len())
        };
        assert_eq!(split(echo), (ROOM, None));
        alone(ack, &[2, 2, 0, 0, 2]);
        quiet(net, &mut peer);

        let mut peer = narrow(net, 2);
        want(net, &peer, 1, (0, FULL));
        peer.pass(net);
        let [echo] = &peer.heard[..] else {
            panic!("{} packets for one in its order", peer.heard.len())
        };
        assert_eq!(split(echo), (ROOM, None));
        net.now = dope_test::Clock::at(net.now.ns() + 24_999_999);
        quiet(net, &mut peer);
        net.now = dope_test::Clock::at(net.now.ns() + 1);
        only(net, &mut peer, &[2, 1, 0x4c, 0x35, 0, 1]);
    }
}

/// without room for the ACK it goes in a second packet if due, else when its delay ends
#[test]
fn full() {
    wire::run(Full, Some(stream::Side::Client));
}

struct Dry;
impl wire::Play for Dry {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::dial;
        let mut peer = narrow(net, 0);
        let mut guests: Vec<_> = (1..=9).map(|number| dial(net, number)).collect();
        let mut left = 63;
        for guest in &mut guests {
            guest.send(net, &[far::part(0, 0, b"L64", true)]);
            left -= guest.heard.len();
        }
        assert_eq!(left, 1, "a page for the echo and none for the ACK");
        want(net, &peer, 2, (0, FULL));
        peer.pass(net);
        let [echo] = &peer.heard[..] else {
            panic!("{} packets out of one page", peer.heard.len())
        };
        assert_eq!(split(echo), (ROOM, None));
        quiet(net, &mut peer);
        guests[0].turn(net, &[]);
        net.pass();
        let sent = net.sent();
        assert_eq!(sent[0].to, peer.from, "the first page that is back");
        peer.open(&sent[0], net);
        alone(&peer.heard[0], &[2, 2, 0, 1, 0, 0, 0]);
    }
}

#[test]
fn dry() {
    wire::run(Dry, Some(stream::Side::Client));
}

struct Over;
impl wire::Play for Over {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut dice = wire::dice(0x0ac4);
        let mut peer = narrow(net, 0);
        let mut book = Book::default();
        book.note(0, false);
        let mut index = 0;
        for turn in 0..3_000 {
            for _ in 0..1 + dice.roll(3) {
                let number = book.next() + dice.roll(4) as u64 / 2;
                let mut frames = Vec::new();
                if let Some(ours) = peer.seen.ack(32, net.now) {
                    ours.write(&mut frames);
                }
                let bytes = vec![7; dice.pick(&[8, FULL]) - dice.roll(8)];
                far::part(index, 0, &bytes, true).write(&mut frames);
                index += 1;
                peer.give(net, &peer.bent(0, (number, 4), &frames));
                book.note(number, true);
            }
            peer.heard.clear();
            peer.pass(net);
            if peer.heard.iter().any(|packet| split(packet).1.is_some()) {
                (book.asks, book.soon) = (0, false);
            }
            assert!(!book.soon, "turn {turn}");
        }
    }
}

/// no ACK stays due after a turn, except without a page (`dry`) or a validated address (`moved::shut`)
#[test]
fn over() {
    wire::run(Over, Some(stream::Side::Client));
}

struct Storm;
impl wire::Play for Storm {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut dice = wire::dice(0x549b_32ac);
        let mut peer = begin(net);
        let mut book = Book::default();
        book.note(0, false);
        let mut told = None;
        for turn in 0..5_000 {
            for _ in 0..1 + dice.roll(7) {
                let number = (book.next() + 12).saturating_sub(dice.roll(192) as u64);
                let is_new = book.is_new(number);
                let mut frames = Vec::new();
                if is_new && let Some((ours, next)) = told.take() {
                    frames = one(ours);
                    book.settle(next);
                }
                frames.push(1);
                peer.give(net, &peer.bent(0, (number, 4), &frames));
                if is_new {
                    book.note(number, true);
                }
            }
            net.drive.work.host.mode.mail = u32::from(dice.roll(16) == 0);
            peer.heard.clear();
            peer.pass(net);
            if peer.heard.is_empty() {
                assert!(!book.soon, "turn {turn}");
                net.after(25);
                peer.pass(net);
            }
            if book.asks == 0 {
                assert!(peer.heard.iter().all(|packet| split(packet).1.is_none()));
                continue;
            }
            let [packet] = &peer.heard[..] else {
                panic!("turn {turn}: {} packets", peer.heard.len())
            };
            let rfc::Frame::Ack(ack) = packet
                .frames()
                .into_iter()
                .find(|frame| matches!(frame, rfc::Frame::Ack(_)))
                .expect("ACK")
            else {
                panic!("ACK")
            };
            assert_eq!(ack.runs, book.runs(), "turn {turn}");
            (book.asks, book.soon) = (0, false);
            if packet.frames().iter().any(rfc::Frame::is_asking) {
                told = Some((packet.number, book.next()));
            }
        }
        assert_eq!(net.drive.work.host.closed, [""; 0]);
    }
}

#[test]
fn storm() {
    wire::run(Storm, Some(stream::Side::Client));
}
