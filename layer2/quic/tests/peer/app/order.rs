use crate::common::{far, wire};
use dope_quic::stream;

struct Crowd {
    peer: far::Far,
    asks: Vec<(u32, usize)>,
    ages: Vec<u32>,
    turn: u32,
}

impl Crowd {
    const SIZE: usize = 16_384;

    fn new(net: &mut wire::Wire<'_, '_, '_>) -> Self {
        use crate::common::far::{connect, params};
        let mut said = params();
        said.data = 1 << 30;
        let mut peer = connect(net, said);
        peer.ack(net);
        Self {
            peer,
            asks: Vec::new(),
            ages: Vec::new(),
            turn: 0,
        }
    }

    fn turn(&mut self, net: &mut wire::Wire<'_, '_, '_>) -> usize {
        use crate::common::far::{frames, part};
        let mut mail = 0;
        for frame in frames(&self.peer) {
            use crate::common::rfc::Frame;
            match frame {
                Frame::Stream { id, bytes, .. } => {
                    let (begun, size) = &mut self.asks[id.index() as usize];
                    *size += bytes.len();
                    if *size == Self::SIZE {
                        self.ages.push(self.turn - *begun);
                    }
                }
                Frame::Datagram(_) => mail += 1,
                _ => {}
            }
        }
        self.peer.heard.clear();
        let count = self.ages.len() + 8;
        let new: Vec<_> = (self.asks.len()..count)
            .map(|n| part(n as u64, 0, b"L16", true))
            .collect();
        self.asks.resize(count, (self.turn, 0));
        self.peer.turn(net, &new);
        self.peer.pass(net);
        self.turn += 1;
        mail
    }
}

struct Order;
impl wire::Play for Order {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut crowd = Crowd::new(net);
        for _ in 0..80 {
            crowd.turn(net);
        }
        let left = crowd.asks.iter().filter(|ask| ask.1 != Crowd::SIZE);
        let left = left.map(|ask| crowd.turn - ask.0);
        let oldest = crowd.ages.iter().copied().chain(left).max();
        assert!(oldest < Some(6), "{:?}", crowd.ages);
    }
}

#[test]
fn order() {
    wire::run(Order, Some(stream::Side::Client));
}

struct Mail;
impl wire::Play for Mail {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use std::array::from_fn;
        let mut crowd = Crowd::new(net);
        for _ in 0..20 {
            crowd.turn(net);
        }
        net.drive.work.host.mode.mail = 1;
        let mail: [_; 20] = from_fn(|_turn| crowd.turn(net));
        assert!(mail[..4].contains(&1), "{mail:?}");
    }
}

#[test]
fn mail() {
    wire::run(Mail, Some(stream::Side::Client));
}

struct Alarm;
impl wire::Play for Alarm {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use dope_test::Clock;
        let mut crowd = Crowd::new(net);
        for _ in 0..20 {
            crowd.turn(net);
        }
        net.drive.work.host.mode.alarm = Some(Clock::at(net.now.ns() + 5_000_000));
        crowd.turn(net);
        crowd.peer.pass(net);
        net.after(6);
        crowd.peer.pass(net);
        assert_eq!(net.drive.work.host.mode.alarm, None);
    }
}

#[test]
fn alarm() {
    wire::run(Alarm, Some(stream::Side::Client));
}
