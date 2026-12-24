use dope::{queue, timer, wake};
use dope_manifold::worker;
use dope_sys::ring;
use dope_test::Stock as _;
use std::{mem, num};

const PLAN: ring::Plan = ring::Plan {
    entries: ring::Depth::fixed::<16>(),
    returns: ring::Depth::fixed::<32>(),
    files: num::NonZeroU32::new(16).expect("files"),
};

#[derive(Default)]
struct Seen(Vec<u8>);

impl worker::Host for Seen {
    type Log = ();
}

struct Hear<const N: u32>;

impl<const N: u32> worker::Wide for Hear<N> {
    type Own = Self;
    const WIDTH: u8 = 1;
    const BELLS: wake::Size = wake::Size::NONE;
    const NEED: u32 = 0;
    const MORE: u32 = 0;
    const LAND: u32 = N;
}

impl<'d, A: worker::Nat, const N: u32> worker::Kinds<'d, A> for Hear<N> {
    type Host = Seen;

    fn land<K: ring::raw::Kernel>(
        &mut self,
        batch: &mut queue::Batch<'_, 'd, queue::Three, K>,
        _: timer::Tick,
        host: &mut Self::Host,
        _: &'d wake::Bell,
    ) -> worker::Run {
        let Some((receipt, _)) = batch.once::<queue::Tag<0>, queue::Poll>() else {
            return worker::Run::None;
        };
        let (id, result, _) = receipt.read();
        result.expect("ready");
        host.0.push(id as u8);
        worker::Run::Some
    }

    fn rest(&mut self, now: timer::Tick, _: &mut Self::Host) -> timer::Due {
        now.until(timer::Span::ms(5000))
    }
}

enum Byte {}

impl queue::Field for Byte {
    const ID: u8 = 1;
}

impl queue::Size for Byte {
    const SIZE: usize = 1;
}

struct Send<'d> {
    lane: queue::Slot<'d>,
    wave: queue::Wave<'d, Byte, &'d [u8]>,
    sent: usize,
}

impl worker::Wide for Send<'_> {
    type Own = Self;
    const WIDTH: u8 = 1;
    const BELLS: wake::Size = wake::Size::NONE;
    const NEED: u32 = 0;
    const MORE: u32 = 0;
}

impl<'d, A: worker::Nat> worker::Kinds<'d, A> for Send<'d> {
    type Host = Seen;

    fn call<K: ring::raw::Kernel>(
        &mut self,
        _: timer::Tick,
        host: &mut Self::Host,
        ring: &mut queue::Ring<'d, K>,
        _: &'d wake::Bell,
    ) {
        for id in &host.0[self.sent..] {
            let mut berth = self.wave.berth().expect("berth");
            berth.space().cut(1).expect("room")[0] = *id;
            let slots = ring.room::<queue::One>().expect("slots");
            let _ = berth.send(0, slots, self.lane);
        }
        self.sent = host.0.len();
    }
}

fn polls<'d, K: ring::raw::Kernel>(
    ring: &mut queue::Ring<'d, K>,
    files: &queue::Files<'d>,
    rows: u32,
) {
    for id in 0..10 {
        let slots = ring.room::<queue::One>().expect("slot");
        let _ = slots.ask::<queue::Poll, queue::Tag<0>>(files.at(id % rows), id);
    }
    let now = ring.now();
    ring.enter(now, timer::Due::PAST);
}

struct Room(queue::Room);

impl dope_test::Stock for Room {
    type Bed<'d> = [mem::MaybeUninit<queue::Load<&'d [u8]>>; 1];
}

/// ten completions, `N` per pass; returns what was sent
fn batch<const N: u32>() -> Vec<u8> {
    use dope_test::play::{Engine, Net};
    let [count, size] = [20, 32].map(|n| num::NonZeroU32::new(n).expect("size"));
    let room = queue::Room::new(count, size).expect("room");
    let net = Net::new();
    Room(room).open::<Engine, _>(&PLAN, |site| {
        use dope_test::play::{Lab, What};
        let files = site.ring.files(3).expect("files");
        polls(site.ring, &files, 2);
        for id in 0..10 {
            net.at(1 + id % 2).done(What::Poll);
        }
        let field = site.ring.lease().expect("field");
        let send = Send {
            lane: files.at(2),
            wave: queue::Wave::new(field, site.store.0.bytes(), site.bed),
            sent: 0,
        };
        let work = dope_manifold::worker::Worker {
            ring: site.ring,
            bell: site.bell,
            kinds: (Hear::<N>, send),
            host: Seen::default(),
        };
        let mut lab = Lab {
            now: work.ring.now(),
            net: net.clone(),
            work,
        };
        for count in 1..=10 {
            lab.pass();
            let seen = if N == 1 { count } else { 10 };
            assert_eq!(lab.work.host.0.len(), seen);
            assert_eq!(&net.log()[10..], vec![What::Now; seen]);
            if seen == 10 {
                break;
            }
        }
        assert!(lab.work.ring.batch::<queue::One>().front().is_none());
        net.at(3).got()
    })
}

#[test]
fn order() {
    use dope::native::Engine;
    let all = (0..10).collect::<Vec<_>>();
    assert_eq!(batch::<1>(), all);
    assert_eq!(batch::<{ u32::MAX }>(), all);
    ().open::<Engine, _>(&PLAN, |site| {
        use dope_manifold::chore::Idle;
        use std::{ops::ControlFlow, os::fd::AsFd};
        let files = site.ring.files(10).expect("files");
        for row in 0..10 {
            use std::io::pipe;
            let (end, _) = pipe().expect("pipe");
            let slot = files.at(row);
            site.ring.install(slot, end.as_fd()).expect("install");
        }
        polls(site.ring, &files, 10);
        let mut worker = dope_manifold::worker::Worker {
            ring: site.ring,
            bell: site.bell,
            kinds: Hear::<1>,
            host: Seen::default(),
        };
        let mut idle = Idle::NEW;
        let start = worker.ring.now();
        for count in 1..=10 {
            let now = worker.ring.now();
            let rest = Ok(ControlFlow::Continue(timer::Due::PAST));
            assert_eq!(worker.step(now, &mut idle), rest);
            assert_eq!(worker.host.0.len(), count);
            worker.ring.enter(now, timer::Due::PAST);
        }
        let now = worker.ring.now();
        assert!(now.since(start) < timer::Span::ms(1000));
        let rest = Ok(ControlFlow::Continue(now.until(timer::Span::ms(5000))));
        assert_eq!(worker.step(now, &mut idle), rest);
    });
}
