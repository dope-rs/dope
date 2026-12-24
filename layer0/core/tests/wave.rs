use dope::{queue, timer};
use dope_sys::ring;
use o3::{data::bytes, proof::region};
use std::{io::Read as _, io::Write as _, mem, net, os::fd::AsFd as _, rc, time};

pub mod common;
pub mod sealed;

enum Tag {}
enum Pool {}

struct Cut {
    sent: Result<u32, dope_sys::ring::Transfer>,
    rest: Vec<u8>,
    load: Option<Rest>,
}

type Body = rc::Rc<[u8]>;
type Rest = bytes::Rest<Body>;

const MOST: usize = 4096;
const COUNT: usize = 3;
const WAIT: Option<time::Duration> = Some(time::Duration::from_secs(3));

const PLAN: ring::Plan = common::Setup::plan::<16, 16, 4>();

impl Cut {
    fn new(
        wave: &mut queue::Wave<'_, Tag, Body>,
        short: Result<queue::Short<'_, Tag, Body>, dope_sys::ring::Transfer>,
    ) -> Self {
        let sent = short.as_ref().map(|short| short.sent).map_err(|lost| *lost);
        let (rest, load) = short.map_or((&[][..], None), |short| wave.rest(short));
        let rest = rest.to_vec();
        Self { sent, rest, load }
    }
}

/// `body` without its first `count` bytes
fn behind(body: &Body, count: usize) -> Rest {
    let mut rest = Rest::from(body.clone());
    rest.take(count);
    rest
}

impl queue::Field for Tag {
    const ID: u8 = 1;
}

impl queue::Size for Tag {
    const SIZE: usize = MOST;
}

impl queue::Field for Pool {
    const ID: u8 = 2;
}

impl queue::Size for Pool {
    const SIZE: usize = 32;
}

#[derive(Clone, Copy)]
enum Run {
    Whole,
    Short,
    Load,
    Gone,
    Order,
    Unread,
    Over(bool),
}

/// hands everything to the kernel and reads no completion
fn go<K: ring::raw::Kernel>(ring: &mut queue::Ring<'_, K>) {
    ring.enter(common::NOW, timer::Due::PAST);
    if K::AWAY {
        let _ = ring.batch::<queue::Zero>().hand();
    }
}

struct Desk<'r, 'd, K: ring::raw::Kernel> {
    ring: &'r mut queue::Ring<'d, K>,
    wave: queue::Wave<'d, Tag, Body>,
    basin: queue::Basin<'d, Pool, 4>,
    slot: queue::Slot<'d>,
    peer: net::TcpStream,
}

impl<'d, K: ring::raw::Kernel> Desk<'_, 'd, K> {
    fn say(&mut self, note: u32, bytes: &[u8]) {
        let slots = common::Setup::slots::<queue::One>(self.ring);
        let mut berth = self.wave.berth().expect("berth");
        let place = berth.space().cut(bytes.len()).expect("room");
        place.copy_from_slice(bytes);
        let _ = berth.send(note, slots, self.slot);
    }

    fn haul(
        &mut self,
        (note, most): (u32, Option<usize>),
        head: &[u8],
        load: Rest,
    ) -> Option<queue::Slots<'_, 'd, queue::Zero>> {
        let slots = common::Setup::slots::<queue::One>(self.ring);
        let mut berth = self.wave.berth().expect("berth");
        let place = berth.space().cut(head.len()).expect("room");
        place.copy_from_slice(head);
        let hold = berth.hold().ok()?;
        Some(match most {
            None => hold.send(note, load, slots, self.slot),
            Some(most) => hold.piece(note, load, most, slots, self.slot),
        })
    }

    fn place(&mut self) -> *const u8 {
        let mut berth = self.wave.berth().expect("berth");
        berth.space().rest().as_ptr()
    }

    fn hand(&mut self) {
        let mut batch = self.ring.batch::<queue::Zero>();
        self.wave.handed(&batch.hand().expect("an empty queue"));
    }

    fn take(&mut self) -> Vec<(u32, Cut)> {
        let mut shorts = Vec::new();
        let mut batch = self.ring.batch::<queue::Zero>();
        let handed = if K::AWAY {
            batch.hand()
        } else {
            batch.handed()
        };
        self.wave.handed(&handed.expect("an empty queue"));
        while let Some(event) = batch.front() {
            let landed = event.once::<Tag, queue::Now>();
            let (note, short, _) = self.wave.land(landed.ok().expect("wave completion").0);
            shorts.push((note, Cut::new(&mut self.wave, short)));
        }
        shorts
    }

    fn enter(&mut self) -> Vec<(u32, Cut)> {
        self.ring.enter(common::NOW, timer::Due::PAST);
        self.take()
    }

    fn read(&mut self, count: usize) -> Vec<u8> {
        let mut bytes = vec![0; count];
        self.peer
            .read_exact(&mut bytes)
            .expect("read submitted bytes");
        bytes
    }

    fn fill(&mut self) -> usize {
        let mut all = 0;
        loop {
            let bytes = [b'a' + (all / MOST % 26) as u8; MOST];
            self.say(3, &bytes);
            let shorts = self.enter();
            let [(3, short)] = shorts.as_slice() else {
                assert!(shorts.is_empty());
                all += MOST;
                continue;
            };
            let count = short.sent.expect("partial send") as usize;
            assert!(count < MOST);
            assert_eq!(short.rest, &bytes[count..]);
            assert!(short.load.is_none());
            return all + count;
        }
    }

    fn whole(&mut self) {
        let first = self.place();
        for (note, text) in [(7, &b"first"[..]), (9, b"second"), (11, b"")] {
            self.say(note, text);
        }
        assert!(self.enter().is_empty());
        assert_eq!(self.place(), first, "nobody spoke, all of it is free");
        assert_eq!(self.read(11), b"firstsecond");
        for turn in 1..=COUNT {
            assert!(self.wave.is_ready() && !self.wave.is_full());
            self.say(2, &[b'.'; MOST]);
            assert_eq!(self.wave.is_full(), turn == COUNT);
        }
        assert!(!self.wave.is_ready() && self.wave.berth().is_none());
        self.hand();
        assert!(self.wave.is_ready() && !self.wave.is_full());
        assert_eq!(self.place(), first);
        assert_eq!(self.read(COUNT * MOST), [b'.'; COUNT * MOST]);
        assert!(self.take().is_empty());
    }

    fn short(&mut self) {
        let all = self.fill();
        self.say(4, b"none");
        self.say(5, b"never");
        let shorts = self.enter();
        for ((note, short), text) in shorts.iter().zip([(4, &b"none"[..]), (5, b"never")]) {
            assert_eq!((*note, &short.rest[..]), text);
            assert_eq!(short.sent, Ok(0));
        }
        assert_eq!(shorts.len(), 2);
        let got = self.read(all);
        for (at, part) in got.chunks(MOST).enumerate() {
            assert!(part.iter().all(|byte| *byte == b'a' + (at % 26) as u8));
        }
        self.say(6, b"more");
        assert!(self.enter().is_empty());
        assert_eq!(self.read(4), b"more");
    }

    fn unread(&mut self) {
        let all = self.fill();
        assert!(self.take().is_empty());
        let texts = [&b"none"[..], b"never", b"third", b"and the last"];
        let mut places = Vec::new();
        for (note, text) in (4..).zip(texts) {
            places.push(self.place());
            self.say(note, text);
            self.hand();
            self.hand();
        }
        places.sort_unstable();
        places.dedup();
        assert_eq!(places.len(), 4, "a side that waits was given again");
        let shorts = self.take();
        let seen = shorts.iter().map(|(note, short)| (*note, &short.rest[..]));
        assert!(seen.eq((4..).zip(texts)));
        self.hand();
        let free = self.place();
        self.read(all);
        self.say(9, b"on");
        assert!(self.enter().is_empty());
        assert_eq!(self.place(), free);
        assert_eq!(self.read(2), b"on");
    }

    fn pop(&mut self, shorts: &mut Vec<(u32, Cut)>) {
        let mut batch = self.ring.batch::<queue::Zero>();
        while let Some(event) = batch.front() {
            let landed = event.once::<Tag, queue::Now>();
            let (note, short, _) = self.wave.land(landed.ok().expect("wave completion").0);
            shorts.push((note, Cut::new(&mut self.wave, short)));
        }
    }

    fn over(&mut self, heard: bool) {
        let all = self.fill();
        go(self.ring);
        let mut shorts = Vec::new();
        for first in [10, 20] {
            for note in first..first + 10 {
                self.say(note, &[note as u8; 8]);
            }
            if first == 10 {
                go(self.ring);
                if heard {
                    self.pop(&mut shorts);
                }
            }
        }
        for note in 30..33 {
            let mut batch = self.ring.batch::<queue::Zero>();
            if let Some(handed) = batch.hand() {
                self.wave.handed(&handed);
            }
            self.pop(&mut shorts);
            self.say(note, &[note as u8; 8]);
        }
        while shorts.len() < 23 {
            self.ring.enter(common::NOW, timer::Due::PAST);
            self.pop(&mut shorts);
        }
        for ((note, short), told) in shorts.iter().zip(10..33) {
            assert_eq!((*note, &short.rest[..]), (told, &[told as u8; 8][..]));
        }
        self.read(all);
    }

    fn load(&mut self) {
        let small = Body::from(&b"..body"[..]);
        assert!(self.haul((1, None), b"head", behind(&small, 2)).is_some());
        assert!(self.haul((2, None), b"", behind(&small, 5)).is_some());
        assert_eq!(rc::Rc::strong_count(&small), 3);
        assert!(self.enter().is_empty());
        assert_eq!(rc::Rc::strong_count(&small), 1);
        assert_eq!(self.read(9), b"headbodyy");
        // a cut one always comes back and says what is left, a whole one is silent
        for most in 4..=12 {
            assert!(
                self.haul((3, Some(most)), b"head", small.clone().into())
                    .is_some()
            );
            let count = most.min(4 + small.len());
            let mut shorts = self.enter();
            assert_eq!(shorts.len(), usize::from(most < 4 + small.len()));
            if let Some((note, short)) = shorts.pop() {
                assert_eq!((note, short.sent), (3, Ok(most as u32)));
                let load = short.load.expect("the rest of the body");
                assert!(short.rest.is_empty() && load.as_ref() == &small[most - 4..]);
            }
            assert_eq!(self.read(count), b"head..body"[..count]);
        }

        let large = Body::from(vec![b'x'; 8 << 20]);
        assert!(self.haul((4, None), b"head", behind(&large, 10)).is_some());
        let mut shorts = self.enter();
        let Some((4, short)) = shorts.pop() else {
            panic!("a load of {} bytes went whole", large.len())
        };
        let mut count = short.sent.expect("partial send") as usize;
        assert!(short.rest.is_empty() && count > 4);
        let mut load = short.load.expect("load");
        let left = large[6 + count..].as_ptr_range();
        assert_eq!(load.as_ref().as_ptr_range(), left);
        loop {
            let left = load.as_ref().as_ptr_range();
            assert!(self.haul((5, None), b"xxxx", load).is_some());
            let mut shorts = self.enter();
            let Some((5, short)) = shorts.pop() else {
                panic!("a load of {} bytes went whole", large.len())
            };
            load = short.load.expect("load");
            let more = short.sent.expect("partial send") as usize;
            if more == 0 {
                assert_eq!(&short.rest[..], b"xxxx");
                assert_eq!(load.as_ref().as_ptr_range(), left);
                break;
            }
            count += more;
        }
        drop(load);
        assert_eq!(rc::Rc::strong_count(&large), 1);

        let got = self.read(count);
        assert!(got.starts_with(b"headx") && got[4..].iter().all(|byte| *byte == b'x'));
        assert!(self.take().is_empty());
        while self.haul((1, None), b"", behind(&small, 6)).is_some() {}
        assert!((3..=2 * COUNT + 1).contains(&rc::Rc::strong_count(&small)));
        assert!(self.enter().is_empty());
        assert_eq!(rc::Rc::strong_count(&small), 1);
        assert!(self.haul((1, None), b"left behind", small.into()).is_some());
    }

    fn gone(self) {
        use dope_sys::socket::option::Kind;
        use std::thread::sleep;
        let Self {
            ring,
            mut wave,
            slot,
            peer,
            ..
        } = self;
        Kind::reset(&peer).expect("reset peer on close");
        drop(peer);
        sleep(time::Duration::from_millis(20));
        let mut berth = wave.berth().expect("berth");
        let place = berth.space().cut(4).expect("room");
        place.copy_from_slice(b"last");
        let _ = berth.send(8, common::Setup::slots::<queue::One>(ring), slot);
        let mut batch = common::End::wait(ring);
        let landed = common::End::land(batch.once::<Tag, queue::Now>());
        let (8, short, _) = wave.land(landed) else {
            panic!("another answer")
        };
        assert!(matches!(short, Err(dope_sys::ring::Transfer::Closed(_))));
    }

    fn order(&mut self) {
        loop {
            use dope::queue::{Full, Next, Pick, Picked, Two};
            self.peer.write_all(b"next").expect("write next input");
            let slots = common::Setup::slots::<Two>(self.ring);
            let mut berth = self.wave.berth().expect("berth");
            berth.space().cut(MOST).expect("room").fill(b'.');
            let slots = berth.send(1, slots, self.slot);
            let _ = self.basin.pick(slots, self.slot, 2, Next::Now, 0);
            let is_short = match common::End::wait(self.ring).once::<Tag, queue::Now>() {
                Some((receipt, _)) => {
                    let (1, short, _) = self.wave.land(receipt) else {
                        panic!("another answer")
                    };
                    assert!(short.expect("short send").sent < MOST as u32);
                    true
                }
                None => false,
            };
            let (2, Picked::Came(came), _) = self.basin.land(common::End::land(
                common::End::wait(self.ring).once::<Pool, Pick>(),
            )) else {
                panic!("no bytes")
            };
            let mut window = came.window;
            assert_eq!(window.as_ref(), b"next");
            self.basin
                .behind(&mut window, b"the ")
                .expect("prefix fits");
            assert_eq!(window.as_mut(), b"the next");
            assert_eq!(self.basin.behind(&mut window, b"x"), Err(Full));
            self.basin.give(window);
            self.basin.publish(4);
            assert!(self.take().is_empty());
            if is_short {
                return;
            }
        }
    }
}

impl<K: ring::raw::Kernel> queue::Start<K> for Run {
    type Store = [queue::Room; 2];
    type Bed<'d> = [mem::MaybeUninit<queue::Load<Body>>; 2 * COUNT];
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        _: region::Sprout<'d, ()>,
        [answers, windows]: &'d mut Self::Store,
        loads: &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        let door = common::Setup::door();
        let (server, peer) = door.pair();
        peer.set_read_timeout(WAIT).expect("limit peer read");
        let slot = ring.files(1).expect("file").at(0);
        ring.install(slot, server.as_fd()).expect("install sender");
        let field = ring.lease().expect("answers");
        let wave = queue::Wave::new(field, answers.bytes(), loads);
        let field = ring.lease().expect("windows");
        let mut basin =
            queue::Basin::open(field, windows.bytes(), ring).expect("register receive windows");
        basin.publish(4);
        basin.once();
        let mut desk = Desk {
            ring,
            wave,
            basin,
            slot,
            peer,
        };
        match self {
            Self::Whole => desk.whole(),
            Self::Short => desk.short(),
            Self::Load => desk.load(),
            Self::Gone => desk.gone(),
            Self::Order => desk.order(),
            Self::Unread => desk.unread(),
            Self::Over(heard) => desk.over(heard),
        }
    }
}

fn run(test: Run) {
    use native::{Look, Polled, Sleep};
    let mut store = [
        common::Setup::room::<{ 2 * COUNT as u32 }, { MOST as u32 + 16 }>(),
        common::Setup::room::<4, 64>(),
    ];
    queue::Ring::<native::Engine>::mount(&PLAN, &mut store, test).expect("mount wave ring");
    queue::Ring::<sealed::Engine>::mount(&PLAN, &mut store, test).expect("mount wave ring");
    queue::Ring::<Polled<Look>>::mount(&PLAN, &mut store, test).expect("look");
    queue::Ring::<Polled<Sleep>>::mount(&PLAN, &mut store, test).expect("sleep");
}

#[test]
fn whole() {
    run(Run::Whole);
}

#[test]
fn short() {
    run(Run::Short);
}

#[test]
fn load() {
    run(Run::Load);
}

#[test]
fn gone() {
    run(Run::Gone);
}

#[test]
fn order() {
    run(Run::Order);
}

#[test]
fn unread() {
    run(Run::Unread);
}

#[test]
fn over() {
    run(Run::Over(true));
    run(Run::Over(false));
}
