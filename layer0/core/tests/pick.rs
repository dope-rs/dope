use dope::{queue, timer};
use dope_sys::ring;
use o3::proof::region;
use std::{io::Write as _, net, os::fd::AsFd as _};

pub mod common;
pub mod sealed;

enum Tag {}

const PLAN: ring::Plan = common::Setup::plan::<8, 16, 3>();

impl queue::Field for Tag {
    const ID: u8 = 1;
}

impl queue::Size for Tag {
    const SIZE: usize = 16;
}

#[derive(Clone, Copy)]
enum Run {
    Once,
    Stays,
}

struct Desk<'r, 'd, K: ring::raw::Kernel> {
    ring: &'r mut queue::Ring<'d, K>,
    basin: queue::Basin<'d, Tag, 2>,
    slot: queue::Slot<'d>,
}

enum Got<'d> {
    More(queue::Window<'d, Tag>),
    Last(queue::Window<'d, Tag>),
    End,
    Lost(ring::Inbound),
}

impl<'d, K: ring::raw::Kernel> Desk<'_, 'd, K> {
    fn ask(&mut self, next: queue::Next, note: u32, most: u32) {
        let slots = common::Setup::slots::<queue::One>(self.ring);
        let _ = self.basin.pick(slots, self.slot, note, next, most);
        self.ring.enter(common::NOW, timer::Due::PAST);
    }

    fn next(&mut self, note: u32) -> Got<'d> {
        use dope::queue::{Pick, Picked};
        let (seen, read, _) = self.basin.land(common::End::land(
            common::End::wait(self.ring).once::<Tag, Pick>(),
        ));
        assert_eq!(seen, note);
        match read {
            Picked::Came(came) if came.stays => Got::More(came.window),
            Picked::Came(came) => Got::Last(came.window),
            Picked::Over(Ok(())) => Got::End,
            Picked::Over(Err(lost)) => Got::Lost(lost),
        }
    }

    fn give(&mut self, window: queue::Window<'d, Tag>) {
        self.basin.give(window);
        self.basin.publish(2);
    }

    fn last(&mut self, note: u32, bytes: &[u8]) -> queue::Window<'d, Tag> {
        let Got::Last(window) = self.next(note) else {
            panic!("goes on")
        };
        assert_eq!(window.as_ref(), bytes);
        window
    }

    fn more(&mut self, note: u32, bytes: &[u8]) {
        let Got::More(window) = self.next(note) else {
            panic!("ended")
        };
        assert_eq!(window.as_ref(), bytes);
        self.give(window);
    }

    fn both(&mut self, peer: &mut net::TcpStream, stays: bool) {
        use dope::queue::Full;
        use std::net::Shutdown;
        self.ask(queue::Next::Wait, 78, 4);
        peer.write_all(b"one ").expect("write peer input");
        let mut first = self.last(78, b"one ");
        self.basin
            .behind(&mut first, b"we say ")
            .expect("prefix fits");
        assert_eq!(first.as_mut(), b"we say one ");
        assert_eq!(self.basin.behind(&mut first, b"x"), Err(Full));
        self.ask(queue::Next::Now, 79, 3);
        peer.write_all(b"two").expect("write peer input");
        let second = self.last(79, b"two");
        peer.write_all(b"three").expect("write peer input");
        self.ask(queue::Next::Now, 80, 16);
        assert!(matches!(self.next(80), Got::Lost(ring::Inbound::Empty(_))));
        assert_eq!(first.as_ref(), b"we say one ");
        self.give(first);
        self.give(second);
        self.ask(queue::Next::Now, 81, 5);
        let third = self.last(81, b"three");
        self.give(third);

        self.ask(queue::Next::Wait, 83, 0);
        peer.write_all(&[b'x'; 40]).expect("write peer input");
        let mut left = 40;
        while left != 0 {
            let window = match self.next(83) {
                Got::More(window) if stays => window,
                Got::Last(window) if !stays => {
                    self.ask(queue::Next::Now, 83, 0);
                    window
                }
                Got::Lost(ring::Inbound::Empty(_)) if stays => {
                    self.ask(queue::Next::Now, 83, 0);
                    continue;
                }
                _ => panic!("another landing"),
            };
            assert_eq!(window.as_ref(), vec![b'x'; left.min(16)]);
            left -= window.as_ref().len();
            self.give(window);
        }
        peer.shutdown(Shutdown::Write).expect("half-close peer");
        assert!(matches!(self.next(83), Got::End));
        self.ask(queue::Next::Wait, 84, 9);
        assert!(matches!(self.next(84), Got::End));
    }

    fn budget(&mut self, peer: &mut net::TcpStream) {
        use dope::queue::Zero;
        self.ask(queue::Next::Wait, 1, 10);
        for bytes in [b"four", b"more"] {
            peer.write_all(bytes).expect("write peer input");
            self.more(1, bytes);
        }
        peer.write_all(b"beyond").expect("write peer input");
        let window = self.last(1, b"beyond");
        self.give(window);
        peer.write_all(b"unasked").expect("write peer input");
        self.ring.enter(common::NOW, timer::Due::PAST);
        assert!(self.ring.batch::<Zero>().front().is_none());
        self.ask(queue::Next::Now, 2, 7);
        let window = self.last(2, b"unasked");
        self.give(window);
        self.ask(queue::Next::Wait, 3, 16);
        common::End::ask(self.ring, self.slot);
        assert!(matches!(self.next(3), Got::End));
    }
}

impl<K: ring::raw::Kernel> queue::Start<K> for Run {
    type Store = queue::Room;
    type Bed<'d> = ();
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        _: region::Sprout<'d, ()>,
        room: &'d mut Self::Store,
        (): &'d mut (),
    ) where
        Self: 'd,
    {
        let slot = ring.files(1).expect("file").at(0);
        let field = ring.lease().expect("windows");
        let mut basin =
            queue::Basin::open(field, room.bytes(), ring).expect("register receive windows");
        basin.publish(2);
        if let Self::Once = self {
            basin.once();
        }
        let mut desk = Desk { ring, basin, slot };
        let door = common::Setup::door();
        for turn in 0..2 {
            let (server, mut peer) = door.pair();
            peer.set_nodelay(true).expect("disable Nagle");
            desk.ring
                .install(slot, server.as_fd())
                .expect("install receiver");
            match (self, turn) {
                (_, 0) => desk.both(&mut peer, matches!(self, Self::Stays)),
                (Self::Stays, _) => desk.budget(&mut peer),
                _ => return,
            }
            let slots = common::Setup::slots::<queue::One>(desk.ring);
            slots.close(slot);
            desk.ring.enter(common::NOW, timer::Due::PAST);
        }
    }
}

fn run<K: ring::raw::Kernel>(test: Run) {
    let mut room = common::Setup::room::<2, 32>();
    queue::Ring::<K>::mount(&PLAN, &mut room, test).expect("mount receive ring");
}

#[test]
fn once() {
    run::<native::Engine>(Run::Once);
    run::<sealed::Engine>(Run::Once);
    run::<native::Polled<native::Look>>(Run::Once);
    run::<native::Polled<native::Sleep>>(Run::Once);
}

#[test]
fn stays() {
    run::<native::Engine>(Run::Stays);
    run::<sealed::Engine>(Run::Stays);
    run::<native::Polled<native::Look>>(Run::Stays);
    run::<native::Polled<native::Sleep>>(Run::Stays);
}
