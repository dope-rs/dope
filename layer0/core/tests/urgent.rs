use dope::queue;
use dope_sys::ring;
use o3::proof::region;

pub mod common;
pub mod sealed;

enum Tag {}
type Got<'d> = Result<Option<queue::Window<'d, Tag>>, dope_sys::ring::Inbound>;

impl queue::Field for Tag {
    const ID: u8 = 1;
}

impl queue::Size for Tag {
    const SIZE: usize = 32;
}

const PLAN: ring::Plan = common::Setup::plan::<8, 16, 4>();

struct Run {
    door: common::Setup,
    ours: bool,
    stands: bool,
}

struct Desk<'r, 'd, K: ring::raw::Kernel> {
    ring: &'r mut queue::Ring<'d, K>,
    basin: queue::Basin<'d, Tag, 4>,
    files: queue::Files<'d>,
    most: u32,
}

impl<'d, K: ring::raw::Kernel> Desk<'_, 'd, K> {
    fn pick(&mut self, row: u32) {
        use dope::queue::{Next, One};
        let slots = common::Setup::slots::<One>(self.ring);
        let slot = self.files.at(row);
        let _ = self.basin.pick(slots, slot, row, Next::Wait, self.most);
    }

    fn wait(&mut self, ms: u32) -> Option<(u32, Got<'d>)> {
        use dope::{
            queue::{Pick, Picked, Zero},
            timer::Span,
        };
        let now = self.ring.now();
        self.ring.enter(now, now.until(Span::ms(ms.into())));
        let mut batch = self.ring.batch::<Zero>();
        let landed = batch.front()?.once::<Tag, Pick>();
        match self
            .basin
            .land(landed.ok().expect("urgent receive completion").0)
        {
            (row, Picked::Came(came), _) if came.stays => panic!("{row} goes on"),
            (row, Picked::Came(came), _) => Some((row, Ok(Some(came.window)))),
            (row, Picked::Over(end), _) => Some((row, end.map(|()| None))),
        }
    }

    fn give(&mut self, window: queue::Window<'d, Tag>) {
        self.basin.give(window);
        self.basin.publish(4);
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
        use dope_sys::socket::option::Kind;
        use std::{io::Write, os::fd::AsRawFd};

        let files = ring.files(2).expect("places");
        let mut peers = [0, 1].map(|row| {
            use std::os::fd::AsFd;
            let (conn, peer) = self.door.pair();
            peer.set_nodelay(true).expect("nodelay");
            ring.install(files.at(row), conn.as_fd()).expect("install");
            peer
        });
        let field = ring.lease().expect("field");
        let mut basin = queue::Basin::open(field, room.bytes(), ring).expect("table");
        basin.publish(4);
        if !self.stands {
            basin.once();
        }
        let mut desk = Desk {
            ring,
            basin,
            files,
            most: self.stands.into(),
        };

        desk.pick(0);
        let (mut asked, mut seen, mut quiet) = (0, 0, 0);
        while quiet < 130 && asked < 400 {
            // SAFETY: a live socket and one byte
            let sent = unsafe {
                use libc::{MSG_OOB, send};
                send(peers[0].as_raw_fd(), b"!".as_ptr().cast(), 1, MSG_OOB)
            };
            assert_eq!(sent, 1);
            (asked, quiet) = (asked + 1, quiet + 1);
            while let Some((0, got)) = desk.wait(if self.ours && seen < asked { 1_000 } else { 4 })
            {
                let window = got.expect("bytes").expect("window");
                (seen, quiet) = (seen + window.as_ref().len(), 0);
                desk.give(window);
                desk.pick(0);
            }
        }
        assert_eq!(seen == asked, self.ours, "{seen} of {asked}");

        for _ in 0..12 {
            peers[1].write_all(b"other").expect("other");
            desk.pick(1);
            let (1, got) = desk.wait(1_000).expect("served") else {
                panic!("the urgent peer landed")
            };
            let window = got.expect("bytes").expect("window");
            assert_eq!(window.as_ref(), b"other");
            desk.give(window);
        }

        let [urgent, mut other] = peers;
        Kind::reset(&urgent).expect("linger");
        drop(urgent);
        let (0, Err(dope_sys::ring::Inbound::Failed(_))) = desk.wait(1_000).expect("reset") else {
            panic!("a reset landed as something else")
        };
        desk.basin.publish(4);
        let held = [(); 4].map(|()| {
            other.write_all(b"again").expect("again");
            desk.pick(1);
            let (_, got) = desk.wait(1_000).expect("served");
            got.expect("every window serves again").expect("window")
        });
        assert_eq!(held.map(|window| window.as_ref().len()), [5; 4]);
    }
}

fn run<K: ring::raw::Kernel>(ours: bool) {
    [false, true]
        .into_iter()
        .for_each(|stands| urge::<K>(ours, stands));
}

fn urge<K: ring::raw::Kernel>(ours: bool, stands: bool) {
    let mut room = common::Setup::room::<4, 64>();
    let door = if ours {
        use dope::socket::{Backlog, Door, option::Set};
        use std::net::SocketAddr;
        let here = SocketAddr::from(([127, 0, 0, 1], 0));
        let door = Door {
            depth: Backlog::fixed::<8>(),
            options: &Set::serve(None),
        };
        let (file, at) = door.open(here).expect("listen");
        common::Setup {
            listener: file.into(),
            at,
        }
    } else {
        common::Setup::door()
    };
    let run = Run { door, ours, stands };
    queue::Ring::<K>::mount(&PLAN, &mut room, run).expect("mount");
}

#[test]
fn native() {
    run::<native::Engine>(true);
}

/// not with a multishot receive: Linux 6.18 may miss a lone urgent byte there
#[test]
fn polled() {
    urge::<native::Polled<native::Look>>(true, false);
    urge::<native::Polled<native::Sleep>>(true, false);
}

#[test]
fn posix() {
    use crate::sealed::Engine;
    run::<Engine>(false);
}

#[test]
fn stuck() {
    run::<native::Engine>(false);
}
