use dope::{queue, socket};
use dope_sys::ring;
use o3::proof::region;
use std::{mem, net, os::fd};

pub mod common;
pub mod sealed;

type Tag = queue::Tag<1>;
type Dials = queue::Tag<2>;

struct Run {
    door: fd::OwnedFd,
    path: Option<socket::Unix>,
}

impl<K: ring::raw::Kernel> queue::Start<K> for Run {
    type Store = (
        [mem::MaybeUninit<queue::Peer>; 3],
        [mem::MaybeUninit<socket::Unix>; 1],
    );
    type Bed<'d> = ();
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        _: region::Sprout<'d, ()>,
        (peers, dials): &'d mut Self::Store,
        (): &'d mut (),
    ) where
        Self: 'd,
    {
        use dope::{
            queue::{Accept, One},
            timer::Due,
        };
        use std::{iter::repeat_n, os::fd::AsFd as _};

        let files = ring.files(5).expect("places");
        let door = files.at(0);
        ring.install(door, self.door.as_fd()).expect("install");
        let field = ring.lease::<Tag>().expect("field");
        let (accepts, rows) = field.lane(peers, repeat_n(queue::Peer::BLANK, 3));
        for (row, into) in rows.zip(1..) {
            let slots = common::Setup::slots::<One>(ring);
            let _ = row.submit::<Accept, _>(slots, (door, files.at(into)));
        }
        let now = ring.now();
        ring.enter(now, Due::PAST);

        if let Some(path) = self.path {
            use dope::{native::Host, queue::Connect};
            use dope_sys::socket::{Domain, Kind, Prepare as _};
            let file = Host::open(Domain::Unix, Kind::Stream).expect("socket");
            ring.install(files.at(4), file.as_fd()).expect("dial");
            let field = ring.lease::<Dials>().expect("dials");
            let (lane, mut rows) = field.lane(dials, [path].into_iter());
            let row = rows.next().expect("row");
            let _ = row.submit::<Connect, _>(common::Setup::slots::<One>(ring), files.at(4));
            for ended in 0..2 {
                use crate::common::End;
                let mut batch = End::wait(ring);
                match batch.front().expect("landed").once::<Dials, Connect>() {
                    Ok((receipt, _)) => {
                        let (_, done, _) = lane.settle(receipt);
                        assert_eq!(done, Ok(()));
                    }
                    Err(event) => {
                        let landed = event.once::<Tag, Accept>().ok().expect("accept completion");
                        let (_, done, _) = accepts.settle(landed.0);
                        assert_eq!(done, Ok(()), "{ended}");
                    }
                }
            }
            return;
        }

        let at = net::TcpListener::from(self.door).local_addr().expect("at");
        for turn in 0..3 {
            use dope::{queue::Zero, timer::Span};
            use std::net::TcpStream;
            let _peer = TcpStream::connect(at).expect("connect");
            let now = ring.now();
            ring.enter(now, now.until(Span::ms(1_000)));
            let mut batch = ring.batch::<Zero>();
            let Some(event) = batch.front() else {
                panic!("accept {turn} sleeps on");
            };
            let landed = event.once::<Tag, Accept>().ok().expect("accept completion");
            let (_, done, _) = accepts.settle(landed.0);
            assert_eq!(done, Ok(()));
        }
    }
}

fn run<K: ring::raw::Kernel>(name: &str) {
    use dope::socket::{Backlog, option::Set};
    use dope_test::Dir;
    use std::{env::set_current_dir, fs::remove_file};
    let plan = common::Setup::plan::<8, 16, 6>();
    let listener = net::TcpListener::bind("127.0.0.1:0").expect("bind queued listener");
    set_current_dir(env!("CARGO_TARGET_TMPDIR")).expect("a place of this test");
    let dir = Dir::new(".", name);
    let place = dir.join("socket");
    let path = socket::Unix::try_from(place.as_path()).expect("path");
    let local = path.open(Backlog::fixed::<8>(), &Set::EMPTY).expect("unix");
    for (door, path) in [(listener.into(), None), (local, Some(path))] {
        let mut store = (
            [const { mem::MaybeUninit::uninit() }; 3],
            [const { mem::MaybeUninit::uninit() }; 1],
        );
        queue::Ring::<K>::mount(&plan, &mut store, Run { door, path }).expect("mount");
    }
    remove_file(place).expect("socket file");
}

#[test]
fn native() {
    use dope::native::Engine;
    run::<Engine>("queued-u");
}

#[test]
fn posix() {
    use crate::sealed::Engine;
    run::<Engine>("queued-p");
}

#[test]
fn polled() {
    run::<native::Polled<native::Look>>("queued-l");
    run::<native::Polled<native::Sleep>>("queued-s");
}
