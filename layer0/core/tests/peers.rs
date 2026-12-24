use dope::queue;
use dope_sys::ring;
use o3::proof::region;
use std::{mem, net};

pub mod common;
pub mod sealed;

type Far = queue::Tag<3>;

const PLAN: ring::Plan = common::Setup::plan::<8, 16, 8>();

struct Peers {
    listener: net::TcpListener,
}

fn timer(far: net::SocketAddr, other: net::SocketAddr) -> Option<(u8, u32)> {
    use std::fs::read_to_string;
    let [far, other] = [far, other].map(|at| format!("0100007F:{:04X}", at.port()));
    let table = read_to_string("/proc/net/tcp").expect("table");
    table.lines().find_map(|line| {
        let words: Vec<_> = line.split_whitespace().collect();
        if words[1] == other || words[2] != far || words[3] != "01" {
            return None;
        }
        let (kind, left) = words[5].split_once(':')?;
        Some((
            u8::from_str_radix(kind, 16).expect("kind"),
            u32::from_str_radix(left, 16).expect("ticks") / 100,
        ))
    })
}

impl<K: ring::raw::Kernel> queue::Start<K> for Peers {
    type Store = [mem::MaybeUninit<queue::Peer>; 2];
    type Bed<'d> = ();
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        _: region::Sprout<'d, ()>,
        store: &'d mut Self::Store,
        (): &'d mut (),
    ) where
        Self: 'd,
    {
        use crate::common::End;
        use dope::{
            queue::{Accept, One},
            socket::option::Period,
        };
        use std::{iter::repeat_n, net::TcpStream, os::fd::AsFd as _};

        let at = self.listener.local_addr().expect("address");
        let field = ring.lease::<Far>().expect("field");
        let (lane, mut rows) = field.lane(store, repeat_n(queue::Peer::BLANK, 2));
        let files = ring.files(3).expect("places");
        let (door, conn, dial) = (files.at(0), files.at(1), files.at(2));
        ring.install(door, self.listener.as_fd()).expect("install");
        let row = rows.next().expect("row");
        let (sent, _) = row.submit::<Accept, _>(common::Setup::slots::<One>(ring), (door, conn));
        let peer = TcpStream::connect(at).expect("connect");
        let (row, done, _) = lane.settle(End::done(sent, End::wait(ring).once()));
        assert_eq!((done, lane.index(&row)), (Ok(()), 0));
        let from = row.address().expect("address").into_std();
        assert_eq!(from, peer.local_addr().expect("address"));

        let mut other = rows.next().expect("row");
        assert!(rows.next().is_none());
        for (port, alive) in [
            (at.port(), Some(Period::fixed::<15>())),
            (at.port(), None),
            (1, None),
        ] {
            use dope_sys::socket::{self, Domain, addr::Internet};
            use std::env::consts::OS;

            let open = port != 1;
            ring.socket(dial, Domain::Inet4, alive).expect("socket");
            *other = queue::Peer::from(&Internet::from(&net::SocketAddr::from((
                [127, 0, 0, 1],
                port,
            ))));
            let (sent, _) =
                other.submit::<queue::Connect, _>(common::Setup::slots::<One>(ring), dial);
            let done;
            (other, done, _) = lane.settle(End::done(sent, End::wait(ring).once()));
            assert_eq!(done.is_ok(), open);
            if open && OS == "linux" {
                let (kind, left) = timer(at, from).expect("connection");
                assert_eq!(kind, if alive.is_some() { 2 } else { 0 });
                assert_eq!(alive.is_some(), (13..=15).contains(&left), "{left} s");
            }
            assert!(
                open || matches!(done, Err(socket::Connect::Refused(_))),
                "{done:?}"
            );
            let _ = common::Setup::slots::<One>(ring).close(dial);
        }
    }
}

fn check<K: ring::raw::Kernel>() {
    let listener = net::TcpListener::bind("127.0.0.1:0").expect("bind peer listener");
    let mut rows = [mem::MaybeUninit::uninit(); 2];
    let peers = Peers { listener };
    queue::Ring::<K>::mount(&PLAN, &mut rows, peers).expect("mount peer ring");
}

#[test]
fn peers() {
    use native::Engine;
    check::<Engine>();
}

#[test]
fn posix() {
    use sealed::Engine;
    check::<Engine>();
}

#[test]
fn polled() {
    use native::{Look, Polled, Sleep};
    check::<Polled<Look>>();
    check::<Polled<Sleep>>();
}
