pub mod common;

use dope::{queue, timer, wake};
use dope_manifold::{chore, conn, desk, keep, worker};
use o3::proof::region;
use std::{io, net, ops, time};

type Names = region::Graft<(), 0>;
type Heard = Result<(Vec<net::SocketAddr>, time::Duration), dope_dns::Fault>;

struct App<'d> {
    names: desk::Desk<'d, dope_dns::Lookup<Names>>,
    heard: Vec<Option<Heard>>,
    wake: Option<wake::Wake<'d>>,
}

impl worker::Host for App<'_> {
    type Log = ();
}

impl<'d> desk::Lend<'d, dope_dns::Lookup<Names>> for App<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, dope_dns::Lookup<Names>> {
        &mut self.names
    }
}

impl<'d> dope_dns::Hear<'d> for App<'d> {
    type Path = Names;
    type Key = usize;

    fn hear(&mut self, key: usize, news: dope_dns::News<'_, 'd>) {
        self.heard[key] = Some(match news {
            dope_dns::News::Found { peers, took, .. } => {
                Ok((peers.iter().map(|peer| peer.into_std()).collect(), took))
            }
            dope_dns::News::Stale(fault) | dope_dns::News::Gone(fault) => Err(fault),
        });
        if let Some(wake) = self.wake {
            wake.wake();
        }
    }
}

struct All(timer::Due);

impl<'d> chore::Chore<'d> for All {
    type Host = App<'d>;
    type Work = keep::Plain<()>;
    type Out = Vec<Heard>;

    fn turn(
        &mut self,
        _: &mut Self::Work,
        host: &mut App<'d>,
        now: timer::Tick,
        wake: wake::Wake<'d>,
    ) -> ops::ControlFlow<Vec<Heard>, timer::Due> {
        host.wake = Some(wake);
        if self.0.is_past(now) {
            return ops::ControlFlow::Break(host.heard.drain(..).flatten().collect());
        }
        if self.0.is_none() && host.heard.iter().all(Option::is_some) {
            use dope::timer::Span;
            self.0 = now.after(Span::ms(100));
        }
        ops::ControlFlow::Continue(self.0)
    }
}

struct Run {
    targets: Vec<dope_dns::Target>,
    servers: dope_dns::Servers,
}

impl queue::Start for Run {
    type Store = (conn::Rooms, wake::Bell);
    type Bed<'d>
        = conn::Bed<'d, dope_dns::Lane<'d, App<'d>>, worker::Zero>
    where
        Self: 'd;
    type Out = Vec<Heard>;

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d>,
        seed: region::Sprout<'d, ()>,
        (rooms, bell): &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) -> Vec<Heard>
    where
        Self: 'd,
    {
        use dope::random::{Domain, Salt, Seed};
        use dope_dns::Seek;
        use dope_manifold::{
            chore::{Chores, Team},
            worker::Worker,
        };
        let salt = Salt::from_seed(&Seed::from_bytes([1; 16]), Domain::new(*b"dns real", 0));
        let (seed, _) = seed.split();
        let (names, dial) = dope_dns::Lookup::desk(seed, &self.servers, salt);
        let mut host = App {
            names,
            heard: vec![None; self.targets.len()],
            wake: None,
        };
        let lanes = rooms.mount(bed, ring, dial, &mut host).expect("lanes");
        let seeks = self.targets.into_iter().zip(0..);
        let seeks = seeks.map(|(target, key)| Seek::new(target, key));
        let seeks = Team::<_, 32>::new(seeks, &mut host);
        let mut front = Chores::new(All(timer::Due::NONE), &mut host);
        let mut work = Worker {
            ring,
            bell,
            host,
            kinds: (lanes, seeks),
        };
        work.drive(&mut front).expect("nobody stops it")
    }
}

fn resolve(names: &[&str], servers: dope_dns::Servers) -> Vec<Heard> {
    use dope_sys::ring::{Depth, Plan};
    use std::num::NonZeroU32;
    let rows = NonZeroU32::new(2).expect("rows");
    let targets = names.iter().map(|name| {
        use std::num::NonZero;
        let port = NonZero::new(443).expect("port");
        dope_dns::Target::new(name, port).expect("name")
    });
    let targets = targets.collect();
    let plan = Plan {
        entries: Depth::fixed::<16>(),
        returns: Depth::fixed::<32>(),
        files: rows.saturating_add(1),
    };
    let rooms = conn::Rooms::new::<dope_dns::Lane<'_, App<'_>>>(rows);
    let mut store = (rooms.expect("rooms"), wake::Bell::new().expect("bell"));
    <queue::Ring>::mount(&plan, &mut store, Run { targets, servers }).expect("mount")
}

fn serve(peer: &mut net::TcpStream) -> io::Result<usize> {
    peer.set_nodelay(true)?;
    let mut count = 0;
    loop {
        use crate::common::answer::Answer;
        use std::io::Read;
        let mut size = [0; 2];
        if peer.read(&mut size[..1])? == 0 {
            return Ok(count);
        }
        peer.read_exact(&mut size[1..])?;
        let mut question = vec![0; u16::from_be_bytes(size).into()];
        peer.read_exact(&mut question)?;
        let kind = question[question.len() - 3];
        let code = if question[13..].starts_with(b"nobody") {
            3
        } else {
            0
        };
        let mut answer = Answer::reply(question, code);
        if code == 0 && kind == 1 {
            for last in [7, 8] {
                use crate::common::answer::SELF;
                answer = answer.add(SELF, [1, 1], 60, &[192, 0, 2, last]);
            }
        }
        for piece in answer.frame().chunks(5) {
            use std::io::Write;
            peer.write_all(piece)?;
        }
        count += 1;
    }
}

#[test]
fn loopback() {
    use std::{net::TcpListener, thread::spawn};
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("listener");
    let servers = dope_dns::Servers::new([listener.local_addr().expect("address")]);
    let served = spawn(move || {
        let (mut peer, _) = listener.accept().expect("peer");
        serve(&mut peer).expect("served")
    });
    let names = [
        "one.example",
        "two.example",
        "nobody.example",
        "three.example",
    ];
    let heard = resolve(&names, servers.expect("servers"));
    let want: Vec<net::SocketAddr> = [7, 8].map(|last| ([192, 0, 2, last], 443).into()).to_vec();
    for (name, heard) in names.iter().zip(&heard) {
        match heard {
            Ok((peers, took)) => {
                assert_eq!(peers, &want, "{name}");
                assert!(*took < time::Duration::from_secs(1), "{name} {took:?}");
            }
            Err(fault) => {
                assert_eq!((*name, *fault), (names[2], dope_dns::Fault::Absent));
            }
        }
    }
    assert_eq!(served.join().expect("server"), 8, "on one connection");
}
