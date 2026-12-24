use crate::common::echo;
use dope::{queue, random, timer, wake};
use dope_manifold::{chore, post, worker};
use dope_quic::{endpoint, stream};
use dope_sys::{ring, socket::addr};
use dope_tls::rustls;
use o3::proof::region;
use std::os::fd;

pub(crate) const PAGES: usize = 64;

type Endpoint<'d, const WIDE: bool, const N: usize> =
    endpoint::Endpoint<'d, echo::Echo<WIDE>, N, 100>;
type First<'d, const WIDE: bool, const N: usize> =
    post::Posts<'d, Endpoint<'d, WIDE, N>, worker::Zero, PAGES>;
type After<'d, const WIDE: bool, const N: usize> = worker::After<worker::Zero, First<'d, WIDE, N>>;
type Second<'d, const WIDE: bool, const N: usize> =
    post::Posts<'d, Endpoint<'d, WIDE, N>, After<'d, WIDE, N>, PAGES>;

/// a worker with our server and our dialer; each connection has `N` stream slots
pub(crate) struct Drive<'r, 'd, K: ring::raw::Kernel, const WIDE: bool, const N: usize> {
    pub(crate) work: worker::Worker<'r, 'd, (First<'d, WIDE, N>, Second<'d, WIDE, N>), K>,
    idle: chore::Idle<echo::Host<'d>>,
}

impl<K: ring::raw::Kernel, const WIDE: bool, const N: usize> Drive<'_, '_, K, WIDE, N> {
    pub(crate) fn step(&mut self, now: timer::Tick) -> Result<timer::Span, worker::Stopped> {
        use std::ops::ControlFlow;
        let ControlFlow::Continue(due) = self.work.step(now, &mut self.idle)?;
        Ok(due.rest(now))
    }
}

pub(crate) const MEMORY: usize = 1 << 20;

pub(crate) trait Case<K: ring::raw::Kernel, const WIDE: bool, const N: usize> {
    const MEMORY: usize = MEMORY;

    fn play(self, drive: &mut Drive<'_, '_, K, WIDE, N>);
}

/// TLS settings of both our ends
#[derive(Clone, Copy)]
pub(crate) struct Tls {
    /// packets a key may seal, and packets that may fail to open
    pub(crate) keys: Option<[u64; 2]>,
    /// certificates our server sends, and whether our dialer trusts them
    pub(crate) certs: usize,
    pub(crate) trust: bool,
    /// the server uses a door from `Server::config`
    pub(crate) door: bool,
}

impl Tls {
    pub(crate) const NEW: Self = Self {
        keys: None,
        certs: 1,
        trust: true,
        door: false,
    };
}

pub(crate) struct Rig<C, const WIDE: bool, const N: usize> {
    pub(crate) case: C,
    pub(crate) played: Option<[addr::Internet; 2]>,
    pub(crate) far: Option<stream::Side>,
    pub(crate) worker: endpoint::Worker,
    pub(crate) tls: Tls,
    pub(crate) to: Option<addr::Internet>,
    pub(crate) port: Option<(fd::OwnedFd, u8)>,
    /// TLS config of our dialer, if not the usual one
    pub(crate) dials: Option<rustls::ClientConfig>,
}

pub(crate) fn address(port: u16) -> addr::Internet {
    use std::net::SocketAddr;
    addr::Internet::from(&SocketAddr::from(([127, 0, 0, 1], port)))
}

pub(crate) fn serve<'d>(
    node: endpoint::Worker,
    tls: Tls,
    memory: usize,
) -> endpoint::Plan<'d, echo::Place> {
    use dope_quic::endpoint::{Reset, Serve};
    let tls = if tls.door {
        use crate::common::tls::door;
        door()
    } else {
        use crate::common::tls::chain;
        let mut own = chain(tls.certs, true, tls.keys);
        own.send_tls13_tickets = 2;
        own.into()
    };
    endpoint::Plan {
        seed: random::Seed::from_bytes([1; 16]),
        worker: node,
        serve: Some(Serve {
            tls,
            reset: Reset::new(b"private key", "host").expect("reset"),
        }),
        dial: None,
        memory,
    }
}

pub(crate) fn dial<'d>(
    seed: u8,
    address: addr::Internet,
    tls: Tls,
) -> endpoint::Plan<'d, echo::Place> {
    use crate::common::tls::{host, trusts};
    use dope_manifold::desk::Retry;
    use dope_quic::endpoint::{Dial, Target};
    let target = Target {
        path: echo::Place {
            address,
            ticket: None,
        },
        name: host(),
        worker: None,
    };
    endpoint::Plan {
        seed: random::Seed::from_bytes([seed; 16]),
        worker: endpoint::Worker::ONE,
        serve: None,
        dial: Some(Dial {
            tls: trusts(tls.keys, tls.trust),
            targets: vec![target],
            retry: Retry::new(timer::Span::ms(200), timer::Span::ms(5000)),
        }),
        memory: MEMORY,
    }
}

impl<C, const WIDE: bool, const N: usize> Rig<C, WIDE, N> {
    pub(crate) fn new(case: C) -> Self {
        Self {
            case,
            played: None,
            far: None,
            worker: endpoint::Worker::ONE,
            tls: Tls::NEW,
            to: None,
            port: None,
            dials: None,
        }
    }

    pub(crate) fn mount<K: ring::raw::Kernel>(self)
    where
        C: Case<K, WIDE, N>,
    {
        use dope_sys::ring::{Depth, Plan};
        use std::num::NonZeroU32;
        let sends = const {
            use std::num::NonZeroU8;
            NonZeroU8::new(32).expect("send groups")
        };
        let mut store = (
            post::Rooms::new::<Endpoint<'_, WIDE, N>>(PAGES as u32, sends).expect("server rooms"),
            post::Rooms::new::<Endpoint<'_, WIDE, N>>(PAGES as u32, sends).expect("client rooms"),
            wake::Bell::new().expect("bell"),
        );
        let plan = Plan {
            entries: Depth::fixed::<32>(),
            returns: Depth::fixed::<256>(),
            files: NonZeroU32::new(4).expect("files"),
        };
        queue::Ring::<K>::mount(&plan, &mut store, self).expect("mount")
    }
}

impl<C, K, const WIDE: bool, const N: usize> queue::Start<K> for Rig<C, WIDE, N>
where
    C: Case<K, WIDE, N>,
    K: ring::raw::Kernel,
{
    type Store = (post::Rooms<PAGES>, post::Rooms<PAGES>, wake::Bell);
    type Bed<'d>
        = (
        post::Bed<'d, worker::Zero>,
        post::Bed<'d, After<'d, WIDE, N>>,
    )
    where
        Self: 'd;
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        _: region::Sprout<'d, ()>,
        (one, two, bell): &'d mut Self::Store,
        (first, second): &'d mut Self::Bed<'d>,
    ) -> Self::Out
    where
        Self: 'd,
    {
        let mut host = echo::Host::new();
        let files = ring.files(2).expect("sockets");
        let left = files.at(stream::Side::Client as u32);
        let right = files.at(stream::Side::Server as u32);
        let (port, seed) = self
            .port
            .map_or((None, 2), |(port, seed)| (Some(port), seed));
        let local = match self.played {
            Some(ends) => ends[stream::Side::Server as usize],
            None => {
                let mut bind = |slot| {
                    use dope::datagram::Quic;
                    use std::{num::NonZeroU16, os::fd::AsFd};
                    let count = NonZeroU16::MIN;
                    let own = Quic { count, ahead: 0 }.bind(address(0).into_std());
                    let (sockets, local) = own.expect("bind");
                    ring.install(slot, sockets[0].as_fd()).expect("install");
                    addr::Internet::from(&local)
                };
                let other = bind(left);
                match port {
                    Some(port) => {
                        use std::os::fd::AsFd;
                        ring.install(right, port.as_fd()).expect("install");
                        other
                    }
                    None => bind(right),
                }
            }
        };
        let mut plan = serve(self.worker, self.tls, C::MEMORY);
        if self.far == Some(stream::Side::Server) {
            plan.serve = None;
        }
        let server = Endpoint::<'_, WIDE, N>::new(plan).expect("server");
        let server = one
            .mount(first, ring, right, server, &mut host)
            .expect("server posts");
        let mut plan = dial(seed, self.to.unwrap_or(local), self.tls);
        if let (Some(dial), Some(tls)) = (&mut plan.dial, self.dials) {
            dial.tls = tls;
        }
        if self.far == Some(stream::Side::Client) {
            plan.dial = None;
        }
        let client = Endpoint::<'_, WIDE, N>::new(plan).expect("client");
        let client = two
            .mount(second, ring, left, client, &mut host)
            .expect("client posts");
        let mut drive = Drive {
            work: worker::Worker {
                ring,
                kinds: (server, client),
                bell,
                host,
            },
            idle: chore::Idle::NEW,
        };
        drive.work.bell.wake(0).wake();
        let second = const {
            use dope::wake::At;
            At::FIRST.after(<First<'_, WIDE, N> as worker::Wide>::BELLS)
        };
        drive.work.bell.wake(second).wake();
        self.case.play(&mut drive);
    }
}
