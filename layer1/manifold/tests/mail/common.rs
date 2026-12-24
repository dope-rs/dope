use crate::{lane, turn};
use dope::timer;
use dope_manifold::{conn, desk, io, keep, post, worker};
use dope_sys::{ring, socket::addr};
use dope_test::play;
use std::{marker, os::fd};

pub(super) fn peer(port: u16) -> addr::Internet {
    use std::net::SocketAddr;
    addr::Internet::from(&SocketAddr::from(([127, 0, 0, 1], port)))
}

#[derive(Default)]
pub(super) struct Flow {
    pub(super) id: u8,
    pub(super) sent: Vec<u8>,
}

type Slot<'d> = keep::Slot<desk::Wait<'d, lane::Pool<1>>, Flow>;

pub(super) struct Host<'d, const R: u32> {
    pub(super) desk: lane::Desk<'d, R>,
    stock: keep::Stock<Slot<'d>>,
    pub(super) turns: usize,
    pub(super) closed: usize,
    pub(super) seen: Vec<usize>,
    pub(super) held: Vec<post::Held>,
    pub(super) back: Vec<(u32, ring::Packet)>,
}

impl<const R: u32> worker::Host for Host<'_, R> {
    type Log = dope_test::Told;
}

impl<'d, const R: u32> desk::Lend<'d, lane::Pool<R>> for Host<'d, R> {
    fn desk(&mut self) -> &mut lane::Desk<'d, R> {
        &mut self.desk
    }
}

impl<'d> keep::Lent<Slot<'d>> for Host<'d, 1> {
    fn stock(&mut self) -> &mut keep::Stock<Slot<'d>> {
        &mut self.stock
    }
}

impl<const R: u32> Host<'_, R> {
    pub(super) fn aim(&mut self) {
        let desk = &mut self.desk;
        desk.group(0).expect("group").aim(desk, &[peer(100)], None);
    }
}

pub(super) type Log<'d> = Host<'d, 2>;

pub(super) struct Common<T> {
    body: T,
    due: timer::Due,
}

pub(super) fn agent<T>(body: T) -> Common<T> {
    Common {
        body,
        due: timer::Due::NONE,
    }
}

impl<'d, T: turn::Mail> post::Courier<'d> for Common<T> {
    type Host = Log<'d>;
    type Work = desk::Wait<'d, lane::Pool<2>>;
    const RX: usize = 1400;
    const TX: usize = T::TX;
    const UNITS: u32 = 64;

    fn packet<M: post::Post<'d>>(
        &mut self,
        _: &mut Self::Work,
        host: &mut Self::Host,
        packet: &mut post::Packet<'_, 'd>,
        wire: &mut post::Wire<'d, M>,
    ) -> Option<post::Way> {
        self.body
            .read(&mut host.seen, packet, &mut wire.out)
            .map(|flow| post::Way {
                to: packet.from,
                flow,
            })
    }

    fn turn<M: post::Post<'d>>(
        &mut self,
        _: &mut Self::Work,
        host: &mut Self::Host,
        wire: &mut post::Wire<'d, M>,
    ) -> Result<(), io::Step> {
        self.due = if T::REST == timer::Span::NEVER {
            timer::Due::NONE
        } else {
            wire.pass.now.after(T::REST)
        };
        let result = self.body.write(host, &mut wire.out);
        let step = T::STEPS.get(host.turns).copied();
        host.turns += 1;
        use dope::queue::Full;
        result.map_err(|Full| step.unwrap_or(io::Step::Room))
    }

    fn due(&self, _: &Self::Work) -> timer::Due {
        self.due
    }

    fn refused(&mut self, _: &mut Self::Work, host: &mut Self::Host, item: post::Refused<'_>) {
        assert!(host.held.contains(item.held));
        host.back.push((item.owner, item.why));
        if T::RETRY {
            assert!(matches!(item.why, ring::Packet::Large(_)));
            self.due = dope_test::Clock::tick(0).after(timer::Span::ZERO);
        }
    }
}

type Posts<'d, C, const P: usize> = post::Posts<'d, C, worker::Zero, P>;
type Next<'d, C, const P: usize> = worker::After<worker::Zero, Posts<'d, C, P>>;
pub(super) type Kinds<'d, C, const P: usize, const R: u32> = (
    Posts<'d, C, P>,
    conn::Conns<'d, lane::Pool<R>, Next<'d, C, P>>,
);
pub(super) type Lab<'r, 'd, C, const P: usize, const R: u32> =
    play::Lab<'r, 'd, Kinds<'d, C, P, R>>;

pub(super) struct Rooms<C, const P: usize, const R: u32>(
    post::Rooms<P>,
    conn::Rooms,
    marker::PhantomData<C>,
);

impl<C: for<'d> post::Courier<'d>, const P: usize, const R: u32> dope_test::Stock
    for Rooms<C, P, R>
{
    type Bed<'d>
        = (
        post::Bed<'d, worker::Zero>,
        conn::Bed<'d, lane::Pool<R>, Next<'d, C, P>>,
    )
    where
        Self: 'd;
}

impl<C, const P: usize, const R: u32> Rooms<C, P, R>
where
    C: for<'d> post::Courier<'d, Host = Host<'d, R>>,
{
    pub(super) fn open<K: ring::raw::Kernel, T>(
        blanks: u32,
        sends: u8,
        test: impl for<'r, 'd> FnOnce(dope_test::Site<'r, 'd, Self, K>) -> T,
    ) -> T {
        use dope_sys::ring::{Depth, Plan};
        use dope_test::Stock as _;
        use std::num::{NonZeroU8, NonZeroU32};
        let plan = Plan {
            entries: Depth::fixed::<8>(),
            returns: if R == 1 {
                Depth::fixed::<32>()
            } else {
                Depth::fixed::<128>()
            },
            files: NonZeroU32::new(2 + R).expect("files"),
        };
        let sends = NonZeroU8::new(sends).expect("sends");
        let rows = NonZeroU32::new(R).expect("rows");
        let mail = post::Rooms::new::<C>(blanks, sends).expect("mail");
        let dial = conn::Rooms::new::<lane::Pool<R>>(rows).expect("lanes");
        Self(mail, dial, marker::PhantomData).open::<K, _>(&plan, test)
    }

    pub(super) fn mount<'r, 'd, K: ring::raw::Kernel>(
        site: dope_test::Site<'r, 'd, Self, K>,
        courier: C,
        file: Option<fd::BorrowedFd<'_>>,
    ) -> worker::Worker<'r, 'd, Kinds<'d, C, P, R>, K> {
        use dope::random::{Domain, Salt, Seed};
        let name = if R == 1 { *b"tableask" } else { *b"posttest" };
        let salt = Salt::from_seed(&Seed::from_bytes([3; 16]), Domain::new(name, 0));
        let (desk, door) = lane::Desk::open(site.seed, 1, salt, ());
        let mut host = Host {
            desk,
            stock: keep::Stock::new(8),
            turns: 0,
            closed: 0,
            seen: Vec::new(),
            held: Vec::new(),
            back: Vec::new(),
        };
        if R == 1 {
            host.aim();
        }
        let (ring, bell) = (site.ring, site.bell);
        let slot = ring.files(1).expect("socket").at(0);
        if let Some(fd) = file {
            ring.install(slot, fd).expect("install");
        }
        let (tray, bed) = site.bed;
        let mail = site.store.0.mount(tray, ring, slot, courier, &mut host);
        let dial = site.store.1.mount(bed, ring, door, &mut host);
        let kinds = (mail.expect("posts"), dial.expect("dial"));
        worker::Worker {
            ring,
            bell,
            kinds,
            host,
        }
    }
}

pub(super) fn run<C, const P: usize, const R: u32>(
    courier: C,
    blanks: u32,
    sends: u8,
    test: impl for<'r, 'd> FnOnce(&mut Lab<'r, 'd, C, P, R>),
) where
    C: for<'d> post::Courier<'d, Host = Host<'d, R>>,
{
    use dope_test::play::{Engine, Net};
    let net = Net::new();
    Rooms::<C, P, R>::open::<Engine, _>(blanks, sends, |site| {
        use dope_test::play::What;
        let work = Rooms::mount(site, courier, None);
        let mut lab = play::Lab {
            work,
            net,
            now: dope_test::Clock::tick(0),
        };
        lab.pass();
        assert!(lab.net.at(1).is_flying(What::Listen));
        test(&mut lab);
    });
}

pub(super) fn mail<T: turn::Mail>(
    body: T,
    sends: u8,
    test: impl for<'r, 'd> FnOnce(&mut Lab<'r, 'd, Common<T>, 64, 2>),
) {
    run(agent(body), T::BLANKS, sends, test);
}

pub(super) fn rows<C: for<'d> post::Courier<'d, Host = Host<'d, 1>>>(
    courier: C,
    test: impl for<'r, 'd> FnOnce(&mut Lab<'r, 'd, C, 8, 1>),
) {
    run(courier, 4, 4, test);
}
