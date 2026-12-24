use crate::common;
use dope::{queue, timer};
use dope_manifold::{conn, desk, io, worker};
use dope_test::play;

enum Pool {}

impl desk::Pool for Pool {
    type Query = u8;
    type Reply = ();
    type Fault = desk::Miss;
    type Pin = ();
    type Own = ();
    const DEPTH: usize = 32;
    const ENDLESS: bool = false;
    const MOST: u32 = 96;
    const UP: usize = 0;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(1000), timer::Span::ms(1000));
    const WARM: bool = false;
}

type Host<'d> = common::Host<desk::Desk<'d, Pool>>;

impl<'d> desk::Lend<'d, Pool> for Host<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, Pool> {
        &mut self.0
    }
}

struct Shop;

impl<'d> io::Protocol<'d> for Shop {
    type Host = Host<'d>;
    type Hold = ();
    type Work = desk::Wait<'d, Pool>;
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 512;
    const TX: usize = 4096;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            host,
            work,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        use dope_manifold::desk::Look;
        match work.keep().look(&host.0) {
            Look::Idle(idle) => {
                let Some(&mut [id, b'\n']) = wire.input.take(2) else {
                    return Ok(io::Step::Rest.into());
                };
                let group = host.0.group(0).expect("group");
                idle.at(group).ask(&mut host.0, wire.seen.wake(), id);
                Ok(io::Step::Wait.into())
            }
            Look::Busy(_) => Ok(io::Step::Wait.into()),
            Look::Done(answer, mut reply) => {
                let head: &[u8] = if answer.is_ok() { b"= " } else { b"503\n" };
                let mut out = wire.out.space();
                out.put(head)?;
                out.put(reply.take(96))?;
                assert!(reply.bytes().is_empty());
                Ok(io::Step::Rest.into())
            }
        }
    }
}

struct Link<'d> {
    fresh: bool,
    tag: Option<desk::Tag<'d, Pool>>,
}

impl<'d> io::Protocol<'d> for Link<'d> {
    type Host = Host<'d>;
    type Hold = desk::Lane<'d, Pool>;
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 512;
    const TX: usize = 512;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut Self::Host, _: &mut Self::Hold, from: io::Origin) -> Self {
        assert_eq!(from.door, 0);
        assert!(from.peer.is_some());
        Self {
            fresh: true,
            tag: None,
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            host,
            hold,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        if self.fresh {
            self.fresh = false;
            wire.out.space().put(b"hunter2")?;
        }
        let input = &mut wire.input;
        if let Some(end) = input.bytes().iter().position(|&b| b == b'\n') {
            let tag = self.tag.take().expect("order");
            let order = tag.open(&mut host.0).part(input, end + 1);
            assert!(order.is_ok());
            tag.done(&mut host.0, ());
        }
        if let Some(desk::Next::Query(pull)) = hold.pull(&mut host.0, wire.seen.wake()) {
            let (tag, id) = pull.mark(usize::MAX);
            assert!(self.tag.replace(tag).is_none());
            wire.out.space().put(&[id, b'\n'])?;
        }
        Ok(io::Step::Rest.into())
    }
}

impl<'d> desk::Carry<'d, Pool> for Link<'d> {
    fn blame(cause: io::Cause<&queue::Full>) -> desk::Miss {
        match cause {
            io::Cause::Native(code) => desk::Miss::Refused(code),
            _ => desk::Miss::Lost,
        }
    }
}

impl<'d> conn::Kind<'d> for Link<'d> {
    type Protocol = Self;
    type Intake = conn::Own<1>;
    type Pace = common::Own<Self, true>;
    type Door = desk::Dial<'d, Pool>;
    const BESIDE: bool = true;
}

type Front = common::Pick<Shop, 1, 4>;
type Shops<'d> = conn::Conns<'d, Front, worker::Zero>;
type Next<'d> = worker::After<worker::Zero, Shops<'d>>;
type Lane<'d> = conn::Conns<'d, Link<'d>, Next<'d>>;

struct Rooms(conn::Rooms, conn::Rooms);

impl dope_test::Stock for Rooms {
    type Bed<'d> = (
        conn::Bed<'d, Front, worker::Zero>,
        conn::Bed<'d, Link<'d>, Next<'d>>,
    );
}

const CLIENT: u32 = 2;
const LANE: u32 = 3;

fn run(test: impl for<'d> FnOnce(&mut play::Lab<'_, 'd, (Shops<'d>, Lane<'d>)>)) {
    use dope_sys::ring::{Depth, Plan};
    use dope_test::{
        Stock as _,
        play::{Engine, Net},
    };
    use std::num::NonZeroU32;
    let one = NonZeroU32::MIN;
    let rooms = Rooms(
        conn::Rooms::new::<Front>(one).expect("shop"),
        conn::Rooms::new::<Link>(one).expect("lane"),
    );
    let plan = Plan {
        entries: Depth::fixed::<16>(),
        returns: Depth::fixed::<32>(),
        files: NonZeroU32::new(4).expect("files"),
    };
    let net = Net::new();
    rooms.open::<Engine, _>(&plan, |site| {
        use crate::common::Gauge;
        use dope::random::{Domain, Salt, Seed};
        use dope_manifold::{conn::Listen, worker::Worker};
        use dope_test::Clock;
        use std::net::SocketAddr;
        let salt = Salt::from_seed(&Seed::from_bytes([1; 16]), Domain::new(*b"rowstest", 0));
        let (mut shop, dial) = desk::Desk::open(site.seed, 1, salt, ());
        let addr = SocketAddr::from(([127, 0, 0, 1], 1));
        shop.group(0)
            .expect("group")
            .aim(&mut shop, &[(&addr).into()], None);
        let mut host = common::Host(shop);
        let slot = site.ring.files(1).expect("port").at(0);
        let door = Listen::new([(slot, 1)], Gauge::default(), site.purse);
        let shop = site
            .store
            .0
            .mount(&mut site.bed.0, site.ring, door, &mut host)
            .expect("shop");
        let lane = site
            .store
            .1
            .mount(&mut site.bed.1, site.ring, dial, &mut host)
            .expect("lane");
        let work = Worker {
            ring: site.ring,
            bell: site.bell,
            host,
            kinds: (shop, lane),
        };
        let mut t = play::Lab {
            work,
            net,
            now: Clock::tick(0),
        };
        t.pass();
        t.net.at(CLIENT).come(None);
        t.pass();
        t.net.at(CLIENT).bytes(b"1\n");
        t.pass();
        t.net.at(LANE).done(play::What::Connect);
        t.pass();
        assert_eq!(t.net.at(LANE).sent(7), b"hunter2");
        t.pass();
        test(&mut t);
        t.calm();
        assert!(!t.net.at(LANE).is_flying(play::What::Send));
        assert!(t.net.at(CLIENT).room() == 512 || t.net.at(CLIENT).is_flying(play::What::Accept));
    });
}

#[test]
fn died() {
    run(|t| {
        assert_eq!(t.net.at(LANE).sent(2), b"1\n");
        t.pass();
        t.net.at(LANE).bytes(b"");
        t.pass();
        assert_eq!(t.net.at(CLIENT).got(), b"503\n");
        t.pass();
        assert!(!t.net.at(LANE).is_flying(play::What::Recv));
    });
}

#[test]
fn gone() {
    run(|t| {
        assert_eq!(t.net.at(LANE).sent(2), b"1\n");
        t.pass();
        t.net.at(CLIENT).fail(play::What::Pick, libc::ECONNRESET);
        t.pass();
        t.net.at(LANE).bytes(b"one\n");
        t.pass();
        assert!(t.net.at(CLIENT).got().is_empty());
        assert!(t.net.at(LANE).is_flying(play::What::Recv));
        t.net.at(CLIENT).come(None);
        t.pass();
        t.net.at(CLIENT).bytes(b"2\n");
        t.pass();
        assert_eq!(t.net.at(LANE).sent(2), b"2\n");
        t.pass();
        t.net.at(LANE).bytes(b"two\n");
        t.pass();
        t.pass();
        assert_eq!(t.net.at(CLIENT).got(), b"= two\n");
        assert_eq!(t.net.at(LANE).room(), 512);
    });
}

#[test]
fn cross() {
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        run(|t| {
            for event in order {
                use libc::EPIPE;
                match event {
                    0 => t.net.at(LANE).bytes(b"one\n"),
                    1 => t.net.at(LANE).fail(play::What::Send, EPIPE),
                    _ => t.net.at(CLIENT).fail(play::What::Pick, libc::ECONNRESET),
                }
            }
            t.pass();
            t.pass();
            assert!(t.net.at(CLIENT).is_flying(play::What::Accept));
            assert!(!t.net.at(LANE).is_flying(play::What::Recv));
        });
    }
}
