use crate::{common, wrap::layers};
use dope::{limit, queue};
use dope_manifold::{conn, desk, io, keep, worker};
use dope_test::play;
use std::collections;

const MOST: usize = 4096;
const EACH: usize = 8;
const LANE: u32 = 6;
/// what the places of the deaf streams of one connection cost it
const PLACES: u64 = ((EACH - 1) * Slot::SIZE) as u64;

struct Far;

impl desk::Pool for Far {
    type Query = u8;
    type Reply = ();
    type Fault = desk::Miss;
    type Pin = ();
    type Own = ();
    const DEPTH: usize = 32;
    const ENDLESS: bool = false;
    const MOST: u32 = MOST as u32;
    const UP: usize = 0;
    const WARM: bool = false;
    const RETRY: desk::Retry = {
        use dope::timer::Span;
        desk::Retry::new(Span::ms(100), Span::ms(1000))
    };
}

type Slot<'d> = keep::Slot<desk::Wait<'d, Far>, keep::Plain<u8>>;

struct Host<'d> {
    desk: desk::Desk<'d, Far>,
    stock: keep::Stock<Slot<'d>>,
}

impl worker::Host for Host<'_> {
    type Log = ();
}

impl<'d> desk::Lend<'d, Far> for Host<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, Far> {
        &mut self.desk
    }
}

impl<'d> keep::Lent<Slot<'d>> for Host<'d> {
    fn stock(&mut self) -> &mut keep::Stock<Slot<'d>> {
        &mut self.stock
    }
}

struct Deaf;

impl<'d> io::Protocol<'d> for Deaf {
    type Host = Host<'d>;
    type Hold = ();
    type Work = desk::Wait<'d, Far>;
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 64;
    const TX: usize = 64;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Host<'d>, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            work,
            host,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        use dope_manifold::desk::Look;
        match work.keep().look(&host.desk) {
            Look::Idle(idle) => {
                let Some(&mut [query]) = wire.input.take(1) else {
                    return Ok(io::Step::Rest.into());
                };
                idle.ask(&mut host.desk, wire.seen.wake(), query);
            }
            Look::Done(answer, mut busy) => {
                if let Err(miss) = answer {
                    assert_eq!(miss, &desk::Miss::Full);
                    wire.out.space().put(&[0])?;
                    return Ok(io::Step::Rest.into());
                }
                if busy.bytes().first() == Some(&9) {
                    assert_eq!(busy.take(MOST), &[9; MOST]);
                    wire.out.space().put(&[9])?;
                    return Ok(io::Step::Rest.into());
                }
            }
            Look::Busy(_) => {}
        }
        Ok(io::Step::Wait.into())
    }
}

struct Lane<'d> {
    tags: collections::VecDeque<desk::Tag<'d, Far>>,
}

impl<'d> io::Protocol<'d> for Lane<'d> {
    type Host = Host<'d>;
    type Hold = desk::Lane<'d, Far>;
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 2 * MOST;
    const TX: usize = 64;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut Host<'d>, _: &mut Self::Hold, _: io::Origin) -> Self {
        Self {
            tags: Default::default(),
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
        let input = &mut wire.input;
        while input.bytes().len() >= MOST {
            let tag = self.tags.pop_front().expect("order");
            let mut order = tag.open(&mut host.desk);
            assert!(
                order.part(input, MOST).is_ok(),
                "the lane waits for a reader"
            );
            tag.done(&mut host.desk, ());
        }
        while let Some(desk::Next::Query(pull)) = hold.pull(&mut host.desk, wire.seen.wake()) {
            let (tag, query) = pull.mark(usize::MAX);
            self.tags.push_back(tag);
            wire.out.space().put(&[query])?;
        }
        Ok(io::Step::Rest.into())
    }
}

impl<'d> desk::Carry<'d, Far> for Lane<'d> {
    fn blame(_: io::Cause<&queue::Full>) -> desk::Miss {
        desk::Miss::Lost
    }
}

struct Front;

impl<'d> conn::Kind<'d> for Front {
    type Protocol = layers::Mux<Deaf, EACH>;
    type Intake = conn::Pick<4, 4>;
    type Pace = Self::Protocol;
    type Door = conn::Listen<'d, common::Gauge, 1>;
    const BESIDE: bool = false;
}

impl io::Pace for Lane<'_> {}

impl<'d> conn::Kind<'d> for Lane<'d> {
    type Protocol = Self;
    type Intake = conn::Own<1>;
    type Pace = Self;
    type Door = desk::Dial<'d, Far>;
    const BESIDE: bool = true;
}

type Rows<'d> = conn::Conns<'d, Front, worker::Zero>;
type Next<'d> = worker::After<worker::Zero, Rows<'d>>;
type Back<'d> = conn::Conns<'d, Lane<'d>, Next<'d>>;
type Lab<'r, 'd> = play::Lab<'r, 'd, (Rows<'d>, Back<'d>)>;

/// the rows of both kinds, and how much strangers may fill
struct Rooms(conn::Rooms, conn::Rooms, u64);

impl dope_test::Stock for Rooms {
    type Bed<'d> = (
        conn::Bed<'d, Front, worker::Zero>,
        conn::Bed<'d, Lane<'d>, Next<'d>>,
    );

    fn purse(&self) -> limit::Purse {
        limit::Purse {
            pool: self.2,
            ..().purse()
        }
    }
}

/// one connection with deaf streams, one that reads, and a lane that answers both
fn run(pool: u64, test: impl FnOnce(&mut Lab<'_, '_>, common::Gauge)) {
    use dope_sys::ring::{Depth, Plan};
    use dope_test::{
        Stock as _,
        play::{Engine, Net},
    };
    use std::num::NonZeroU32;
    let one = NonZeroU32::MIN;
    let plan = Plan {
        entries: Depth::fixed::<32>(),
        returns: Depth::fixed::<64>(),
        files: NonZeroU32::new(8).expect("files"),
    };
    let rooms = Rooms(
        conn::Rooms::new::<Front>(NonZeroU32::new(4).expect("rows")).expect("rows"),
        conn::Rooms::new::<Lane>(one).expect("lane"),
        pool,
    );
    let net = Net::new();
    rooms.open::<Engine, _>(&plan, |site| {
        use crate::lanes::peer;
        use dope::random::{Domain, Salt, Seed};
        use dope_manifold::worker::Worker;
        use dope_test::{Clock, play::What};
        let salt = Salt::from_seed(&Seed::from_bytes([5; 16]), Domain::new(*b"boundary", 0));
        let (mut far, dial) = desk::Desk::open(site.seed, 1, salt, ());
        far.group(0)
            .expect("group")
            .aim(&mut far, &[(&peer(1)).into()], None);
        let mut host = Host {
            desk: far,
            stock: keep::Stock::new(32),
        };
        let port = site.ring.files(1).expect("port").at(0);
        let gauge = common::Gauge::default();
        let door = conn::Listen::new([(port, 1)], gauge.clone(), site.purse);
        let kinds = (
            site.store
                .0
                .mount(&mut site.bed.0, site.ring, door, &mut host)
                .expect("rows"),
            site.store
                .1
                .mount(&mut site.bed.1, site.ring, dial, &mut host)
                .expect("lane"),
        );
        let work = Worker {
            ring: site.ring,
            bell: site.bell,
            kinds,
            host,
        };
        let mut t = play::Lab {
            work,
            net,
            now: Clock::tick(1000),
        };
        t.calm();
        for slot in [2, 3] {
            // over TCP the receive stays, so each takes one window
            t.net.at(slot).come(Some(peer(slot as u16)));
            t.calm();
        }
        for name in 1..=EACH as u8 {
            t.net.at(2).bytes(&[name, 1, name]);
            t.calm();
        }
        t.net.at(LANE).done(What::Connect);
        t.calm();
        assert_eq!(t.net.at(LANE).sent(64), [1, 2, 3, 4, 5, 6, 7, 8]);
        t.calm();
        for _ in 0..EACH / 2 {
            t.net.at(LANE).bytes(&[7; 2 * MOST]);
            t.calm();
            assert!(t.net.at(LANE).is_flying(What::Recv));
        }
        t.net.at(3).bytes(&[1, 1, 9]);
        t.calm();
        assert_eq!(t.net.at(LANE).sent(64), [9]);
        t.calm();
        t.net.at(LANE).bytes(&[9; MOST]);
        t.calm();
        assert_eq!(t.net.at(3).got(), [1, 1, 9]);
        test(&mut t, gauge);
    });
}

/// a pool whose half for gifts has the places and `most` bytes, and an eighth of it on top
const fn pool(most: usize) -> u64 {
    2 * ((PLACES + most as u64) * 8 / 7 + 8)
}

/// replies that nobody reads are owed by the connection that asked for them, and those without room fail
#[test]
fn bound() {
    run(pool(EACH * MOST), |t, gauge| {
        assert_eq!(t.net.at(2).got(), [], "all are kept");
        assert!(gauge.said.gone.borrow().is_empty());
    });
    run(pool(3 * MOST), |t, gauge| {
        let lost = [4, 5, 6, 7, 8].map(|name| [name, 1, 0]);
        assert_eq!(t.net.at(2).got(), lost.as_flattened());
        assert!(gauge.said.gone.borrow().is_empty(), "nobody goes for it");
    });
}

#[test]
fn many() {
    run(1 << 40, |t, gauge| {
        t.net.at(2).bytes(&[EACH as u8 + 1, 1, 1]);
        t.calm();
        assert_eq!(*gauge.said.gone.borrow(), [0], "one stream too many");
        t.time(11_001);
        t.calm();
        assert_eq!(*gauge.said.gone.borrow(), [0, 1], "nobody silent");
    });
}
