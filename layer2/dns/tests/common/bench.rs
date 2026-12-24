use crate::common::site;
use dope::timer;
use dope_manifold::{chore, conn, worker};
use dope_test::play;

type Lanes<'d> = conn::Conns<'d, dope_dns::Lane<'d, site::App<'d>>, worker::Zero>;
type Seeks<'d> = chore::Team<'d, dope_dns::Seek<'d, site::App<'d>>, 40>;
type Second<'d> = worker::After<worker::After<worker::Zero, Lanes<'d>>, Seeks<'d>>;
type Sites<'d> = conn::Conns<'d, site::Echo<'d>, Second<'d>>;
type Kinds<'d> = (
    Lanes<'d>,
    (Seeks<'d>, (Sites<'d>, chore::Chores<'d, site::Asker>)),
);

struct Rows([conn::Rooms; 2]);

impl dope_test::Stock for Rows {
    type Bed<'d> = (
        conn::Bed<'d, dope_dns::Lane<'d, site::App<'d>>, worker::Zero>,
        conn::Bed<'d, site::Echo<'d>, Second<'d>>,
    );
}

pub struct Bench<'r, 'd> {
    pub turns: Turns<'r, 'd>,
    pub dns: Server,
}

pub struct Turns<'r, 'd> {
    pub lab: play::Lab<'r, 'd, Kinds<'d>>,
    pub now: u64,
    pub rest: timer::Span,
}

pub struct Server {
    lane: u32,
    asked: Vec<(u8, u8)>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum At {
    Dns(u32),
    Site(u32),
}

impl At {
    const fn slot(self) -> u32 {
        match self {
            At::Dns(row) => 1 + row,
            At::Site(row) => 3 + row,
        }
    }
}

impl Turns<'_, '_> {
    pub fn contains(&self, at: At, what: play::What) -> bool {
        self.lab.net.at(at.slot()).is_flying(what)
    }

    pub fn pass(&mut self, ms: u64) {
        self.now += ms;
        self.lab.time(self.now);
        self.lab.enter();
        self.rest = self.lab.calm();
    }

    pub fn sleep(&mut self) {
        assert_ne!(self.rest, timer::Span::NEVER, "it sleeps for ever");
        self.pass(self.rest.get());
    }

    pub fn come(&mut self, at: At, result: Result<(), i32>) {
        let slot = self.lab.net.at(at.slot());
        match result {
            Ok(()) => slot.done(play::What::Connect),
            Err(code) => slot.fail(play::What::Connect, code),
        }
        self.pass(0);
    }

    pub fn sent(&mut self, at: At) -> Vec<u8> {
        let bytes = self.lab.net.at(at.slot()).sent(usize::MAX);
        self.pass(0);
        bytes
    }

    pub fn bytes(&mut self, at: At, bytes: &[u8]) {
        self.lab.net.at(at.slot()).bytes(bytes);
        self.pass(0);
    }

    pub fn peer(&self, at: At) -> String {
        let held = self.lab.net.at(at.slot()).peek(play::What::Connect);
        let held = held.expect("pending connection");
        held.peer.expect("peer").to_string()
    }
}

impl Server {
    fn query(&mut self, turns: &mut Turns<'_, '_>, (lane, pending): (u32, play::What)) -> Vec<u8> {
        self.lane = lane;
        let at = At::Dns(lane);
        self.asked.clear();
        if pending == play::What::Connect {
            turns.come(at, Ok(()));
            if !turns.contains(at, play::What::Send) {
                return Vec::new();
            }
        }
        let bytes = turns.sent(at);
        let mut rest = &bytes[..];
        while let [high, low, tail @ ..] = rest {
            let (question, next) = tail.split_at(u16::from_be_bytes([*high, *low]).into());
            self.asked.push((question[question.len() - 3], question[1]));
            rest = next;
        }
        bytes
    }

    pub fn kinds(&self) -> Vec<u8> {
        self.asked.iter().map(|(kind, _)| *kind).collect()
    }

    pub fn sign(&self, frames: &[u8]) -> Vec<u8> {
        let mut bytes = frames.to_vec();
        let mut at = 0;
        while let Some([high, low, _, id]) = bytes.get(at..at + 4) {
            let size = usize::from(u16::from_be_bytes([*high, *low]));
            let asked = self.asked.iter().find(|(kind, _)| kind == id);
            if size > 1 {
                bytes[at + 3] = asked.map_or(200, |(_, id)| *id);
            }
            at += 2 + size;
        }
        bytes
    }
}

impl<'r, 'd> Bench<'r, 'd> {
    fn new(
        dope_test::Site {
            ring,
            seed,
            bell,
            store: Rows([first, second]),
            bed: (one, two),
            ..
        }: dope_test::Site<'r, 'd, Rows, play::Engine>,
        net: play::Net,
        targets: &[&str],
        servers: &dope_dns::Servers,
    ) -> Self {
        use dope_dns::Lookup;
        use dope_manifold::{desk::Desk, worker::Worker};
        use dope_test::Clock;
        let salt = |at| {
            use dope::random::{Domain, Salt, Seed};
            let seed = Seed::from_bytes([1; 16]);
            Salt::from_seed(&seed, Domain::new(*b"dns test", at))
        };
        let (left, right) = seed.split();
        let (names, dial) = Lookup::desk(left, servers, salt(0));
        let (pool, door) = Desk::open(right, targets.len(), salt(1), ());
        let mut host = site::App {
            names,
            site: pool,
            log: Vec::new(),
            took: 0,
            asks: 0,
            wake: None,
        };
        let dns = first.mount(one, ring, dial, &mut host).expect("lanes");
        let sites = second.mount(two, ring, door, &mut host).expect("sites");
        let seeks = targets.iter().zip(0..).map(|(text, key)| {
            use dope_dns::Target;
            let target = Target::parse(text, None).expect("target");
            dope_dns::Seek::new(target, key)
        });
        let seeks = chore::Team::new(seeks, &mut host);
        let asker = chore::Chores::new(site::Asker, &mut host);
        let work = Worker {
            ring,
            bell,
            host,
            kinds: (dns, (seeks, (sites, asker))),
        };
        Self {
            turns: Turns {
                lab: play::Lab {
                    work,
                    net,
                    now: Clock::tick(0),
                },
                now: 1,
                rest: timer::Span::ZERO,
            },
            dns: Server {
                lane: 0,
                asked: Vec::new(),
            },
        }
    }
}

impl Bench<'_, '_> {
    pub fn run(targets: &[&str], count: u8, test: impl FnOnce(&mut Bench<'_, '_>)) {
        use dope_sys::ring::{Depth, Plan};
        use dope_test::Stock as _;
        use std::{net::SocketAddr, num::NonZeroU32};
        let server = |last| SocketAddr::from(([127, 0, 0, last], 53));
        let servers = dope_dns::Servers::new((1..=count).map(server)).expect("servers");
        let plan = Plan {
            entries: Depth::fixed::<16>(),
            returns: Depth::fixed::<32>(),
            files: NonZeroU32::new(8).expect("files"),
        };
        let rows = NonZeroU32::new(2).expect("rows");
        let rooms = [
            conn::Rooms::new::<dope_dns::Lane<'_, site::App<'_>>>(rows),
            conn::Rooms::new::<site::Echo>(rows),
        ];
        let net = play::Net::new();
        Rows(rooms.map(|rooms| rooms.expect("rooms"))).open(&plan, |own| {
            let mut bench = Bench::new(own, net, targets, &servers);
            bench.turns.pass(0);
            test(&mut bench);
        });
    }

    pub fn wait(&mut self) {
        let begin = self.turns.now;
        while self.busy().is_none() {
            self.turns.sleep();
            assert!(self.turns.now - begin < 600_000, "nobody asks again");
        }
    }

    pub fn busy(&self) -> Option<(u32, play::What)> {
        (0..2).find_map(|row| {
            [play::What::Connect, play::What::Send]
                .into_iter()
                .find(|what| self.turns.contains(At::Dns(row), *what))
                .map(|what| (row, what))
        })
    }

    pub fn server(&self) -> String {
        let (row, _) = self.busy().expect("a lookup");
        self.turns.peer(At::Dns(row))
    }

    pub fn refuse(&mut self, code: i32) {
        let (row, _) = self.busy().expect("a lookup");
        self.turns.come(At::Dns(row), Err(code));
    }

    pub fn query(&mut self) -> Vec<u8> {
        let pending = self.busy().expect("a lookup");
        self.dns.query(&mut self.turns, pending)
    }

    pub fn answer(&mut self, bytes: &[u8]) {
        self.turns.bytes(At::Dns(self.dns.lane), bytes);
    }

    pub fn serve(&mut self, answers: &[Vec<u8>]) {
        self.query();
        for answer in answers {
            let answer = self.dns.sign(answer);
            self.answer(&answer);
        }
    }

    pub fn good(&mut self, ttl: u32, lasts: &[u8]) {
        use crate::common::answer::Answer;
        self.serve(&[Answer::part(1, ttl, lasts), Answer::part(28, ttl, &[])]);
    }

    pub fn ask(&mut self) {
        self.turns.lab.work.host.want();
        self.turns.pass(0);
    }

    pub fn log(&mut self) -> Vec<String> {
        use std::mem::take;
        take(&mut self.turns.lab.work.host.log)
    }
}
