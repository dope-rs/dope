use crate::{askers, link, pools};
use dope::{random, timer};
use dope_manifold::{chore, conn, desk, worker};
use dope_sys::{ring, socket::addr};
use dope_test::{Stock as _, play};
use std::{collections, marker};

/// slot 0 belongs to the ring, the lanes follow
const FIRST: u32 = 1;

/// the behaviour of a lane
pub(super) struct Law {
    /// bytes of a question it takes at once
    pub(super) most: usize,
    /// bytes of an answer it passes on at once
    pub(super) piece: usize,
    /// passes on complete answers only
    pub(super) is_slow: bool,
    /// takes no question before a `HELLO`
    pub(super) is_shy: bool,
    /// answers each question itself, with its query
    pub(super) is_echo: bool,
    /// breaks after this many questions in all
    pub(super) cut: Option<usize>,
    /// needs a `HELLO` after its keeper has left
    pub(super) is_lazy: bool,
    /// drops each question once before it takes it
    pub(super) is_coy: bool,
}

pub(super) struct Host<'d, U: desk::Pool> {
    pub(super) desk: desk::Desk<'d, U>,
    pub(super) lines: Vec<link::Line<'d, U>>,
    /// the row that took each question, in order
    pub(super) takes: Vec<usize>,
    /// questions that were dropped once
    pub(super) drops: collections::HashSet<u8>,
    /// a load sent behind the next question
    pub(super) body: Option<&'static [u8]>,
    pub(super) talk: askers::Talk<'d>,
    pub(super) law: Law,
}

impl<U: desk::Pool> worker::Host for Host<'_, U> {
    type Log = dope_test::Told;
}

impl<'d, U: desk::Pool> Host<'d, U> {
    /// takes the tag of an order from its lane
    pub(super) fn tag(&mut self, row: usize, number: usize) -> desk::Tag<'d, U> {
        let tag = self.lines[row].tags[number].take();
        tag.expect("an order")
    }
}

impl<'d, U: desk::Pool> desk::Lend<'d, U> for Host<'d, U> {
    fn desk(&mut self) -> &mut desk::Desk<'d, U> {
        &mut self.desk
    }
}

type Lanes<'d, U> = conn::Conns<'d, link::Link<U>, worker::Zero>;
type Kinds<'d, U> = (Lanes<'d, U>, chore::Chores<'d, crate::askers::Askers<U>>);

/// a worker with a pool and its askers, on a played kernel
pub(super) struct World<'r, 'd, U: pools::Bytes> {
    pub(super) lab: play::Lab<'r, 'd, Kinds<'d, U>>,
}

/// the memory for one kind of row
pub(super) struct Rooms<K>(pub(super) conn::Rooms, marker::PhantomData<fn(K)>);

impl<K: for<'d> conn::Kind<'d>> dope_test::Stock for Rooms<K> {
    type Bed<'d>
        = conn::Bed<'d, K, worker::Zero>
    where
        Self: 'd;
}

impl<K: for<'d> conn::Kind<'d>> Rooms<K> {
    /// with a ring that has a slot for each row and for one port
    pub(super) fn make(rows: u32) -> (Self, ring::Plan) {
        use dope_sys::ring::Depth;
        use std::num::NonZeroU32;
        let rows = NonZeroU32::new(rows).expect("rows");
        let plan = ring::Plan {
            entries: Depth::fixed::<128>(),
            returns: Depth::fixed::<256>(),
            files: rows.checked_add(FIRST + 1).expect("files"),
        };
        let rooms = conn::Rooms::new::<K>(rows).expect("rooms");
        (Self(rooms, marker::PhantomData), plan)
    }
}

pub(super) fn peer(port: u16) -> addr::Internet {
    use std::net::SocketAddr;
    addr::Internet::from(&SocketAddr::from(([127, 0, 0, 1], port)))
}

/// jitter of the pauses
pub(super) fn salt() -> random::Salt {
    use dope::random::{Domain, Seed};
    random::Salt::from_seed(&Seed::from_bytes([1; 16]), Domain::new(*b"pooltest", 0))
}

/// a desk with `groups` groups and up to `rows` lanes, nobody is dialled yet
pub(super) fn run<U: pools::Bytes>(
    groups: usize,
    rows: u32,
    test: impl for<'r, 'd> FnOnce(&mut World<'r, 'd, U>),
) {
    held(&vec![0; groups], rows, test);
}

/// groups with fixed counts, set before any row exists; group 0 is dialled to port 1
pub(super) fn held<U: pools::Bytes>(
    holds: &[u32],
    rows: u32,
    test: impl for<'r, 'd> FnOnce(&mut World<'r, 'd, U>),
) {
    use dope_test::play::{Engine, Net};
    let net = Net::new();
    let (rooms, plan) = Rooms::<link::Link<U>>::make(rows);
    rooms.open::<Engine, _>(&plan, |site| {
        use dope_manifold::worker::Worker;
        use dope_test::Clock;
        let (mut pool, door) = desk::Desk::open(site.seed, holds.len(), salt(), ());
        for (at, &count) in holds.iter().enumerate().filter(|hold| *hold.1 != 0) {
            let group = pool.group(at).expect("a group");
            group.hold(&mut pool, count);
            group.aim(&mut pool, &[peer(at as u16 + 1)], None);
        }
        let mut host = Host {
            desk: pool,
            lines: (0..rows).map(|_| Default::default()).collect(),
            takes: Vec::new(),
            drops: collections::HashSet::new(),
            body: None,
            talk: Default::default(),
            law: Law {
                most: usize::MAX,
                piece: usize::MAX,
                is_slow: false,
                is_shy: false,
                is_echo: false,
                cut: None,
                is_lazy: false,
                is_coy: false,
            },
        };
        let lanes = site.store.0.mount(site.bed, site.ring, door, &mut host);
        let askers = chore::Chores::new(crate::askers::Askers(marker::PhantomData), &mut host);
        let work = Worker {
            ring: site.ring,
            bell: site.bell,
            kinds: (lanes.expect("lanes"), askers),
            host,
        };
        let now = Clock::tick(0);
        let mut world = World {
            lab: play::Lab { work, net, now },
        };
        world.lab.pass();
        test(&mut world);
    });
}

/// work done so far: turns, bells and kernel requests
fn done<'d, U: pools::Bytes>(lab: &play::Lab<'_, 'd, Kinds<'d, U>>) -> (usize, usize, usize) {
    let host = &lab.work.host;
    let turns = host.lines.iter().map(|line| line.book.turns).sum();
    (turns, host.talk.rung.len(), lab.net.log().len())
}

impl<'d, U: pools::Bytes> World<'_, 'd, U> {
    /// one pass; if the worker would sleep, a second pass must find no work
    #[track_caller]
    pub(super) fn pass(&mut self) -> timer::Span {
        let rest = self.lab.pass();
        let is_quiet = self.lab.work.ring.is_empty() && !self.lab.net.is_told();
        if is_quiet && rest != timer::Span::ZERO {
            let was = done(&self.lab);
            assert_eq!(self.lab.pass(), rest);
            assert_eq!(done(&self.lab), was, "the worker sleeps, and there is work");
        }
        rest
    }

    /// the peer of a row
    pub(super) const fn peer(&self, row: u32) -> play::Slot<'_> {
        self.lab.net.at(FIRST + row)
    }

    /// sets the peers of a group, by port
    pub(super) fn aim(&mut self, group: usize, ports: &[u16]) -> desk::Change {
        let desk = &mut self.lab.work.host.desk;
        let peers: Vec<_> = ports.iter().copied().map(peer).collect();
        let group = desk.group(group).expect("a group");
        group.aim(desk, &peers, None)
    }

    /// connects a lane and greets it
    pub(super) fn up(&mut self, row: u32) {
        use crate::far::hello;
        self.peer(row).done(play::What::Connect);
        self.pass();
        self.say(row, &[hello()]);
        self.pass();
    }

    /// one lane that is up for each of the first `count` groups, in the row of its number
    pub(super) fn stand(&mut self, count: u32) {
        for row in 0..count {
            let desk = &mut self.lab.work.host.desk;
            let group = desk.group(row as usize).expect("a group");
            group.hold(desk, 1);
            group.aim(desk, &[peer(row as u16 + 1)], None);
            self.pass();
            self.up(row);
        }
    }

    /// frames from the peer, landed together in the next pass
    pub(super) fn say(&self, row: u32, words: &[Vec<u8>]) {
        self.peer(row).bytes(&words.concat());
    }

    /// what the peer received since the last call, one line for each question
    pub(super) fn got(&mut self, row: u32) -> String {
        let mut text = Vec::new();
        while self.peer(row).is_flying(play::What::Send) {
            text.extend(self.peer(row).sent(usize::MAX));
            self.pass();
        }
        String::from_utf8(text).expect("text")
    }

    /// adds an act for the next turn of an asker
    pub(super) fn tell(&mut self, who: impl Into<askers::Who>, act: askers::Act) {
        let talk = &mut self.lab.work.host.talk;
        talk.acts.push((who.into(), act));
        talk.wake.expect("a turn of the askers").wake();
    }

    pub(super) fn ask(&mut self, who: impl Into<askers::Who>, ask: impl Into<askers::Ask>) {
        self.tell(who, askers::Act::Ask(ask.into()));
    }

    pub(super) fn note(&mut self, who: impl Into<askers::Who>) -> &mut askers::Note {
        let who = who.into();
        &mut self.lab.work.host.talk.notes[who.row as usize][who.hand]
    }

    /// looks in a turn of its own
    pub(super) fn look(&mut self, who: impl Into<askers::Who>) -> askers::Seen {
        let who = who.into();
        self.tell(who, askers::Act::Look);
        self.pass();
        self.note(who).seen.expect("he looked")
    }

    /// takes bytes in a turn of its own
    pub(super) fn take(&mut self, who: impl Into<askers::Who>, count: usize) -> Vec<u8> {
        let who = who.into();
        self.tell(who, askers::Act::Take(count));
        self.pass();
        self.note(who).heard()
    }

    /// checks a finished answer, reads and ends it, in a turn of its own
    #[track_caller]
    pub(super) fn read(
        &mut self,
        who: impl Into<askers::Who>,
        answer: Result<u8, desk::Miss>,
        bytes: &[u8],
    ) {
        let who = who.into();
        for act in [
            askers::Act::Look,
            askers::Act::Take(usize::MAX),
            askers::Act::End,
        ] {
            self.tell(who, act);
        }
        self.pass();
        assert_eq!(self.note(who).seen, Some(askers::Seen::Done(answer)));
        assert_eq!(self.note(who).heard(), bytes);
    }

    /// rows whose bells rang since the last call
    pub(super) fn rung(&mut self) -> Vec<u32> {
        use std::mem::take;
        take(&mut self.lab.work.host.talk.rung)
    }

    /// whether a lane is woken for its next turn
    pub(super) fn is_called(&self, row: u32) -> bool {
        use dope_test::Ear;
        let work = &self.lab.work;
        let wake = work.host.lines[row as usize].wake;
        Ear(work.bell).is_rung(wake.expect("a turn of the lane").at)
    }

    /// a running order of a lane
    pub(super) fn order(&mut self, row: u32, number: usize) -> desk::Order<'_, 'd, U> {
        let host = &mut self.lab.work.host;
        let tag = host.lines[row as usize].tags[number].as_ref();
        tag.expect("an order").open(&mut host.desk)
    }
}
