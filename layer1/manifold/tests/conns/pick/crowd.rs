//! every short story of three rows, when a pass has the share of one turn
use crate::common;
use dope::{queue, timer};
use dope_manifold::{conn, io};
use dope_sys::ring;
use dope_test::play;
use std::{cell, marker};

const DEPTH: [ring::Depth; 2] = [ring::Depth::fixed::<64>(); 2];
const ROWS: usize = 3;
/// letters that a peer sends at most, and full pages
const ASKS: usize = 2;
const FILLS: usize = 2;
/// bytes of the answer to one letter, `TX` at a time
const SIZE: usize = 6;

type Pool<const DUPLEX: bool> = Small<common::Pick<Long<DUPLEX>, 3, 4>, true>;
type Own<const DUPLEX: bool, const BESIDE: bool> = Small<common::Own<Long<DUPLEX>, true>, BESIDE>;

/// the same rows, whose pass has the share of one turn
struct Small<K, const BESIDE: bool>(marker::PhantomData<K>);

impl<K: io::Pace, const BESIDE: bool> io::Pace for Small<K, BESIDE> {
    const IDLE: timer::Span = K::IDLE;
    const WAIT: timer::Span = K::WAIT;
    const SEND: timer::Span = K::SEND;
    const SHARE: u32 = 1;
}

impl<'d, K, P, const BESIDE: bool> conn::Kind<'d> for Small<K, BESIDE>
where
    K: conn::Kind<'d, Protocol = P, Door = conn::Listen<'d, common::Gauge, 1>> + io::Pace,
    P: io::Protocol<'d, Hold = (), Host = common::Host<Tales>>,
{
    type Protocol = P;
    type Intake = K::Intake;
    type Pace = Self;
    type Door = K::Door;
    const BESIDE: bool = BESIDE;
}

/// answers each `l` with the next `SIZE` numbers, and counts `u`
struct Long<const DUPLEX: bool>(usize);

/// what a row has done
#[derive(Clone, Copy, Debug, Default)]
struct Tale {
    turns: usize,
    owed: usize,
    said: u8,
    /// when its last answer was out
    last: usize,
    /// letters read, and when it last read a full page
    read: usize,
    full: usize,
}

#[derive(Default)]
struct Tales {
    opened: usize,
    /// counts answers and their ends
    time: usize,
    rows: [Tale; ROWS],
}

impl<'d, const DUPLEX: bool> io::Protocol<'d> for Long<DUPLEX> {
    type Host = common::Host<Tales>;
    type Hold = ();
    type Work = ();
    type Load = &'static [u8];
    type Error = queue::Full;
    const RX: usize = 4;
    const TX: usize = 4;
    const DUPLEX: bool = DUPLEX;
    const FIRST: bool = false;

    fn open(host: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        host.0.opened += 1;
        Self(host.0.opened - 1)
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { host, io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        let Tales { time, rows, .. } = &mut host.0;
        let tale = &mut rows[self.0];
        tale.turns += 1;
        let said = tale.said;
        let letters = wire.input.bytes().len();
        for &mut letter in wire.input.take(letters).into_iter().flatten() {
            tale.owed += if letter == b'l' { SIZE } else { 0 };
        }
        tale.read += letters;
        if letters == Self::RX {
            *time += 1;
            tale.full = *time;
        }
        while tale.owed != 0 {
            if wire.out.space().put(&[tale.said]).is_err() {
                return Ok(wire.out.tide().full().into());
            }
            tale.said += 1;
            tale.owed -= 1;
            if tale.said == said + 1 {
                *time += 1;
                tale.last = *time;
            }
        }
        use dope_manifold::io::Step;
        Ok(Step::Rest.into())
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Move {
    /// the peer sends a letter that wants an answer
    Say(usize),
    /// it sends a page of others
    Fill(usize),
    /// it takes one byte of what is sent, or all
    Part(usize),
    All(usize),
    Pass,
}

/// whose pages the rows use
#[derive(Clone, Copy, Debug)]
enum Pages {
    Own,
    /// borrowed; a peer takes so many bytes at once, before the rest flies, or all
    Lent(Option<usize>),
}

/// three rows, their peers, and what has to come next
struct Crowd<'t, 'r, 'd, K: conn::Kind<'d>> {
    game: &'t mut common::Game<'r, 'd, K>,
    pages: Pages,
    /// letters that want an answer, and pages of others
    said: [[usize; 2]; ROWS],
    got: [Vec<u8>; ROWS],
    /// rows whose last page was full and that have not asked since, with the pass from which they may
    full: Vec<(usize, Option<usize>)>,
    /// something has landed, or the worker does not sleep
    is_awake: bool,
    /// the most rows that one pass left over
    left: usize,
    /// a line for each pass
    told: &'t cell::RefCell<Vec<String>>,
}

impl<'d, K> Crowd<'_, '_, 'd, K>
where
    K: conn::Kind<'d, Protocol: io::Protocol<'d, Host = common::Host<Tales>>>,
{
    fn tales(&self) -> [Tale; ROWS] {
        self.game.lab.work.host.0.rows
    }

    fn is_out(&self, row: usize) -> bool {
        self.game.peer(row as u32).is_flying(play::What::Send)
    }

    fn play(&mut self, action: Move) {
        self.is_awake = true;
        match action {
            Move::Say(row) => {
                self.game.peer(row as u32).say(b"l");
                self.said[row][0] += 1;
            }
            Move::Fill(row) => {
                self.game.peer(row as u32).say(b"uuuu");
                self.said[row][1] += 1;
            }
            Move::Part(row) => self.land(row, 1),
            Move::All(row) => self.land(row, usize::MAX),
            Move::Pass => self.pass(),
        }
    }

    fn land(&mut self, row: usize, most: usize) {
        self.got[row].extend(self.game.peer(row as u32).sent(most));
        let host = &mut self.game.lab.work.host.0;
        host.time += 1;
        host.rows[row].last = host.time;
    }

    fn pass(&mut self) {
        let before = self.tales();
        // it has more to send, and its last answer is out
        let can_go = |row: &usize| {
            let Tale { owed, said, .. } = before[*row];
            owed != 0 && self.got[*row].len() == usize::from(said)
        };
        let ready: Vec<_> = (0..ROWS).filter(can_go).collect();
        for row in 0..ROWS {
            if let Pages::Lent(room) = self.pages {
                self.game.peer(row as u32).space(room);
            }
        }
        let rest = self.game.lab.pass();
        let tales = self.tales();
        for (row, got) in self.got.iter_mut().enumerate() {
            got.extend(self.game.peer(row as u32).got());
        }
        let asks = self.game.lab.net.trace().join(" ");
        let line = format!("{asks} | rest {rest:?} | could {ready:?} | {before:?} => {tales:?}");
        self.told.borrow_mut().push(line);
        let went = |row: &usize| tales[*row].turns != before[*row].turns;
        let heard = |row: &usize| tales[*row].read != before[*row].read;
        // a letter that was read beside an answer is answered behind it, and is no new one
        let keeps = K::BESIDE && !<K::Protocol as io::Protocol<'d>>::DUPLEX;
        assert!(
            ready.is_empty() || ready.iter().any(went) || keeps && (0..ROWS).any(|row| went(&row)),
            "nobody of {ready:?} goes on"
        );
        let goes: Vec<_> = ready
            .iter()
            .filter(|row| went(row) && !heard(row))
            .collect();
        assert!(goes.len() <= 1, "{goes:?} go on in one pass");
        let left: Vec<_> = ready.iter().filter(|row| !went(row)).collect();
        self.left = self.left.max(left.len());
        let last = |row: &usize| before[*row].last;
        if let Some(first) = left.into_iter().min_by_key(|row| last(row)) {
            let is_older = |row: &&usize| last(row) < last(first);
            assert!(goes.iter().all(is_older), "{goes:?} goes on before {first}");
        }
        self.hears(before, tales);
        let sleeps = rest != timer::Span::ZERO;
        for (row, tale) in tales.iter().enumerate() {
            let is_stuck = tale.owed != 0 && !self.is_out(row);
            assert!(
                !sleeps || !is_stuck,
                "sleeps, and row {row} has more to send"
            );
        }
        self.is_awake = !sleeps || !self.game.lab.is_quiet();
    }

    /// behind full pages: as many receive as the share allows, here one, and none before who might have in an earlier pass
    fn hears(&mut self, before: [Tale; ROWS], tales: [Tale; ROWS]) {
        use dope_test::play::Seen;
        for (row, tale) in tales.iter().enumerate() {
            if tale.full != before[row].full {
                self.full.retain(|other| other.0 != row);
                self.full.push((row, None));
            }
        }
        let pass = self.told.borrow().len();
        for (row, since) in &mut self.full {
            let (tale, got) = (tales[*row], self.got[*row].len());
            let is_last = tale.owed == 0 && (K::BESIDE || got == usize::from(tale.said));
            // a borrowed page is free for the next receive whatever its row still owes
            let is_lent = matches!(self.pages, Pages::Lent(_));
            if is_lent || <K::Protocol as io::Protocol<'d>>::DUPLEX || is_last {
                since.get_or_insert(pass);
            }
        }
        let seen = self.game.lab.net.seen();
        let line = format!("    seen {seen:?} full {:?}", self.full);
        self.told.borrow_mut().push(line);
        let asks = seen
            .into_iter()
            .filter(|(_, seen)| matches!(seen, Seen::Asks(play::What::Recv | play::What::Pick)));
        let asks: Vec<_> = asks.map(|(slot, _)| slot as usize - 2).collect();
        let (heard, left): (Vec<_>, Vec<_>) =
            self.full.iter().partition(|(row, _)| asks.contains(row));
        assert!(
            heard.len() <= 1,
            "{heard:?} receive in one pass, all behind full pages"
        );
        let first = left.iter().filter_map(|(_, since)| *since).min();
        for (row, since) in &heard {
            assert!(since.is_some(), "{row} receives beside what it owes");
            assert!(
                first.is_none_or(|first| *since <= Some(first)),
                "{row} receives, and somebody has waited since {first:?}"
            );
        }
        self.full = left;
    }

    fn next(&self) -> Vec<Move> {
        let mut next = Vec::new();
        // the rows are alike until they speak
        let spoken = self.said.iter().take_while(|said| **said != [0; 2]);
        let spoken = spoken.count();
        for row in 0..ROWS {
            let [letters, fills] = self.said[row];
            if letters < ASKS && row <= spoken {
                next.push(Move::Say(row));
            }
            if fills < FILLS && row <= spoken {
                next.push(Move::Fill(row));
            }
            if let Some(send) = self.game.peer(row as u32).peek(play::What::Send) {
                next.push(Move::All(row));
                if send.bytes.len() > 1 {
                    next.push(Move::Part(row));
                }
            }
        }
        next.extend(self.is_awake.then_some(Move::Pass));
        next
    }

    /// all peers take what comes: every byte arrives once and in its place, and then the worker sleeps
    fn end(&mut self) {
        let mut rounds = 0..100;
        while self.is_awake || (0..ROWS).any(|row| self.is_out(row)) {
            rounds.next().expect("it never ends");
            for row in 0..ROWS {
                if self.is_out(row) {
                    self.play(Move::All(row));
                }
            }
            self.pass();
        }
        for (row, got) in self.got.iter().enumerate() {
            let [letters, fills] = self.said[row];
            let all = 0..(letters * SIZE) as u8;
            assert!(got.iter().copied().eq(all), "row {row} got {got:?}");
            assert_eq!(self.tales()[row].read, letters + 4 * fills, "row {row}");
        }
    }
}

/// a story by its name, told when a panic ends it
struct Name<'s> {
    story: &'s [Move],
    pages: Pages,
    told: cell::RefCell<Vec<String>>,
}

impl Drop for Name<'_> {
    fn drop(&mut self) {
        use std::thread::panicking;
        if panicking() {
            let Self { story, pages, told } = self;
            eprintln!("{story:?} {pages:?}\n{}", told.get_mut().join("\n"));
        }
    }
}

/// tells a story from its start to a good end; returns what could come behind it, and the most rows left over
fn tell<K, P>(story: &[Move], pages: Pages) -> (Vec<Move>, usize)
where
    K: for<'d> conn::Kind<'d, Protocol = P, Door = conn::Listen<'d, common::Gauge, 1>>,
    P: for<'d> io::Protocol<'d, Hold = (), Host = common::Host<Tales>>,
{
    let mut told = (Vec::new(), 0);
    let name = Name {
        story,
        pages,
        told: cell::RefCell::default(),
    };
    use crate::common::run;
    run::<K, _>(ROWS as u32, DEPTH, |game| {
        game.fill(ROWS as u32);
        game.lab.calm();
        game.lab.net.watch();
        game.lab.net.seen();
        let mut crowd = Crowd {
            game,
            pages,
            said: [[0; 2]; ROWS],
            got: Default::default(),
            full: Vec::new(),
            is_awake: false,
            left: 0,
            told: &name.told,
        };
        story.iter().for_each(|action| crowd.play(*action));
        let next = crowd.next();
        crowd.end();
        told = (next, crowd.left);
    });
    told
}

/// all stories of up to `more` further moves; returns the most rows left over
fn all<K, P>(story: &mut Vec<Move>, more: usize, pages: Pages) -> usize
where
    K: for<'d> conn::Kind<'d, Protocol = P, Door = conn::Listen<'d, common::Gauge, 1>>,
    P: for<'d> io::Protocol<'d, Hold = (), Host = common::Host<Tales>>,
{
    let (next, mut left) = tell::<K, P>(story, pages);
    if more != 0 {
        for action in next {
            story.push(action);
            left = left.max(all::<K, P>(story, more - 1, pages));
            story.pop();
        }
    }
    left
}

/// every form of a row, each on a thread of its own
fn rows(more: usize) {
    use std::thread::scope;
    fn from<K, P>(more: usize, pages: Pages)
    where
        K: for<'d> conn::Kind<'d, Protocol = P, Door = conn::Listen<'d, common::Gauge, 1>>,
        P: for<'d> io::Protocol<'d, Hold = (), Host = common::Host<Tales>>,
    {
        let left = all::<K, P>(&mut Vec::new(), more, pages);
        assert_eq!(left, 2, "never two behind one");
    }
    scope(|all| {
        all.spawn(|| from::<Own<false, false>, _>(more, Pages::Own));
        all.spawn(|| from::<Own<false, true>, _>(more, Pages::Own));
        all.spawn(|| from::<Own<true, false>, _>(more, Pages::Own));
        all.spawn(|| from::<Own<true, true>, _>(more, Pages::Own));
        for pages in [None, Some(2)].map(Pages::Lent) {
            all.spawn(move || from::<Pool<false>, _>(more, pages));
            all.spawn(move || from::<Pool<true>, _>(more, pages));
        }
    });
}

#[test]
fn short() {
    rows(5);
}

#[test]
#[ignore = "longer stories: --release -- --include-ignored"]
fn long() {
    rows(7);
}
