use crate::{askers, dial, far, pools, tag, world};
use dope_test::play;
use o3::proof::outcome;
use std::collections;

const ROWS: u32 = 3;
const DEPTH: usize = 2;

type World<'r, 'd> = world::World<'r, 'd, pools::Lean>;

/// queries from here on keep their lane
const KEEPS: u8 = 100;

/// answers every question of a lane, and returns them
fn serve(t: &mut World<'_, '_>, row: u32) -> Vec<u8> {
    let (mut asked, mut words) = (Vec::new(), Vec::new());
    for (number, query) in tag::orders(&t.got(row)) {
        words.push(far::done(number, b"", query));
        asked.push(query);
    }
    if !words.is_empty() {
        t.say(row, &words);
        t.lab.calm();
    }
    asked
}

/// a slow lane gets no question until it has answered
#[test]
fn late() {
    world::run::<pools::Lean>(1, ROWS, |t| {
        t.aim(0, &[1]);
        t.ask(0, 0);
        t.lab.calm();
        assert_eq!(dial::come(t, 0), "0:0\n");
        t.say(0, &[far::hello(), far::late()]);
        t.lab.calm();
        assert_eq!(dial::calls(t), [], "nobody waits");
        t.ask(1, 1);
        t.lab.calm();
        assert_eq!(t.got(0), "");
        assert_eq!(dial::calls(t), [(1, 1)]);
        assert_eq!(dial::come(t, 1), "0:1\n");
        t.say(1, &[far::done(0, b"", 1)]);
        t.say(0, &[far::done(0, b"", 0), far::hello()]);
        t.lab.calm();
        for (who, query) in [(2, 2), (3, 3), (4, 4)] {
            t.ask(who, query);
        }
        t.lab.calm();
        assert_eq!(dial::calls(t), [], "both are free again");
        assert_eq!((serve(t, 0).len(), serve(t, 1).len()), (2, 1));
    });
}

/// a lane is dialled when more questions wait than the others can take
#[test]
fn deep() {
    world::run::<pools::Lean>(1, ROWS, |t| {
        t.aim(0, &[1]);
        t.ask(0, 0);
        t.lab.calm();
        dial::come(t, 0);
        t.ask(1, 1);
        t.lab.calm();
        assert_eq!(t.got(0), "1:1\n");
        for (who, count) in [(2, 0), (3, 0), (4, 1), (5, 1)] {
            t.ask(who, who as u8);
            t.lab.calm();
            assert_eq!(dial::calls(t).len(), count, "{who}");
        }
    });
}

/// the lane used last goes first, so the others can rest
#[test]
fn last() {
    world::run::<pools::Lean>(1, ROWS, |t| {
        t.aim(0, &[1]);
        t.ask(
            0,
            askers::Ask {
                keep: Some(7),
                ..askers::Ask::from(0)
            },
        );
        t.lab.calm();
        t.up(0);
        assert_eq!(serve(t, 0), [0]);
        t.read(0, Ok(0), b"");
        t.ask(1, 1);
        t.lab.calm();
        t.up(1);
        assert_eq!(serve(t, 1), [1]);
        t.read(1, Ok(1), b"");
        t.tell(0, askers::Act::Quit);
        t.lab.calm();
        for _ in 0..20 {
            t.ask(0, 2);
            t.ask(1, 3);
            t.lab.calm();
            assert_eq!(serve(t, 0), [2, 3]);
            assert_eq!(t.got(1), "", "it has not been used for longer");
            t.read(0, Ok(2), b"");
            t.read(1, Ok(3), b"");
        }
        for who in 0..3 {
            t.ask(who, who as u8);
        }
        t.lab.calm();
        assert_eq!(dial::calls(t), []);
        assert_eq!((serve(t, 0), serve(t, 1)), (vec![0, 1], vec![2]));
    });
}

/// the model of a row
#[derive(Clone, Default)]
struct Row {
    /// its port, 0 without a connection
    port: u16,
    /// its connect is in flight
    is_out: bool,
    /// it is slow
    is_late: bool,
    /// a frame is on its way
    is_told: bool,
    /// how many askers keep it
    keeps: usize,
    resets: usize,
    /// its orders, with their numbers
    runs: Vec<(u8, u8)>,
}

/// the model of a group and its lanes
#[derive(Default)]
struct Seen {
    port: u16,
    rows: [Row; ROWS as usize],
    /// askers that have not left
    asks: collections::VecDeque<u8>,
    /// questions that are not sent yet
    waits: collections::BTreeSet<u8>,
    count: u8,
    /// an event the worker has not seen
    is_fresh: bool,
}

impl Row {
    /// whether it takes questions from everybody
    fn is_free(&self, port: u16) -> bool {
        self.port == port && self.keeps == 0 && !self.is_late
    }

    /// whether its peer can send
    fn is_heard(&self) -> bool {
        self.port != 0 && !self.is_out && !self.is_told
    }
}

impl Seen {
    /// a group with one peer and no lane
    fn new(t: &mut World<'_, '_>) -> Self {
        let mut seen = Self {
            port: 1,
            ..Self::default()
        };
        for (row, line) in seen.rows.iter_mut().zip(&t.lab.work.host.lines) {
            row.resets = line.book.resets.len();
        }
        t.aim(0, &[1]);
        seen
    }

    fn ask(&mut self, t: &mut World<'_, '_>, base: u8) -> Result<(), outcome::Dry> {
        let query = base + self.count;
        let keep = (base == KEEPS).then_some(7);
        t.ask(
            u32::from(self.count),
            askers::Ask {
                keep,
                ..askers::Ask::from(query)
            },
        );
        self.count += 1;
        self.asks.push_back(query);
        self.waits.insert(query);
        Ok(())
    }

    /// runs until idle and greets new lanes: never a lane too few or too many
    fn rest(&mut self, t: &mut World<'_, '_>) -> Result<(), outcome::Dry> {
        if !self.is_fresh {
            return Err(outcome::Dry);
        }
        let was = self.rows.each_ref().map(|row| (row.is_out, row.port));
        t.lab.calm();
        for at in 0..ROWS {
            let is_out = self.rows[at as usize].is_out;
            self.look(t, at);
            if is_out && self.rows[at as usize].is_heard() {
                t.say(at, &[far::hello()]);
            }
        }
        t.lab.calm();
        for at in 0..ROWS {
            self.look(t, at);
        }
        let free = self.rows.iter().filter(|row| row.is_free(self.port));
        let (free, waits) = (free.count(), self.waits.len());
        let is_full = self.rows.iter().all(|row| row.port != 0);
        assert!(is_full || waits <= free * DEPTH, "{waits} wait for {free}");
        let is = self.rows.each_ref().map(|row| (row.is_out, row.port));
        let is_new = is.iter().zip(was).any(|(is, was)| is.0 && *is != was);
        assert!(!is_new || waits > (free - 1) * DEPTH, "{waits} have {free}");
        self.is_fresh = false;
        Ok(())
    }

    /// updates the model of a row
    fn look(&mut self, t: &mut World<'_, '_>, at: u32) {
        let text = t.got(at);
        let row = &mut self.rows[at as usize];
        row.is_told = false;
        for order in tag::orders(&text) {
            assert!(self.waits.remove(&order.1), "nobody asked {order:?}");
            row.keeps += usize::from(order.1 >= KEEPS);
            row.runs.push(order);
        }
        let book = &t.lab.work.host.lines[at as usize].book;
        row.keeps -= book.resets.len() - row.resets;
        row.resets = book.resets.len();
        let is_up = book.peers.len() > book.ends.len();
        let call = t.peer(at).peek(play::What::Connect);
        row.is_out = call.is_some();
        row.port = match call.and_then(|call| call.peer) {
            Some(peer) => peer.port(),
            None if is_up => book.peers[book.peers.len() - 1].port(),
            None => 0,
        };
        if !is_up {
            *row = Row {
                port: row.port,
                is_out: row.is_out,
                resets: row.resets,
                ..Row::default()
            };
        }
    }

    /// answers every order and ends slowness
    fn serve(&mut self, t: &World<'_, '_>) -> Result<(), outcome::Dry> {
        let mut said = Err(outcome::Dry);
        for (at, row) in (0..).zip(&mut self.rows) {
            if !row.is_heard() || row.runs.is_empty() && !row.is_late {
                continue;
            }
            let runs = row.runs.drain(..);
            let mut words: Vec<_> = runs.map(|run| far::done(run.0, b"", run.1)).collect();
            words.push(far::hello());
            t.say(at, &words);
            (row.is_late, row.is_told) = (false, true);
            said = Ok(());
        }
        said
    }

    /// one asker leaves
    fn leave(&mut self, t: &mut World<'_, '_>, at: usize) -> Result<(), outcome::Dry> {
        let query = self.asks.remove(at).ok_or(outcome::Dry)?;
        self.waits.remove(&query);
        t.tell(u32::from(query % KEEPS), askers::Act::Quit);
        Ok(())
    }

    /// a lane breaks
    fn lose(&mut self, t: &World<'_, '_>) -> Result<(), outcome::Dry> {
        use libc::ECONNRESET;
        let at = self.rows.iter().position(Row::is_heard);
        let at = at.ok_or(outcome::Dry)?;
        let peer = t.peer(at as u32);
        peer.fail(play::What::Recv, ECONNRESET);
        self.rows[at].is_told = true;
        Ok(())
    }

    /// completes every connect
    fn come(&mut self, t: &World<'_, '_>) -> Result<(), outcome::Dry> {
        let mut came = Err(outcome::Dry);
        for (at, row) in (0..).zip(&mut self.rows) {
            if row.is_out && !row.is_told {
                t.peer(at).done(play::What::Connect);
                row.is_told = true;
                came = Ok(());
            }
        }
        came
    }

    /// sets a new peer
    fn aim(&mut self, t: &mut World<'_, '_>) -> Result<(), outcome::Dry> {
        if self.rows.iter().all(|row| row.port != self.port) {
            return Err(outcome::Dry);
        }
        self.port += 1;
        t.aim(0, &[self.port]);
        Ok(())
    }

    /// a free lane becomes slow
    fn late(&mut self, t: &World<'_, '_>) -> Result<(), outcome::Dry> {
        let mut rows = self.rows.iter();
        let at = rows.position(|row| row.is_heard() && row.is_free(self.port));
        let at = at.ok_or(outcome::Dry)?;
        t.say(at as u32, &[far::late()]);
        (self.rows[at].is_late, self.rows[at].is_told) = (true, true);
        Ok(())
    }

    /// one of nine steps, `Dry` if it would change nothing
    fn step(&mut self, t: &mut World<'_, '_>, step: u8) -> Result<(), outcome::Dry> {
        match step {
            0 => self.ask(t, 0),
            1 => self.ask(t, KEEPS),
            2 => return self.rest(t),
            3 => self.serve(t),
            4 => self.leave(t, 0),
            5 => self.lose(t),
            6 => self.come(t),
            7 => self.aim(t),
            _ => self.late(t),
        }?;
        self.is_fresh = true;
        Ok(())
    }

    /// every waiting question is served once the keepers leave
    fn drain(&mut self, t: &mut World<'_, '_>) {
        for _ in 0..9 {
            let _ = self.rest(t);
            if self.waits.is_empty() {
                return;
            }
            self.is_fresh = self.come(t).is_ok() | self.serve(t).is_ok();
            let _ = self.rest(t);
            let done = self.asks.iter().position(|ask| !self.waits.contains(ask));
            self.is_fresh |= done.is_some_and(|at| self.leave(t, at).is_ok());
        }
        assert!(self.waits.is_empty(), "{:?} wait for ever", self.waits);
    }

    /// removes all askers, dials and lanes
    fn clear(self, t: &mut World<'_, '_>) {
        for query in self.asks {
            t.tell(u32::from(query % KEEPS), askers::Act::Quit);
        }
        t.aim(0, &[]);
        t.lab.calm();
        for at in 0..ROWS {
            t.got(at);
            if t.peer(at).is_flying(play::What::Recv) {
                use crate::dial::reset;
                reset(t, at);
            }
        }
        assert_eq!(dial::calls(t), []);
    }
}

/// walks all paths of `STEPS` steps that begin with `first`, resting after each step if calm
fn walk<const STEPS: usize>(first: u8, is_calm: bool) -> u32 {
    let mut count = 0;
    world::run::<pools::Lean>(1, ROWS, |t| {
        let mut path = [0; STEPS];
        path[0] = first;
        while path[0] == first {
            let mut seen = Seen::new(t);
            let mut last = 0;
            while seen.step(t, path[last]).is_ok() {
                if is_calm {
                    let _ = seen.rest(t);
                }
                if last == STEPS - 1 {
                    count += 1;
                    seen.drain(t);
                    break;
                }
                last += 1;
            }
            seen.clear(t);
            path[last + 1..].fill(0);
            while path[last] == 8 && last != 0 {
                path[last] = 0;
                last -= 1;
            }
            path[last] += 1;
        }
    });
    count
}

/// begins with a plain question
#[test]
fn paths() {
    assert_eq!(walk::<6>(0, true), 3803);
}

/// begins with a question that keeps its lane
#[test]
fn keeps() {
    assert_eq!(walk::<6>(1, true), 3936);
}

/// begins with a plain question, several steps in one pass
#[test]
fn rush() {
    assert_eq!(walk::<7>(0, false), 8132);
}

/// begins with a question that keeps its lane, several steps in one pass
#[test]
fn grab() {
    assert_eq!(walk::<7>(1, false), 8140);
}
