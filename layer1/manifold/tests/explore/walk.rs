//! all states of a game, found by playing paths from its start
use crate::{search, tale};
use std::collections;

/// how a state was reached: the state before it, and the events since
struct Way {
    from: u32,
    step: Vec<search::Event>,
}

struct State {
    way: Way,
    /// a digest of what can happen next, without ages
    future: u64,
}

/// one way to a state, whose next events are still to be played
struct Ahead {
    at: u32,
    /// a second way to it, which must continue as the first did
    second: Option<Way>,
    next: Vec<search::Event>,
}

/// the outcome of all next events of a state
struct Found {
    effects: u64,
    future: u64,
    ways: Vec<(u128, Way, Vec<search::Event>)>,
}

struct Walk<'a, const D: bool, const B: bool, const F: bool, const S: bool> {
    game: &'a search::Game,
    known: collections::HashMap<u128, u32>,
    states: Vec<State>,
}

impl<const D: bool, const B: bool, const F: bool, const S: bool> Walk<'_, D, B, F, S> {
    /// a second way to a known state is followed: all while there are few states, then fewer and fewer
    fn is_followed(&self, key: u128, from: u32) -> bool {
        let one_in = 1 + self.states.len() / 1_000;
        (key as u32 ^ from).is_multiple_of(one_in as u32)
    }

    fn path(&self, way: &Way) -> Vec<search::Event> {
        let (mut steps, mut way) = (Vec::new(), way);
        while !way.step.is_empty() {
            steps.push(&way.step[..]);
            way = &self.states[way.from as usize].way;
        }
        steps.reverse();
        steps.concat()
    }

    /// plays each next event with each choice of the network
    fn leave(
        &self,
        (store, own): &mut (search::Store, collections::HashSet<u128>),
        ahead: &Ahead,
    ) -> (Found, Vec<String>) {
        let way = ahead.second.as_ref();
        let way = way.unwrap_or(&self.states[ahead.at as usize].way);
        let path = self.path(way);
        let (mut effects, mut future) = (tale::Sum::NEW, Vec::new());
        let mut ways = Vec::new();
        let mut open: Vec<_> = ahead.next.iter().rev().map(|&event| vec![event]).collect();
        while let Some(step) = open.pop() {
            use crate::{search::Told, tale::plain};
            let path = [&path[..], &step].concat();
            let Told { key, next, lines } =
                search::play::<D, B, F, S>(store, self.game, &path, false);
            if next.first().is_some_and(search::Event::is_choice) {
                open.extend(
                    next.into_iter()
                        .map(|choice| [&step[..], &[choice]].concat()),
                );
                continue;
            }
            let then = format!("{next:?}");
            lines.iter().for_each(|line| effects.line(line));
            effects.line(&then);
            future.push(format!("{step:?}"));
            future.extend(lines.iter().map(|line| plain(line)));
            future.extend([then, format!("{key:032x}")]);
            let known = self.known.get(&key);
            if step == [search::Event::Empty] && ahead.next.contains(&search::Event::Hold) {
                assert_eq!(known, Some(&ahead.at), "empty pass changed {path:?}");
            }
            if known.is_none() && own.insert(key) {
                search::play::<D, B, F, S>(store, self.game, &path, true);
            }
            if known.is_none() || self.is_followed(key, ahead.at) {
                let from = ahead.at;
                ways.push((key, Way { from, step }, next));
            }
        }
        if ahead.second.is_some() {
            ways.clear();
        }
        let mut sum = tale::Sum::NEW;
        future.iter().for_each(|line| sum.line(line));
        let found = Found {
            effects: effects.0,
            future: sum.0,
            ways,
        };
        (found, future)
    }

    /// where a second way to a state differs from the first
    fn part(&self, second: &Ahead) -> String {
        let first = Ahead {
            at: second.at,
            second: None,
            next: second.next.clone(),
        };
        let mut hand = (search::store(self.game), collections::HashSet::new());
        let [one, two] = [&first, second].map(|ahead| self.leave(&mut hand, ahead).1);
        let mut same = one.iter().zip(&two).take_while(|(one, two)| one == two);
        let at = same.by_ref().count();
        let from = one[..at].iter().rposition(|line| line.starts_with('['));
        let way = second.second.as_ref().expect("a second way");
        let ways = [&self.states[second.at as usize].way, way].map(|way| self.path(way));
        let tell = |(path, future): (Vec<search::Event>, Vec<String>)| {
            let end = future.len().min(at + 1);
            let tail = future[from.unwrap_or(0)..end].join("\n    ");
            let told = tale::tell::<D, B, F, S>(self.game, &path).join("\n  ");
            format!("{path:?}\n  {told}\n    {tail}\n")
        };
        let [one_way, two_way] = ways;
        tell((one_way, one)) + &tell((two_way, two))
    }

    /// plays the next events of `front` on all threads, with results in its order
    fn layer(&self, front: &[Ahead]) -> Vec<Found> {
        use std::{
            sync::atomic::AtomicUsize,
            thread::{available_parallelism, scope},
        };
        let hands = available_parallelism().expect("threads").get();
        // small shares, so that no thread waits long for another
        let size = front.len().div_ceil(hands * 32);
        let shares: Vec<_> = front.chunks(size).collect();
        let taken = AtomicUsize::new(0);
        let mut all: Vec<_> = scope(|scope| {
            let mut threads = Vec::new();
            for _ in 0..hands.min(shares.len()) {
                threads.push(scope.spawn(|| {
                    let mut hand = (search::store(self.game), collections::HashSet::new());
                    let mut founds = Vec::new();
                    loop {
                        use std::sync::atomic::Ordering;
                        let at = taken.fetch_add(1, Ordering::Relaxed);
                        let Some(share) = shares.get(at) else {
                            return founds;
                        };
                        let share = share.iter().map(|ahead| self.leave(&mut hand, ahead).0);
                        founds.push((at, share.collect::<Vec<_>>()));
                    }
                }));
            }
            let founds = threads.into_iter().flat_map(|thread| match thread.join() {
                Ok(founds) => founds,
                Err(error) => {
                    use std::panic::resume_unwind;
                    resume_unwind(error)
                }
            });
            founds.collect()
        });
        all.sort_unstable_by_key(|(at, _)| *at);
        all.into_iter().flat_map(|(_, founds)| founds).collect()
    }

    /// walks all states: a digest of their effects, the count of second ways, and of those that differ
    fn all(&mut self) -> (u64, [usize; 2]) {
        let mut store = search::store(self.game);
        let start = search::play::<D, B, F, S>(&mut store, self.game, &[], false);
        search::play::<D, B, F, S>(&mut store, self.game, &[], true);
        let way = Way {
            from: 0,
            step: Vec::new(),
        };
        self.known.insert(start.key, 0);
        self.states.push(State { way, future: 0 });
        let mut front = vec![Ahead {
            at: 0,
            second: None,
            next: start.next,
        }];
        let (mut effects, mut seconds, mut parted) = (tale::Sum::NEW, 0, 0);
        while !front.is_empty() {
            let founds = self.layer(&front);
            let (first, second): (Vec<_>, Vec<_>) = front
                .iter()
                .zip(founds)
                .partition(|(ahead, _)| ahead.second.is_none());
            let mut ways = Vec::new();
            for (ahead, found) in first {
                self.states[ahead.at as usize].future = found.future;
                effects.add(&found.effects.to_le_bytes());
                ways.extend(found.ways);
            }
            seconds += second.len();
            for (ahead, found) in second {
                let is_same = self.states[ahead.at as usize].future == found.future;
                if !is_same && parted == 0 {
                    println!("one key, two futures:\n{}", self.part(ahead));
                }
                parted += usize::from(!is_same);
            }
            front = Vec::new();
            for (key, way, next) in ways {
                let at = self.states.len() as u32;
                let known = self.known.get(&key).copied();
                if known.is_none() {
                    self.known.insert(key, at);
                    self.states.push(State { way, future: 0 });
                    front.push(Ahead {
                        at,
                        second: None,
                        next,
                    });
                } else if let Some(at) = known
                    && self.is_followed(key, way.from)
                {
                    let second = Some(way);
                    front.push(Ahead { at, second, next });
                }
            }
        }
        (effects.0, [seconds, parted])
    }
}

/// walks all states of a game; returns its line if the table does not have it
pub(super) fn run<const D: bool, const B: bool, const F: bool, const S: bool>(
    game: &search::Game,
) -> Option<String> {
    use crate::table::moved;
    use std::{
        sync::{Mutex, PoisonError},
        time::Instant,
    };
    static TURN: Mutex<()> = Mutex::new(());
    let _turn = TURN.lock().unwrap_or_else(PoisonError::into_inner);
    let started = Instant::now();
    let mut walk = Walk::<D, B, F, S> {
        game,
        known: collections::HashMap::new(),
        states: Vec::new(),
    };
    let (effects, [seconds, parted]) = walk.all();
    let kind: String = [(D, 'd'), (B, 'b'), (F, 'f'), (S, 's')]
        .map(|(is, letter)| if is { letter } else { '-' })
        .into_iter()
        .collect();
    let line = format!("{game} {kind} {} {effects:016x}", walk.states.len());
    println!(
        "{line}\n  {seconds} second ways, {parted} part, {:?}",
        started.elapsed()
    );
    moved(line)
}
