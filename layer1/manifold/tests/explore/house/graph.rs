//! all states of the house, each way between them, and how long the guest waits at the most
use crate::house;
use std::collections;

/// how a state was reached first
#[derive(Clone, Copy)]
struct Way {
    from: u32,
    by: u8,
}

/// what a search has found
pub(crate) struct Found {
    pub(crate) states: usize,
    pub(crate) ways: usize,
    /// most answers held at once, and most seats of the pool
    pub(crate) most: [u32; 2],
    /// the longest that the guest has to wait, in ticks; `Err`: a circle on which he waits
    pub(crate) waits: Result<u16, Vec<house::Move>>,
}

/// told by one play behind a state
type Next = (u8, house::Told);

struct Graph {
    game: house::Game,
    known: collections::HashMap<u128, u32>,
    from: Vec<Way>,
    next: Vec<house::Moves>,
    waits: Vec<bool>,
    /// the ways out of state `n` are `ways[starts[n]..starts[n + 1]]`: twice the state it leads to, and one for a pass
    starts: Vec<usize>,
    ways: Vec<u32>,
    most: [u32; 2],
}

impl Graph {
    fn path(&self, mut at: u32) -> Vec<house::Move> {
        let mut path = Vec::new();
        while at != 0 {
            let Way { from, by } = self.from[at as usize];
            path.push(house::Move::ALL[usize::from(by)]);
            at = from;
        }
        path.reverse();
        path
    }

    fn moves(next: house::Moves) -> impl Iterator<Item = u8> {
        (0..house::Move::ALL.len() as u8).filter(move |bit| next >> bit & 1 != 0)
    }

    /// plays every move behind a way
    fn after(
        &self,
        store: &mut crate::search::Store,
        next: house::Moves,
        mut path: Vec<house::Move>,
    ) -> Vec<Next> {
        let plays = Self::moves(next).map(|by| {
            path.push(house::Move::ALL[usize::from(by)]);
            let told = house::play(store, self.game, &path);
            path.pop();
            (by, told)
        });
        plays.collect()
    }

    /// a second way into a known state has to go on as the first
    fn agree(&self, seconds: &[(u32, Way)]) {
        let parted = all(self.game, seconds.len(), |store, at| {
            let (state, way) = seconds[at];
            let mut other = self.path(way.from);
            other.push(house::Move::ALL[usize::from(way.by)]);
            let next = self.next[state as usize];
            let ways = [self.path(state), other];
            let [one, two] = ways.clone().map(|path| self.after(&mut *store, next, path));
            let keys = |all: &[Next]| all.iter().map(|(by, told)| (*by, told.key)).collect();
            let [one, two]: [Vec<_>; 2] = [keys(&one), keys(&two)];
            let by = one.iter().zip(&two).find(|(one, two)| one != two);
            by.map(|((by, _), _)| (house::Move::ALL[usize::from(*by)], ways))
        });
        let parted: Vec<_> = parted.into_iter().flatten().collect();
        let shown = parted
            .iter()
            .min_by_key(|(_, [one, two])| one.len() + two.len());
        if let Some((by, ways)) = shown {
            for mut way in ways.clone() {
                use crate::house::tell;
                way.push(*by);
                tell(self.game, &way);
            }
        }
        assert!(
            shown.is_none(),
            "one key, two futures, {} of {}: {shown:?}",
            parted.len(),
            seconds.len()
        );
    }

    fn add(&mut self, way: Way, told: house::Told) -> u32 {
        let new = self.from.len() as u32;
        let at = *self.known.entry(told.key).or_insert(new);
        if at == new {
            self.from.push(way);
            self.next.push(told.next);
            self.waits.push(told.waits);
            for (most, held) in self.most.iter_mut().zip(told.held) {
                *most = held.max(*most);
            }
        }
        at
    }

    fn out(&self, at: u32) -> &[u32] {
        let at = at as usize;
        &self.ways[self.starts[at]..self.starts[at + 1]]
    }

    /// the longest way on which the guest waits, in passes; `Err`: a state on a circle
    fn longest(&self) -> Result<u16, u32> {
        /// how far a state has been looked at
        #[derive(Clone, Copy, PartialEq)]
        enum Seen {
            New,
            /// on the way that is walked now
            Open,
            Done,
        }
        let count = self.starts.len() - 1;
        let (mut depth, mut seen) = (vec![0u16; count], vec![Seen::New; count]);
        for root in 0..count as u32 {
            if seen[root as usize] != Seen::New || !self.waits[root as usize] {
                continue;
            }
            let mut stack = vec![(root, 0)];
            seen[root as usize] = Seen::Open;
            while let Some((node, step)) = stack.last_mut() {
                let at = *node as usize;
                let Some(way) = self.out(*node).get(*step) else {
                    seen[at] = Seen::Done;
                    stack.pop();
                    continue;
                };
                let (to, pass) = ((way >> 1) as usize, (way & 1) as u16);
                // behind a state whose ways are not played nothing is known
                let behind = if to >= count || !self.waits[to] {
                    0
                } else {
                    match seen[to] {
                        Seen::New => {
                            seen[to] = Seen::Open;
                            stack.push((to as u32, 0));
                            continue;
                        }
                        Seen::Open => return Err(to as u32),
                        Seen::Done => depth[to],
                    }
                };
                depth[at] = depth[at].max(behind + pass);
                *step += 1;
            }
        }
        Ok(depth.into_iter().max().unwrap_or_default())
    }
}

/// `work` for each of `count` pieces, on all threads, in their order
pub(super) fn all<T: Send>(
    game: house::Game,
    count: usize,
    work: impl Fn(&mut crate::search::Store, usize) -> T + Sync,
) -> Vec<T> {
    use std::{
        sync::atomic::AtomicUsize,
        thread::{available_parallelism, scope},
    };
    const SHARE: usize = 64;
    let taken = AtomicUsize::new(0);
    let hand = || {
        let mut store = house::store(game);
        let mut told = Vec::new();
        loop {
            use std::sync::atomic::Ordering;
            let first = taken.fetch_add(SHARE, Ordering::Relaxed);
            if first >= count {
                return told;
            }
            let share = first..count.min(first + SHARE);
            told.extend(share.map(|at| (at, work(&mut store, at))));
        }
    };
    let hands = available_parallelism().expect("threads").get();
    let mut all: Vec<_> = scope(|scope| {
        let hands: Vec<_> = (0..hands).map(|_| scope.spawn(hand)).collect();
        let told = hands.into_iter().flat_map(|hand| match hand.join() {
            Ok(told) => told,
            Err(error) => {
                use std::panic::resume_unwind;
                resume_unwind(error)
            }
        });
        told.collect()
    });
    all.sort_unstable_by_key(|(at, _)| *at);
    all.into_iter().map(|(_, told)| told).collect()
}

/// all states, or the first `most` of them
pub(crate) fn search(game: house::Game, most: usize) -> Found {
    let mut graph = Graph {
        game,
        known: collections::HashMap::new(),
        from: Vec::new(),
        next: Vec::new(),
        waits: Vec::new(),
        starts: vec![0],
        ways: Vec::new(),
        most: [0; 2],
    };
    let begin = house::play(&mut house::store(game), game, &[]);
    graph.add(Way { from: 0, by: 0 }, begin);
    let (mut done, mut layer) = (0, 0);
    while done < graph.from.len() && done < most {
        // a part of a layer at a time, or its answers would lie there all at once
        const PART: usize = 1 << 16;
        let end = graph.from.len();
        if layer == done {
            println!("{end} states, {} ways", graph.ways.len());
            layer = end;
        }
        let end = end.min(done + PART).min(layer);
        let part = all(game, end - done, |store, at| {
            let at = done + at;
            graph.after(store, graph.next[at], graph.path(at as u32))
        });
        let mut seconds = Vec::new();
        for (from, next) in (done as u32..).zip(part) {
            for (by, told) in next {
                let way = Way { from, by };
                let new = graph.from.len() as u32;
                let to = graph.add(way, told);
                // all while there are few states, then fewer and fewer
                let one_in = 1 + graph.from.len() / 1_000;
                if to != new && (told.key as usize ^ from as usize).is_multiple_of(one_in) {
                    seconds.push((to, way));
                }
                let is_pass = house::Move::ALL[usize::from(by)] == house::Move::Pass;
                graph.ways.push(to << 1 | u32::from(is_pass));
            }
            graph.starts.push(graph.ways.len());
        }
        graph.agree(&seconds);
        done = end;
    }
    let waits = graph.longest().map_err(|at| graph.path(at));
    Found {
        states: graph.from.len(),
        ways: graph.ways.len(),
        most: graph.most,
        waits,
    }
}
