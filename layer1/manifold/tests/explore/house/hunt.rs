//! peers who do the same again and again while the guest waits: whoever could keep him out for ever would do it so
use crate::{
    house::{self, run},
    search,
};
use std::fmt;

/// ticks before he asks
const WARM: usize = 4;

/// what he wants, and what the peers do in one tick after the other
#[derive(Clone)]
pub(crate) struct Hunt {
    wish: house::Move,
    peers: Vec<Vec<house::Move>>,
    /// so many ticks at the most
    most: usize,
}

impl Hunt {
    /// one kind of peers for each number
    fn new(seed: u64, most: usize) -> Self {
        use dope_test::Dice;
        // neighbours are far apart
        let mut dice = Dice((seed + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let tick = |_| {
            use crate::house::KINDS;
            let all = (0..KINDS).map(|_| house::Move::ALL[1 + dice.roll(KINDS - 1)]);
            all.filter(|action| action.row() != 0).collect()
        };
        let peers = (0..1 + seed as usize % 3).map(tick).collect();
        let wish = [
            house::Move::Asks,
            house::Move::Begins,
            house::Move::Rings(0),
        ][seed as usize / 3 % 3];
        Self { wish, peers, most }
    }

    /// the most ticks that he waits, over `ways` kinds of peers, and the fewest moves that make him wait so long
    pub(crate) fn worst(game: house::Game, ways: usize, most: usize) -> (usize, Self) {
        use crate::house::graph::all;
        let waits = all(game, ways, |store, at| {
            Self::new(at as u64, most).waits(store, game)
        });
        let all = (0..).zip(waits).max_by_key(|(_, waits)| *waits);
        let (at, waits) = all.expect("a way");
        let mut hunt = Self::new(at, most);
        let mut store = house::store(game);
        for tick in 0..hunt.peers.len() {
            for at in (0..hunt.peers[tick].len()).rev() {
                let mut less = hunt.clone();
                less.peers[tick].remove(at);
                if less.waits(&mut store, game) >= waits {
                    hunt = less;
                }
            }
        }
        (waits, hunt)
    }

    fn waits(&self, store: &mut search::Store, game: house::Game) -> usize {
        use crate::house::{begin, run::Story};
        let story = Story {
            hunt: Some(self.clone()),
            ..Story::of(game)
        };
        begin(store, story).passes
    }

    /// returns for how many ticks he waits
    pub(super) fn live<const F: bool>(
        &self,
        run: &mut run::Run<'_, F>,
        work: &mut run::Work<'_, '_, F>,
    ) -> usize {
        for tick in 0..WARM + self.most {
            if tick == WARM {
                run.act(self.wish, work);
            }
            for &action in &self.peers[tick % self.peers.len()] {
                if run.can_be(action, work) {
                    run.act(action, work);
                }
            }
            run.act(house::Move::Pass, work);
            if tick >= WARM && !run.has_wish(work) {
                return tick - WARM;
            }
        }
        self.most
    }
}

impl fmt::Display for Hunt {
    fn fmt(&self, to: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { wish, peers, .. } = self;
        write!(to, "{wish:?} in tick {WARM}, and again and again {peers:?}")
    }
}
