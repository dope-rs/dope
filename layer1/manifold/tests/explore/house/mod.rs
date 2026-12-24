//! the smallest house: three rows, seats for fewer, a guest who takes his answers, and peers who do as they like
use crate::{conn, search};
use dope::{limit, timer};
use std::panic;

mod chance;
pub(super) mod graph;
pub(super) mod hunt;
mod key;
mod law;
mod less;
mod run;
mod talk;

/// the most rows of a house
const ROWS: usize = 5;
/// windows that lie with the kernel at the most
const WINDOWS: usize = 2;
/// an answer fills a page
const SIZE: usize = 4;
/// half of the time in which an answer has to be taken while somebody stands
const TICK: timer::Span = timer::Span::ms(500);

/// what happens between two passes; the guest has row 0
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Move {
    /// a tick goes by, and the worker does what it can
    Pass,
    /// the guest sends a question, or its first half
    Asks,
    Begins,
    /// there is something to say to a row
    Rings(u8),
    /// a peer sends half a question, or a whole one
    Half(u8),
    Whole(u8),
    /// it takes all that the kernel holds for it, or all but a byte
    Takes(u8),
    Sips(u8),
    /// it sends nothing more
    Ends(u8),
}

/// a tick, a question whole and in half, a bell, and six things that each peer can do or hear
const KINDS: usize = 4 + 6 * (ROWS - 1);

impl Move {
    pub(super) const ALL: [Self; KINDS] = {
        let mut all = [Self::Pass; KINDS];
        (all[1], all[2], all[3]) = (Self::Asks, Self::Begins, Self::Rings(0));
        let mut row = 1;
        while row < ROWS {
            let at = 4 + 6 * (row - 1);
            let peer = row as u8;
            all[at] = Self::Rings(peer);
            all[at + 1] = Self::Half(peer);
            all[at + 2] = Self::Whole(peer);
            all[at + 3] = Self::Takes(peer);
            all[at + 4] = Self::Sips(peer);
            all[at + 5] = Self::Ends(peer);
            row += 1;
        }
        all
    };

    /// whose it is
    const fn row(self) -> usize {
        match self {
            Self::Pass | Self::Asks | Self::Begins => 0,
            Self::Rings(row)
            | Self::Half(row)
            | Self::Whole(row)
            | Self::Takes(row)
            | Self::Sips(row)
            | Self::Ends(row) => row as usize,
        }
    }

    /// the row that sends something
    const fn comes(self) -> Option<u8> {
        match self {
            Self::Asks | Self::Begins => Some(0),
            Self::Half(row) | Self::Whole(row) | Self::Ends(row) => Some(row),
            _ => None,
        }
    }
}

/// a bit for each of `Move::ALL`
type Moves = u32;

/// a rule that is broken as long as the house stands: a law has to fall
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Broken {
    Nothing,
    /// the kernel says too early that a peer has taken all
    Lies,
    /// who has come last to stand has his turn first
    Last,
    /// whose peer takes a byte has all his time again
    Patient,
}

/// what a row says beside its answers
#[derive(Clone, Copy, Debug)]
pub(super) struct Words {
    /// a greeting
    pub(super) first: bool,
    /// a word after a long silence
    pub(super) dues: bool,
    /// one answer a turn, and the next in another
    pub(super) spends: bool,
}

/// what peers may do beside asking, taking all, and nothing
#[derive(Clone, Copy, Debug)]
pub(super) struct Peers {
    /// half a question
    pub(super) halves: bool,
    /// a part of an answer
    pub(super) sips: bool,
    /// the end of their side
    pub(super) ends: bool,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Game {
    pub(super) rows: usize,
    pub(super) seats: u32,
    /// whether the pool can give a seat beside
    pub(super) gives: bool,
    /// whether a receive stays for more than one landing
    pub(super) stays: bool,
    pub(super) peers: Peers,
    pub(super) words: Words,
    /// whether the worker is awake a little late, so that there are few ages
    pub(super) late: bool,
    pub(super) broken: Broken,
}

impl Game {
    /// three rows and two seats
    pub(super) const SMALL: Self = Self {
        rows: 3,
        seats: 2,
        gives: false,
        stays: false,
        peers: Peers {
            halves: true,
            sips: false,
            ends: false,
        },
        words: Words {
            first: false,
            dues: false,
            spends: false,
        },
        late: true,
        broken: Broken::Nothing,
    };

    /// ticks that the guest waits at the most: three for each round of seats before him, and the one in which he asks
    pub(super) fn bound(self) -> usize {
        let seats = self.seats as usize;
        // one seat lies with the window
        3 * (self.rows - 1).div_ceil(seats.max(2) - 1) + 1
    }

    fn house(self) -> limit::House {
        const ROW: u32 = 10;
        const SEAT: u32 = 1_000;
        let rows = self.rows as u32;
        let most = u64::from(ROW * rows);
        limit::House {
            rows,
            seats: self.seats,
            size: most + u64::from(self.seats * SEAT),
            most,
            row: ROW,
            seat: SEAT,
        }
    }

    /// the pool lends the rest of an answer, and a seat if it can give one
    fn purse(self) -> conn::Purse {
        use crate::search::{Cut, housed};
        // a quarter of what it may give stays for what has to be
        let pool = if self.gives { 3_000 } else { 200 };
        let cut = Cut {
            pool,
            ..search::WIDE
        };
        housed(cut, self.house())
    }
}

/// a state as the search sees it
#[derive(Clone, Copy, Debug)]
struct Told {
    key: u128,
    next: Moves,
    /// whether the guest waits for something of ours
    waits: bool,
    /// answers that the kernel holds, or that wait for room there, and seats that the pool has given
    held: [u32; 2],
    /// the longest that the guest has waited in a life by chance
    passes: usize,
}

fn store(game: Game) -> search::Store {
    use dope::queue::Wave;
    let wave = Wave::size(SIZE) as u32;
    let windows = WINDOWS as u32;
    let sizes = [
        [(windows, 8), (2 * windows, wave)],
        [(1, 4), (1, 4)],
        [(1, 4), (1, 4)],
    ];
    let (rooms, bell, _) = search::rooms(sizes, search::WIDE);
    (rooms, bell, game.purse())
}

/// one long life by chance, of `passes` ticks; one that falls is told as short as it can be
pub(super) fn live(game: Game, seed: u64, passes: usize) -> usize {
    use crate::house::chance::Chance;
    use std::cell::RefCell;
    let walked = RefCell::default();
    let story = run::Story {
        chance: Some(Chance::new(seed, passes)),
        walked: Some(&walked),
        ..run::Story::of(game)
    };
    match panic::catch_unwind(panic::AssertUnwindSafe(|| begin(&mut store(game), story))) {
        Ok(told) => told.passes,
        Err(error) => {
            let path = less::less(game, walked.take());
            let _ = panic::catch_unwind(|| tell(game, &path));
            panic::resume_unwind(error)
        }
    }
}

fn begin(store: &mut search::Store, story: run::Story<'_>) -> Told {
    if story.game.words.first {
        mount::<true>(store, story)
    } else {
        mount::<false>(store, story)
    }
}

fn mount<const F: bool>(store: &mut search::Store, story: run::Story<'_>) -> Told {
    use crate::house::run::Run;
    use dope::queue::Ring;
    use dope_sys::ring::{Depth, Plan};
    use dope_test::play::Engine;
    use std::{num::NonZeroU32, rc::Rc};
    let plan = Plan {
        entries: Depth::fixed::<32>(),
        returns: Depth::fixed::<64>(),
        files: NonZeroU32::new(2 + ROWS as u32).expect("slots"),
    };
    let (game, is_loud) = (story.game, story.is_loud);
    let run = Run::<F>::new(story);
    if is_loud {
        eprintln!("{game:?} {:?}", run.story.path);
        run.net.watch();
    }
    let told = Ring::<Engine>::mount(&plan, &mut *store, run).expect("mount");
    let old = Rc::downgrade(&store.2.0);
    store.2 = game.purse();
    assert!(old.upgrade().is_none(), "a loan outlives its worker");
    told
}

/// plays a path from the start; a loud one tells each pass
fn replay(store: &mut search::Store, game: Game, path: &[Move], is_loud: bool) -> Told {
    let story = run::Story {
        path,
        is_loud,
        ..run::Story::of(game)
    };
    begin(store, story)
}

/// plays one path aloud
pub(super) fn tell(game: Game, path: &[Move]) {
    let told = replay(&mut store(game), game, path, true);
    eprintln!("{told:?}");
}

/// a path that falls is told
fn play(store: &mut search::Store, game: Game, path: &[Move]) -> Told {
    match panic::catch_unwind(panic::AssertUnwindSafe(|| replay(store, game, path, false))) {
        Ok(told) => told,
        Err(error) => {
            // the one that fell has let its house already
            store.2 = game.purse();
            let _ =
                panic::catch_unwind(panic::AssertUnwindSafe(|| replay(store, game, path, true)));
            panic::resume_unwind(error)
        }
    }
}
