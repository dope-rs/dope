use crate::{house, table};
use std::sync::atomic;

/// a walk over rows that borrow their windows, with one row less than clients, or as many
pub(super) fn walk<const D: bool, const B: bool, const F: bool, const S: bool>(
    way: (u32, bool),
    index: usize,
    budget: crate::search::Budget,
) -> Option<String> {
    cut::<D, B, F, S>(way, index, budget, crate::search::WIDE)
}

/// the same, with a purse of its own
fn cut<const D: bool, const B: bool, const F: bool, const S: bool>(
    (windows, stays): (u32, bool),
    index: usize,
    budget: crate::search::Budget,
    cut: crate::search::Cut,
) -> Option<String> {
    use crate::{
        SCRIPTS,
        lent::Case,
        search::{Game, expect},
        walk::run,
    };
    let scripts = match index {
        10 => vec![&b"a1e2"[..], b"w3", b"e4"],
        11 => vec![&b"d1e2"[..], b"b3s4", b"e5"],
        12 => vec![&b"e1"[..], b"e2", b"e3"],
        13 => vec![&b"l1l2"[..], b"c1", b"e5"],
        15 => vec![&b"e1e2"[..], b"e3e4", b"e5"],
        16 => vec![&b"e1e2e3"[..], b"e4e5e6", b"e7"],
        FULL => vec![&b"l1"[..], b"l2", b"l3"],
        NEED => vec![&b"m1p2xyz"[..], b"p3xyz", b"m4"],
        _ => SCRIPTS[index].map(str::as_bytes).to_vec(),
    };
    let expected = scripts
        .iter()
        .enumerate()
        .map(|(i, s)| expect(i + 1, s, F))
        .collect();
    run::<D, B, F, S>(&Game::Lent(Case {
        windows,
        cut,
        is_full: index == FULL,
        is_whole: index >= FULL,
        stays,
        scripts,
        expected,
        budget,
    }))
}

/// three clients on three rows
const FULL: usize = 17;

/// bodies that are kept while they come, and large texts of pages
const NEED: usize = 18;

/// the windows, and whether a receive stays for more than one landing
const WAYS: [(u32, bool); 4] = [(1, false), (2, false), (1, true), (2, true)];

#[test]
fn calm() {
    table::all(WAYS.map(|way| walk::<false, true, false, true>(way, 9, crate::search::CALM)));
    let two = [(2, false), (2, true)];
    table::all(two.map(|way| walk::<true, true, true, true>(way, 9, crate::search::CALM)));
}

/// rows with a limit of their own: input arrives, they wait for the next pass, and none times out
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn owed() {
    let budget = crate::search::Budget {
        late: 1,
        ..crate::search::CALM
    };
    let ways = [(4, false), (4, true)];
    table::all(ways.map(|way| walk::<true, true, false, false>(way, 11, budget)));
    use crate::lent::OWED;
    assert!(
        OWED.load(atomic::Ordering::Relaxed),
        "no row had to wait for the next pass"
    );
}

/// one row has more output than fits and keeps receiving; the other answers and closes
#[test]
fn after() {
    let ways = [(4, false), (4, true)];
    table::all(ways.map(|way| walk::<true, true, false, false>(way, 13, crate::search::CALM)));
}

/// eight windows: a pass gives rows that continue one turn and one window
const SMALL: [(u32, bool); 2] = [(8, false), (8, true)];

/// see `MOST`
fn most() -> [usize; 3] {
    use crate::lent::line::MOST;
    MOST.each_ref()
        .map(|most| most.load(atomic::Ordering::Relaxed))
}

/// who is left over is the next
#[test]
fn share() {
    table::all(SMALL.map(|way| walk::<false, false, false, false>(way, 15, crate::search::CALM)));
    let [writes, ..] = most();
    assert_ne!(writes, 0, "nobody left over");
}

/// the same with more input, and with more output than fits
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn shares() {
    table::all(SMALL.map(|way| walk::<false, false, false, false>(way, 16, crate::search::CALM)));
    table::all(SMALL.map(|way| walk::<true, true, false, false>(way, 13, crate::search::CALM)));
    let [_, reads, _] = most();
    assert_ne!(reads, 0, "nobody left over");
}

/// three rows at once, over one window or two, and over the share of a pass: all go on by age
#[test]
fn crowd() {
    let ways = [(1, false), (1, true), (2, true), (8, false), (8, true)];
    table::all(ways.map(|way| walk::<false, false, false, false>(way, FULL, crate::search::CALM)));
    let [writes, _, dry] = most();
    assert_eq!([writes, dry], [2, 2], "never two behind one");
}

/// a stranger at the door while both rows are taken: who has had an answer and rests goes at once, the longest first
#[test]
fn door() {
    let budget = crate::search::Budget {
        knock: 1,
        ..crate::search::CALM
    };
    table::all(WAYS.map(|way| walk::<false, false, false, false>(way, 12, budget)));
}

/// a pool that two bodies do not fit into: one goes, a gift without room is refused at once, and all others go on
#[test]
fn memory() {
    // in the smaller one a body is too much alone, in the landing of an answer
    let lines = [16, 30].map(|pool| {
        let need = crate::search::Cut { pool, tails: 0 };
        WAYS.map(|way| cut::<false, false, false, false>(way, NEED, crate::search::CALM, need))
    });
    use crate::lent::need::OVER;
    let [over, gone] = OVER.each_ref();
    let [over, gone] = [over, gone].map(|most| most.load(atomic::Ordering::Relaxed));
    assert_ne!((over, gone), (0, 0), "no need");
    eprintln!("{over} beyond the pool at the most, {gone} went");
    table::all(lines.into_iter().flatten());
}

/// no close is paid for: a seat stays until its peer has taken all, or `SEND` is over
#[test]
fn tail() {
    let exact = crate::search::Cut {
        tails: 0,
        ..crate::search::WIDE
    };
    table::all(
        WAYS.map(|way| cut::<false, false, false, false>(way, 12, crate::search::CALM, exact)),
    );
}

/// two inputs at once and one window: the row that found none gets the next
#[test]
fn next() {
    table::all(WAYS.map(|way| walk::<false, false, false, false>(way, 12, crate::search::CALM)));
}

/// paths through a house on which something fell once
#[test]
fn stories() {
    use crate::house::Move;
    const TWO: [&[Move]; 4] = [
        &[
            Move::Asks,
            Move::Whole(1),
            Move::Rings(2),
            Move::Pass,
            Move::Ends(1),
            Move::Pass,
        ],
        &[
            Move::Rings(1),
            Move::Pass,
            Move::Whole(1),
            Move::Whole(2),
            Move::Begins,
            Move::Pass,
            Move::Half(2),
            Move::Half(1),
            Move::Pass,
        ],
        &[
            Move::Whole(2),
            Move::Begins,
            Move::Pass,
            Move::Rings(1),
            Move::Pass,
            Move::Rings(0),
            Move::Rings(2),
            Move::Whole(2),
            Move::Pass,
        ],
        &[
            Move::Whole(1),
            Move::Half(2),
            Move::Rings(0),
            Move::Pass,
            Move::Rings(1),
            Move::Rings(2),
            Move::Sips(1),
            Move::Pass,
            Move::Sips(2),
            Move::Half(1),
            Move::Whole(2),
            Move::Asks,
            Move::Pass,
        ],
    ];
    const FOUR: [&[Move]; 1] = [&[
        Move::Rings(1),
        Move::Whole(2),
        Move::Rings(3),
        Move::Whole(1),
        Move::Half(3),
        Move::Begins,
        Move::Pass,
        Move::Sips(2),
        Move::Pass,
        Move::Whole(2),
        Move::Rings(1),
        Move::Rings(2),
        Move::Takes(1),
        Move::Takes(2),
        Move::Pass,
        Move::Sips(1),
        Move::Half(3),
        Move::Takes(3),
        Move::Pass,
        Move::Rings(2),
        Move::Takes(1),
        Move::Rings(1),
        Move::Takes(2),
        Move::Pass,
        Move::Sips(2),
        Move::Whole(3),
        Move::Takes(1),
        Move::Takes(2),
        Move::Rings(2),
        Move::Rings(3),
        Move::Ends(1),
        Move::Pass,
        Move::Sips(2),
        Move::Rings(1),
        Move::Takes(2),
        Move::Whole(3),
        Move::Sips(3),
        Move::Rings(2),
        Move::Rings(3),
        Move::Pass,
        Move::Sips(1),
        Move::Rings(1),
        Move::Takes(1),
        Move::Takes(3),
        Move::Pass,
        Move::Rings(2),
        Move::Sips(2),
        Move::Sips(3),
        Move::Takes(2),
        Move::Takes(3),
        Move::Pass,
        Move::Rings(1),
        Move::Sips(1),
        Move::Rings(3),
        Move::Sips(3),
        Move::Takes(1),
        Move::Takes(3),
        Move::Pass,
        Move::Rings(3),
        Move::Sips(3),
        Move::Ends(2),
        Move::Takes(3),
        Move::Rings(2),
        Move::Takes(2),
        Move::Pass,
        Move::Rings(1),
        Move::Sips(2),
        Move::Rings(2),
        Move::Pass,
    ]];
    const THREE: [&[Move]; 1] = [&[
        Move::Rings(2),
        Move::Rings(0),
        Move::Whole(3),
        Move::Whole(2),
        Move::Half(1),
        Move::Rings(1),
        Move::Pass,
        Move::Sips(1),
        Move::Half(3),
        Move::Half(1),
        Move::Takes(3),
        Move::Takes(1),
        Move::Sips(2),
        Move::Rings(3),
        Move::Takes(2),
        Move::Rings(2),
        Move::Pass,
        Move::Sips(3),
        Move::Rings(3),
        Move::Rings(1),
        Move::Pass,
        Move::Sips(1),
        Move::Rings(0),
        Move::Half(3),
        Move::Rings(2),
        Move::Pass,
        Move::Half(1),
        Move::Rings(1),
        Move::Pass,
    ]];
    for stays in [false, true] {
        use crate::house::tell;
        let small = house::Game { stays, ..ALL };
        TWO.iter().for_each(|path| tell(small, path));
        let large = house::Game {
            rows: 4,
            seats: 3,
            late: false,
            ..small
        };
        THREE.iter().for_each(|path| tell(large, path));
        let narrow = house::Game { seats: 2, ..large };
        FOUR.iter().for_each(|path| tell(narrow, path));
    }
}

/// so many states of a house for every day
const SOME: usize = 300_000;

/// fewer seats than rows: what the kernel holds of ours is paid, and a guest who takes his answers is served in time
#[test]
fn seats() {
    houses([house::Game::SMALL], SOME);
}

/// the same, and peers who take a part of an answer, or end their side
#[test]
fn free() {
    houses([ALL], SOME);
}

/// rows that speak first, that have a due of their own, and that need a turn for each answer
#[test]
fn words() {
    houses(WORDS, SOME);
}

/// peers who ask, take all or nothing: all states
#[test]
fn plain() {
    houses([PLAIN], usize::MAX);
}

/// all states of it
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn whole() {
    houses([house::Game::SMALL], usize::MAX);
}

/// a seat for each row, as in a small house
#[test]
fn small() {
    let seats = house::Game::SMALL.rows as u32;
    let game = house::Game { seats, ..ALL };
    houses([game], SOME);
}

/// the nearest states of larger houses: one with two windows, and one that has a third seat of the pool
#[test]
fn wider() {
    let games = [(4, 3, false), (5, 4, false), (4, 2, true)];
    let games = games.map(|(rows, seats, gives)| house::Game {
        rows,
        seats,
        gives,
        ..ALL
    });
    houses(games, SOME);
}

/// the only seat lies with the window: who stands for a turn never has it, not even to go
#[test]
#[should_panic = "somebody never goes"]
fn single() {
    let game = house::Game::SMALL;
    houses([house::Game { seats: 1, ..game }], SOME);
}

/// a kernel that says too early that a peer has taken all is found out
#[test]
#[should_panic = "it has no seat"]
fn lies() {
    breaks(house::Broken::Lies);
}

/// if the last were the first, he who came first would never have his turn
#[test]
#[should_panic = "for ever"]
fn last() {
    breaks(house::Broken::Last);
}

/// peers who do the same again and again to keep him out
#[test]
fn hunted() {
    let sizes = [(3, 2), (4, 2), (4, 3), (5, 2)];
    hunts(sizes.map(|(rows, seats)| house::Game { rows, seats, ..ALL }));
}

/// if each byte gave a peer all his time again, he would wait longer than he may
#[test]
#[should_panic = "longer than he may"]
fn patient() {
    let broken = house::Broken::Patient;
    hunts([house::Game { broken, ..ALL }]);
}

fn hunts<const N: usize>(games: [house::Game; N]) {
    for game in games {
        for stays in [false, true] {
            use crate::house::hunt::Hunt;
            let game = house::Game {
                stays,
                late: false,
                ..game
            };
            let ((waits, hunt), bound) = (Hunt::worst(game, SOME, 60), game.bound());
            let (rows, seats) = (game.rows, game.seats);
            println!("{rows}/{seats} {stays}: waits {waits} of {bound}: {hunt}");
            assert!(
                waits <= bound,
                "he waits longer than he may: {waits} ticks of {bound}"
            );
        }
    }
}

/// larger houses by chance, and peers who change their mood
#[test]
fn lives() {
    by_chance(
        [(3, 2), (4, 2), (4, 3), (5, 2), (5, 3), (5, 4), (6, 2)],
        200,
        300,
    );
}

/// long lives
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn ages() {
    by_chance([(3, 2), (4, 2), (4, 3), (5, 4)], 20_000, 2_000);
}

/// and longer ones where many stand for one seat
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn crowds() {
    by_chance([(5, 2), (6, 2), (5, 3)], 40_000, 2_000);
}

const WORDS: [house::Game; 3] = {
    const fn says(first: bool, dues: bool, spends: bool) -> house::Game {
        use crate::house::Words;
        house::Game {
            words: Words {
                first,
                dues,
                spends,
            },
            ..ALL
        }
    }
    [
        says(true, false, false),
        says(false, true, true),
        says(true, true, true),
    ]
};

/// peers who do whatever a peer can do
const ALL: house::Game = house::Game {
    peers: house::Peers {
        halves: true,
        sips: true,
        ends: true,
    },
    ..house::Game::SMALL
};

const PLAIN: house::Game = house::Game {
    peers: house::Peers {
        halves: false,
        sips: false,
        ends: false,
    },
    ..house::Game::SMALL
};

fn breaks(broken: house::Broken) {
    houses([house::Game { broken, ..ALL }], SOME);
}

/// the first `most` states of each, with receives of both kinds
fn houses<const N: usize>(games: [house::Game; N], most: usize) {
    for game in games {
        for stays in [false, true] {
            use crate::house::graph;
            let game = house::Game { stays, ..game };
            let (found, bound) = (graph::search(game, most), game.bound());
            let [held, gifts] = found.most;
            println!(
                "{game:?}: {} states, {} ways, {held} answers held at the most, {gifts} gifts, waits {:?} of {bound}",
                found.states, found.ways, found.waits
            );
            assert_eq!(game.gives, gifts != 0, "the pool gives a seat, or none");
            match found.waits {
                Ok(waits) => assert!(
                    usize::from(waits) <= bound,
                    "the guest waits for {waits} ticks, {bound} ticks at the most"
                ),
                Err(path) => panic!("the guest waits for ever: {path:?}"),
            }
        }
    }
}

fn by_chance<const N: usize>(houses: [(usize, u32); N], lives: u64, passes: usize) {
    use std::thread::scope;
    const HANDS: u64 = 16;
    let kinds = [(false, false), (true, false), (false, true), (true, true)];
    let games = houses
        .into_iter()
        .flat_map(|sizes| kinds.map(|kind| (sizes, kind)));
    for ((rows, seats), (stays, gives)) in games {
        let game = house::Game {
            rows,
            seats,
            stays,
            gives,
            late: false,
            ..ALL
        };
        let longest = scope(|scope| {
            let hands = (0..HANDS).map(|hand| {
                scope.spawn(move || {
                    use crate::house::live;
                    let seeds = (0..lives).filter(|seed| seed % HANDS == hand);
                    let waits = seeds.map(|seed| live(game, 1 + seed * 7919, passes));
                    waits.max().unwrap_or_default()
                })
            });
            let hands: Vec<_> = hands.collect();
            let longest = hands.into_iter().map(|hand| hand.join().expect("a life"));
            longest.max().unwrap_or_default()
        });
        println!("{game:?}: waits {longest} of {}", game.bound());
    }
}
