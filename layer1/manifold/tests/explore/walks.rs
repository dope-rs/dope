use crate::{search, table};
use std::sync::atomic;

/// a walk over rows that borrow their windows, with one row less than clients, or as many
fn walk<const D: bool, const B: bool, const F: bool, const S: bool>(
    (windows, stays): (u32, bool),
    index: usize,
    budget: search::Budget,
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
        14 => vec![&b"a1"[..], b"e2", b"e3"],
        15 => vec![&b"e1e2"[..], b"e3e4", b"e5"],
        16 => vec![&b"e1e2e3"[..], b"e4e5e6", b"e7"],
        FULL => vec![&b"l1"[..], b"l2", b"l3"],
        _ => SCRIPTS[index].map(str::as_bytes).to_vec(),
    };
    let expected = scripts
        .iter()
        .enumerate()
        .map(|(i, s)| expect(i + 1, s, F))
        .collect();
    run::<D, B, F, S>(&Game::Lent(Case {
        windows,
        is_full: index == FULL,
        stays,
        scripts,
        expected,
        budget,
    }))
}

/// three clients on three rows
const FULL: usize = 17;

/// the windows, and whether a receive stays for more than one landing
const WAYS: [(u32, bool); 4] = [(1, false), (2, false), (1, true), (2, true)];

#[test]
fn calm() {
    table::all(WAYS.map(|way| walk::<false, true, false, true>(way, 9, search::CALM)));
    let two = [(2, false), (2, true)];
    table::all(two.map(|way| walk::<true, true, true, true>(way, 9, search::CALM)));
}

/// rows with a limit of their own: input arrives, they wait for the next pass, and none times out
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn owed() {
    let budget = search::Budget {
        late: 1,
        ..search::CALM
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
    table::all(ways.map(|way| walk::<true, true, false, false>(way, 13, search::CALM)));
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
    table::all(SMALL.map(|way| walk::<false, false, false, false>(way, 15, search::CALM)));
    let [writes, ..] = most();
    assert_ne!(writes, 0, "nobody left over");
}

/// the same with more input, and with more output than fits
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn shares() {
    table::all(SMALL.map(|way| walk::<false, false, false, false>(way, 16, search::CALM)));
    table::all(SMALL.map(|way| walk::<true, true, false, false>(way, 13, search::CALM)));
    let [_, reads, _] = most();
    assert_ne!(reads, 0, "nobody left over");
}

/// three rows at once, over one window or two, and over the share of a pass: all go on by age
#[test]
fn crowd() {
    let ways = [(1, false), (1, true), (2, true), (8, false), (8, true)];
    table::all(ways.map(|way| walk::<false, false, false, false>(way, FULL, search::CALM)));
    let [writes, _, dry] = most();
    assert_eq!([writes, dry], [2, 2], "never two behind one");
}

/// two inputs at once and one window: the row that found none gets the next
#[test]
fn next() {
    table::all(WAYS.map(|way| walk::<false, false, false, false>(way, 12, search::CALM)));
}

/// memory runs short at any moment: rows are cut, and all others go on
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn memory() {
    let budget = search::Budget {
        short: 1,
        ..search::CALM
    };
    let line = walk::<false, false, false, false>((1, false), 14, budget);
    table::all([line]);
}

#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn scarce() {
    let budgets = [
        search::Budget {
            late: 1,
            ..search::CALM
        },
        search::Budget {
            push: 1,
            ..search::CALM
        },
        search::Budget {
            error: 1,
            ..search::CALM
        },
    ];
    let cases = WAYS
        .iter()
        .flat_map(|&way| budgets.map(|budget| (way, 10, budget)));
    table::all(cases.flat_map(|(way, index, budget)| {
        [
            walk::<false, false, false, false>(way, index, budget),
            walk::<true, true, true, true>(way, index, budget),
            walk::<false, true, false, false>(way, index, budget),
        ]
    }));
}

/// all scripts over each kind of row
fn rough(way: (u32, bool)) {
    table::all((0..9).flat_map(|index| {
        use crate::search::ROUGH;
        [
            walk::<false, false, false, false>(way, index, ROUGH),
            walk::<false, false, false, true>(way, index, ROUGH),
            walk::<false, true, false, false>(way, index, ROUGH),
            walk::<false, true, false, true>(way, index, ROUGH),
            walk::<false, true, true, true>(way, index, ROUGH),
            walk::<true, false, false, false>(way, index, ROUGH),
            walk::<true, false, false, true>(way, index, ROUGH),
            walk::<true, true, true, true>(way, index, ROUGH),
        ]
    }));
}

#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn one() {
    rough((1, false));
}

#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn two() {
    rough((2, false));
}

#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn stays() {
    rough((1, true));
    rough((2, true));
}
