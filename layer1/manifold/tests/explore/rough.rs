//! all scripts over each kind of row that borrows its windows, in parts that can run beside each other
use crate::{table, walks};
use std::ops;

fn all(way: (u32, bool), scripts: ops::Range<usize>) {
    table::all(scripts.flat_map(|index| {
        use crate::search::ROUGH;
        [
            walks::walk::<false, false, false, false>(way, index, ROUGH),
            walks::walk::<false, false, false, true>(way, index, ROUGH),
            walks::walk::<false, true, false, false>(way, index, ROUGH),
            walks::walk::<false, true, false, true>(way, index, ROUGH),
            walks::walk::<false, true, true, true>(way, index, ROUGH),
            walks::walk::<true, false, false, false>(way, index, ROUGH),
            walks::walk::<true, false, false, true>(way, index, ROUGH),
            walks::walk::<true, true, true, true>(way, index, ROUGH),
        ]
    }));
}

/// one window
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn one_low() {
    all((1, false), 0..3);
}

/// one window
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn one_mid() {
    all((1, false), 3..6);
}

/// one window
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn one_high() {
    all((1, false), 6..9);
}

/// two windows
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn two_low() {
    all((2, false), 0..3);
}

/// two windows
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn two_mid() {
    all((2, false), 3..6);
}

/// two windows
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn two_high() {
    all((2, false), 6..9);
}

/// one window, and receives that stay
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn ones_low() {
    all((1, true), 0..3);
}

/// one window, and receives that stay
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn ones_mid() {
    all((1, true), 3..6);
}

/// one window, and receives that stay
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn ones_high() {
    all((1, true), 6..9);
}

/// two windows, and receives that stay
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn twos_low() {
    all((2, true), 0..3);
}

/// two windows, and receives that stay
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn twos_mid() {
    all((2, true), 3..6);
}

/// two windows, and receives that stay
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn twos_high() {
    all((2, true), 6..9);
}

/// one error, one due or one word from elsewhere at a time
fn scarce(way: (u32, bool)) {
    use crate::search::{Budget, CALM};
    let budgets = [
        Budget { late: 1, ..CALM },
        Budget { push: 1, ..CALM },
        Budget { error: 1, ..CALM },
    ];
    table::all(budgets.into_iter().flat_map(|budget| {
        [
            walks::walk::<false, false, false, false>(way, 10, budget),
            walks::walk::<true, true, true, true>(way, 10, budget),
            walks::walk::<false, true, false, false>(way, 10, budget),
        ]
    }));
}

/// one window
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn scarce_one() {
    scarce((1, false));
}

/// two windows
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn scarce_two() {
    scarce((2, false));
}

/// one window, and receives that stay
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn scarce_ones() {
    scarce((1, true));
}

/// two windows, and receives that stay
#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn scarce_twos() {
    scarce((2, true));
}
