#[path = "../../src/lib.rs"]
pub mod manifold;
pub use manifold::*;

mod house;
mod lent;
mod many;
mod orders;
mod reply;
mod rough;
mod rows;
mod search;
mod table;
mod tale;
mod view;
mod walk;
mod walks;
mod witness;

const SCRIPTS: [[&str; 2]; 10] = [
    ["e1a2", "a3"],
    ["f1a2", "a3"],
    ["q1a2", "a3"],
    ["s1e2", "a3"],
    ["g1xyza2", "a3"],
    ["j1e3", "a4"],
    ["w1e2", "a3"],
    ["c1e2", "a3"],
    ["e1x2", "a3"],
    ["e1w2e3f4a5g6xyzj7e9", "a1"],
];

/// one short walk of each kind of row
#[test]
fn quick() {
    use crate::search::own;
    table::all([
        own::<false, false, false, false>(7),
        own::<false, false, false, false>(9),
        own::<false, false, false, true>(7),
        own::<true, false, false, false>(7),
        own::<true, true, true, true>(9),
    ]);
}

#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn half() {
    table::all((0..9).map(search::own::<false, false, false, false>));
}

#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn shut() {
    table::all((0..9).map(search::own::<false, false, false, true>));
}

#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn beside() {
    table::all((0..9).map(search::own::<false, true, false, false>));
}

#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn drain() {
    table::all((0..9).map(search::own::<false, true, false, true>));
}

#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn first() {
    table::all((0..9).map(search::own::<false, true, true, true>));
}

#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn duplex() {
    table::all((0..9).map(search::own::<true, false, false, false>));
}

#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn finish() {
    table::all((0..9).map(search::own::<true, false, false, true>));
}

#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn greet() {
    table::all((0..9).map(search::own::<true, true, true, true>));
}
