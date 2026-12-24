use crate::{conn::seat, lent, search, tale};

mod side;

const fn two(action: lent::Move) -> search::Event {
    search::Event::Lent(2, action)
}

/// two rows that borrow `windows`, one connection for each script
fn borrows(windows: u32, stays: bool, scripts: &[&'static [u8]]) -> search::Game {
    use crate::{
        lent::Case,
        search::{CALM, WIDE, expect},
    };
    let expected = scripts.iter().enumerate();
    search::Game::Lent(Case {
        windows,
        cut: WIDE,
        is_full: false,
        is_whole: false,
        stays,
        scripts: scripts.to_vec(),
        expected: expected
            .map(|(at, script)| expect(at + 1, script, false))
            .collect(),
        budget: CALM,
    })
}

/// compares each step of a path with its text; `picks` are choices of the network, the rest succeeds
fn same<const D: bool>(
    game: &search::Game,
    steps: &[search::Event],
    picks: &[search::Event],
    told: &str,
) {
    let path = tale::fill::<D, false, false, false>(game, steps, picks);
    is(&tale::tell::<D, false, false, false>(game, &path), told);
}

fn is(lines: &[String], told: &str) {
    let lines = lines.join("\n");
    assert_eq!(lines, told.trim_end(), "\n{lines}\n");
}

/// input behind an answer of the same pass is kept until the answer is sent
#[test]
fn keeps() {
    let game = borrows(2, true, &[b"e1e2", b"e3"]);
    let steps = [
        two(lent::Move::Come),
        search::Event::Hold,
        two(lent::Move::Bytes(2)),
        two(lent::Move::Bytes(1)),
    ];
    same::<true>(&game, &steps, &[], include_str!("keeps.txt"));
}

/// input for a page that waits is kept with its time, and the page is not polled
#[test]
fn asleep() {
    let game = borrows(2, false, &[b"e1a2e3", b"e4"]);
    let steps = [
        two(lent::Move::Come),
        two(lent::Move::Bytes(4)),
        two(lent::Move::Bytes(1)),
        search::Event::Answer,
    ];
    same::<false>(&game, &steps, &[], include_str!("asleep.txt"));
}

/// a short send keeps its limit
#[test]
fn short() {
    let game = borrows(2, false, &[b"e1", b"e4"]);
    let steps = [
        two(lent::Move::Come),
        two(lent::Move::Bytes(2)),
        search::Event::Empty,
        two(lent::Move::Sent(1)),
    ];
    let picks = [two(lent::Move::Take(0))];
    same::<false>(&game, &steps, &picks, include_str!("short.txt"));
}

/// a row that used up its share goes on once its answer is sent
#[test]
fn spent() {
    let game = borrows(2, false, &[b"e1s2", b"e4"]);
    let steps = [
        two(lent::Move::Come),
        two(lent::Move::Bytes(4)),
        two(lent::Move::Sent(2)),
    ];
    let picks = [two(lent::Move::Take(0))];
    same::<false>(&game, &steps, &picks, include_str!("spent.txt"));
}

/// one window: the row that found none gets it in this pass, the other in the next
#[test]
fn line() {
    let game = borrows(1, false, &[b"e1", b"e2", b"e3"]);
    let steps = [
        two(lent::Move::Come),
        search::Event::Lent(3, lent::Move::Come),
        search::Event::Hold,
        two(lent::Move::Bytes(1)),
        search::Event::Lent(3, lent::Move::Dry),
    ];
    same::<false>(&game, &steps, &[], include_str!("line.txt"));
}

/// input that a row leaves behind does not reach its next connection
#[test]
fn clean() {
    let game = borrows(2, false, &[b"e1x2e3", b"e4"]);
    let steps = [
        two(lent::Move::Come),
        two(lent::Move::Bytes(3)),
        two(lent::Move::Bytes(3)),
        two(lent::Move::Come),
        two(lent::Move::Bytes(2)),
    ];
    same::<false>(&game, &steps, &[], include_str!("clean.txt"));
}

/// a dialled connection receives into the rest of its page while its send is pending
#[test]
fn listen() {
    let first = &[side::Act::Put(3), side::Act::Read];
    let steps = [side::Step::Bytes(1, &[side::Act::Read])];
    is(&side::tell(first, &steps), include_str!("listen.txt"));
}

/// a turn that used up its share receives and wakes itself
#[test]
fn share() {
    let first = &[side::Act::Put(3), side::Act::Read];
    let steps = [side::Step::Bytes(
        1,
        &[side::Act::Take(1), side::Act::Spend],
    )];
    is(&side::tell(first, &steps), include_str!("share.txt"));
}

/// nothing is received into a page that is lent to a reader
#[test]
fn loan() {
    let first = &[side::Act::Put(3), side::Act::Read];
    let steps = [side::Step::Bytes(1, &[side::Act::Show, side::Act::Wait])];
    is(&side::tell(first, &steps), include_str!("loan.txt"));
}

/// a short send keeps its limit
#[test]
fn less() {
    let first = &[side::Act::Put(3), side::Act::Read];
    let steps = [side::Step::Later, side::Step::Sent(1)];
    is(&side::tell(first, &steps), include_str!("less.txt"));
}

/// each page of a load has a limit of its own
#[test]
fn part() {
    let first = &[side::Act::Put(2), side::Act::Carry(6), side::Act::Read];
    let steps = [side::Step::Later, side::Step::Sent(6)];
    is(&side::tell(first, &steps), include_str!("part.txt"));
}

/// the rest of a short head is sent, and the page is lent again
#[test]
fn retry() {
    let first = &[side::Act::Put(2), side::Act::Carry(6), side::Act::Read];
    let steps = [
        side::Step::Bytes(1, &[side::Act::Show, side::Act::Wait]),
        side::Step::Sent(1),
    ];
    is(&side::tell(first, &steps), include_str!("retry.txt"));
}

/// a page sent in pieces: only a whole piece starts a new limit
#[test]
fn pairs() {
    const PUT: [&[side::Act]; 5] = [
        &[side::Act::Read],
        &[side::Act::Put(1), side::Act::Read],
        &[side::Act::Put(2), side::Act::Read],
        &[side::Act::Put(3), side::Act::Read],
        &[side::Act::Put(4), side::Act::Read],
    ];
    let mut count = 0;
    for end in 2..=4 {
        for front in 1..=end {
            for sent in 1..=front.min(end - 1) {
                let steps = [
                    side::Step::Bytes(1, PUT[end - front]),
                    side::Step::Later,
                    side::Step::Sent(sent),
                ];
                let lines = side::tell(PUT[front], &steps);
                let due = if sent == front { 1_300_000 } else { 1_299_999 };
                let last = lines.last().expect("a row");
                assert!(
                    last.ends_with(&format!("due {due}")),
                    "{front} {end} {sent}: {last}"
                );
                let left = format!("send 1:{}, go", end - sent);
                assert!(lines.contains(&left), "{front} {end} {sent}: {lines:?}");
                count += usize::from(sent < front);
            }
        }
    }
    assert_eq!(count, 10);
}

/// input arrives while a page waits, more often than there are windows: each window is returned
#[test]
fn home() {
    const ROUNDS: usize = 32;
    let script: &[u8] = Box::leak(b"a1".repeat(ROUNDS + 2).into_boxed_slice());
    let game = borrows(4, false, &[script, b"e4"]);
    let mut steps = vec![two(lent::Move::Come), two(lent::Move::Bytes(4))];
    for _ in 0..ROUNDS {
        steps.extend([two(lent::Move::Bytes(2)), search::Event::Answer]);
    }
    let path = tale::fill::<false, false, false, false>(&game, &steps, &[]);
    let lines = tale::tell::<false, false, false, false>(&game, &path);
    let early = lines
        .iter()
        .filter(|line| line.contains("waits true kept 4"));
    assert_eq!(early.count(), ROUNDS);
}

/// the line for windows: first the rows that found none in this pass, never ahead of earlier ones
#[test]
fn queue() {
    let mut line = seat::Line::new(3);
    line.had(0, false);
    line.dry(1);
    assert_eq!(all(&mut line, [3, 0]), [1, 0]);
    line.had(0, false);
    line.pass();
    line.dry(1);
    assert_eq!(all(&mut line, [3, 0]), [0, 1]);
    line.pass();
    line.had(0, false);
    line.had(1, false);
    line.dry(2);
    assert_eq!(all(&mut line, [3, 0]), [2, 1, 0]);
}

/// rows over the share of a pass step aside, and are the first of the next
#[test]
fn aside() {
    let mut line = seat::Line::new(5);
    for (row, is_full) in [(0, true), (1, true), (2, false), (3, true)] {
        line.had(row, is_full);
    }
    assert_eq!(all(&mut line, [2, 1]), [0, 2]);
    line.pass();
    line.had(4, false);
    assert_eq!(all(&mut line, [2, 1]), [1, 4]);
    assert_eq!(line.over, [3]);
    assert_eq!(all(&mut line, [2, 1]), [3]);
    assert_eq!(line.count, 0);
}

/// the rows of one pass
fn all(line: &mut seat::Line, mut left: [usize; 2]) -> Vec<u32> {
    use std::iter::from_fn;
    from_fn(|| line.next(&mut left)).collect()
}
