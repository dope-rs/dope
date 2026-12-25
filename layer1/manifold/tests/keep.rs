use dope::{timer, wake};
use dope_manifold::{chore, keep};
use std::{cell, marker, ops};

/// gives a test the work of a chore in each turn
struct Lend<W, F>(F, marker::PhantomData<fn(W)>);

impl<'d, W, F> chore::Chore<'d> for Lend<W, F>
where
    W: keep::Keep<'d, ()>,
    F: FnMut(&mut W, wake::Wake<'d>) -> ops::ControlFlow<(), timer::Due>,
{
    type Host = ();
    type Work = W;
    type Out = ();

    fn turn(
        &mut self,
        work: &mut W,
        (): &mut (),
        _: timer::Tick,
        wake: wake::Wake<'d>,
    ) -> ops::ControlFlow<(), timer::Due> {
        (self.0)(work, wake)
    }
}

/// runs `turns` turns; a break restarts the chore with a blank work
fn turn<'d, W: keep::Keep<'d, ()>>(
    bell: &'d dope::wake::Bell,
    turns: usize,
    test: impl FnMut(&mut W, wake::Wake<'d>) -> ops::ControlFlow<(), timer::Due>,
) {
    use dope_manifold::chore::{Chores, Front as _};
    let mut chores = Chores::new(Lend(test, marker::PhantomData), &mut ());
    for _ in 0..turns {
        use dope::wake::At;
        let _ = chores.run(dope_test::Clock::tick(0), &mut (), bell, At::FIRST);
    }
}

type Rows<const N: u32> = keep::Table<keep::Plain<()>, N>;

/// opens all rows and rings number `rung`, counted across tables
fn open<const N: u32>(rows: &mut Rows<N>, count: &mut u32, rung: u32, wake: wake::Wake<'_>) {
    for _ in 0..N {
        let row = rows.open(&mut (), timer::Due::NONE).expect("row");
        if *count == rung {
            row.wake(wake).wake();
        }
        *count += 1;
    }
    assert!(rows.open(&mut (), timer::Due::NONE).is_none());
}

#[test]
fn bells() {
    type Work = (keep::Plain<u8>, (Rows<2>, [Rows<3>; 2]));
    for rung in 0..8 {
        let bell = dope::wake::Bell::new().expect("bell");
        let (mut turns, mut seen) = (0, Vec::new());
        turn::<Work>(&bell, 3, |(plain, (two, [a, b])), wake| {
            let mut count = 0;
            turns += 1;
            wake.wake();
            match turns {
                1 => {
                    plain.0 = 7;
                    open(two, &mut count, rung, wake);
                    open(a, &mut count, rung, wake);
                    open(b, &mut count, rung, wake);
                }
                2 => {
                    while let Some(row) = two.ready() {
                        seen.push(row.row());
                    }
                    for (rows, first) in [(a, 2), (b, 5)] {
                        while let Some(row) = rows.ready() {
                            seen.push(first + row.row());
                        }
                    }
                    assert_eq!(plain.0, 7);
                    return ops::ControlFlow::Break(());
                }
                _ => {
                    assert_eq!(plain.0, 0, "a work begins blank");
                    assert!(two.first().is_none() && a.first().is_none() && b.first().is_none());
                }
            }
            ops::ControlFlow::Continue(timer::Due::NONE)
        });
        assert_eq!((turns, seen), (3, vec![rung]));
    }
}

/// counts its drops
#[derive(Default)]
struct Count<'a>(Option<&'a cell::Cell<u32>>);

impl Drop for Count<'_> {
    fn drop(&mut self) {
        if let Some(drops) = self.0 {
            drops.set(drops.get() + 1);
        }
    }
}

#[test]
fn still() {
    use dope_manifold::keep::Still;
    let bell = dope::wake::Bell::new().expect("bell");
    let drops = cell::Cell::new(0);
    let (mut turns, mut place) = (0, None);
    turn::<Still<Count>>(&bell, 100, |still, _| {
        use std::ptr::from_ref;
        assert_eq!(drops.get(), turns);
        let at = from_ref(&*still.pin()).addr();
        assert_eq!(*place.get_or_insert(at), at);
        still.pin().0 = Some(&drops);
        turns += 1;
        ops::ControlFlow::Break(())
    });
    assert_eq!((turns, drops.get()), (100, 100));
}

/// a table with all `N` rows open
fn dues<const N: u32>(test: impl FnOnce(&mut Rows<N>)) {
    let bell = dope::wake::Bell::new().expect("bell");
    let mut test = Some(test);
    turn::<Rows<N>>(&bell, 1, |rows, _| {
        for row in 0..N {
            assert_eq!(
                rows.open(&mut (), timer::Due::NONE).map(|row| row.row()),
                Some(row)
            );
        }
        test.take().expect("one turn")(rows);
        ops::ControlFlow::Break(())
    });
}

fn late<const N: u32>(rows: &mut Rows<N>, ms: u64) -> Option<u32> {
    rows.late(dope_test::Clock::tick(ms)).map(|row| row.row())
}

fn rest<const N: u32>(rows: &Rows<N>, ms: u64) -> u64 {
    rows.due().rest(dope_test::Clock::tick(ms)).get()
}

fn set<const N: u32>(rows: &mut Rows<N>, row: u32, due: timer::Due) {
    rows.at(row).expect("open").set(due);
}

#[test]
fn order() {
    dues::<5>(|rows| {
        for (row, ms) in [(0, 30), (1, 10), (3, 20), (4, 10)] {
            set(
                rows,
                row,
                dope_test::Clock::tick(0).after(timer::Span::ms(ms)),
            );
        }
        assert_eq!(rest(rows, 0), 11);
        assert_eq!(late(rows, 11), Some(1));
        assert_eq!(late(rows, 11), Some(4));
        assert_eq!(late(rows, 11), None);
        assert_eq!(rest(rows, 11), 10);
    });
}

#[test]
fn moved() {
    dues::<1>(|rows| {
        set(
            rows,
            0,
            dope_test::Clock::tick(0).after(timer::Span::ms(10)),
        );
        set(
            rows,
            0,
            dope_test::Clock::tick(5).after(timer::Span::ms(100)),
        );
        assert_eq!(late(rows, 11), None);
        assert_eq!(rest(rows, 11), 95);
    });
}

#[test]
fn again() {
    dues::<1>(|rows| {
        let past = dope_test::Clock::tick(0).after(timer::Span::ZERO);
        set(rows, 0, past);
        assert_eq!(late(rows, 1), Some(0));
        set(rows, 0, past);
        assert_eq!(late(rows, 1), None);
        assert_eq!(late(rows, 1), Some(0));
    });
}

#[test]
fn cut() {
    dues::<3>(|rows| {
        for row in 0..3 {
            set(
                rows,
                row,
                dope_test::Clock::tick(0).after(timer::Span::ZERO),
            );
        }
        assert_eq!(late(rows, 1), Some(0));
        assert_eq!(rest(rows, 1), 0);
        assert_eq!([1, 2, 0].map(|_| late(rows, 2)), [Some(1), Some(2), None]);
    });
}

#[test]
fn idle() {
    dues::<3>(|rows| assert_eq!(rows.due(), timer::Due::NONE));
}

#[test]
fn free() {
    use dope_test::Dice;
    let mut dice = Dice(123_456_789);
    for run in 0..1000 {
        dues::<40>(|rows| {
            let mut ms = if run % 2 == 0 { 0 } else { (1 << 32) - 12 };
            let mut list = [u64::MAX; 40];
            for _ in 0..200 {
                let at = dice.roll(list.len());
                match dice.roll(4) {
                    0 => {
                        ms += dice.roll(16) as u64;
                        while let Some(row) = late(rows, ms) {
                            assert!(list[row as usize] <= ms);
                            list[row as usize] = u64::MAX;
                        }
                        assert!(list.iter().all(|&time| time > ms));
                    }
                    1 => {
                        list[at] = u64::MAX;
                        set(rows, at as u32, timer::Due::NONE);
                    }
                    _ => {
                        let delay = dice.roll(64) as u64;
                        list[at] = ms + delay + 1;
                        set(
                            rows,
                            at as u32,
                            dope_test::Clock::tick(ms).after(timer::Span::ms(delay)),
                        );
                    }
                }
                let wake = ms.saturating_add(rest(rows, ms));
                assert!(list.iter().all(|&time| wake <= time));
            }
        });
    }
}
