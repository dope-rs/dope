use dope::timer;
use dope_manifold::conn;
use dope_test::alloc;

#[global_allocator]
static HEAP: alloc::Tracker = alloc::Tracker;

const READ: timer::Span = timer::Span::ms(10_000);

fn purse(pool: u64) -> conn::Purse {
    seeded(pool, 3)
}

fn seeded(pool: u64, seed: u8) -> conn::Purse {
    use dope::{limit::Purse, random::Seed};
    use dope_test::HOUSE;
    use std::num::NonZeroU32;
    let cut = Purse {
        house: HOUSE,
        line: NonZeroU32::MIN,
        tails: 1,
        windows: 1,
        pool,
        workers: NonZeroU32::MIN,
    };
    conn::Purse::new(cut, &Seed::from_bytes([seed; 16]))
}

/// everything again, by looking at all of it
struct Model {
    pool: u64,
    /// `true`: a gift; the row's guest at that time
    loans: Vec<(conn::Loan, usize, u32, bool)>,
    guests: Vec<u32>,
}

impl Model {
    fn sum(&self, is_in: impl Fn(&(conn::Loan, usize, u32, bool)) -> bool) -> u64 {
        let loans = self.loans.iter().filter(|loan| is_in(loan));
        loans.map(|(loan, ..)| u64::from(loan.size())).sum()
    }

    /// what the guest of a row holds, paid and given; `None`: all who are here
    fn held(&self, of: Option<usize>) -> [u64; 2] {
        [false, true].map(|gifts| {
            self.sum(|&(_, row, guest, is_gift)| {
                let is_here = self.guests[row] == guest;
                is_here && is_gift == gifts && of.is_none_or(|of| of == row)
            })
        })
    }

    /// which kind has to give back first
    fn need(&self) -> Option<[usize; 2]> {
        let ([paid, given], half) = (self.held(None), self.pool / 2);
        if given > half - half / 8 {
            return Some([1, 0]);
        }
        let order = if given > paid { [1, 0] } else { [0, 1] };
        (paid + given > self.pool - self.pool / 8).then_some(order)
    }

    fn is_free(&self, size: u64) -> bool {
        let given = self.sum(|&(.., is_gift)| is_gift);
        self.sum(|_| true) + size <= self.pool && given + size <= self.pool / 2
    }

    fn leave(&mut self, row: usize) {
        if self.held(Some(row)) != [0; 2] {
            self.guests[row] += 1;
        }
    }

    /// whom the purse may choose: who holds something of the kind that is needed
    fn next(&self) -> Vec<usize> {
        let kinds = self.need().into_iter().flatten();
        let mut kinds = kinds.map(|kind| {
            let rows = 0..self.guests.len();
            rows.filter(|&row| self.held(Some(row))[kind] != 0)
                .collect::<Vec<_>>()
        });
        kinds.find(|rows| !rows.is_empty()).unwrap_or_default()
    }
}

/// steps by lot beside the model
#[test]
fn model() {
    use dope_test::Dice;
    let mut dice = Dice(0x5eed);
    for _ in 0..60 {
        let rows = dice.pick(&[1, 2, 7, 40]);
        let pool = dice.pick(&[4_096, 65_536, 1 << 20]);
        let purse = purse(pool);
        let ranks = purse.ranks(rows as u32);
        let mut model = Model {
            pool,
            loans: Vec::new(),
            guests: vec![0; rows],
        };
        let mut ms = 0;
        for _ in 0..2_500 {
            ms += dice.pick(&[0, 0, 1, 40, 900]);
            let (row, now) = (dice.roll(rows), dope_test::Clock::tick(ms));
            let most = dice.pick(&[16, 700, 9_000]);
            let size = 1 + dice.roll(most) as u32;
            let guest = model.guests[row];
            match dice.roll(12) {
                0..3 => {
                    let loan = ranks.earn(row as u32, size, now);
                    model.loans.push((loan, row, guest, false));
                }
                3 | 4 => {
                    let can = model.is_free(size.into());
                    assert_eq!(ranks.is_free(size), can);
                    match ranks.lend(row as u32, size, now) {
                        Some(loan) => model.loans.push((loan, row, guest, true)),
                        None => assert!(!can),
                    }
                }
                5..8 if !model.loans.is_empty() => {
                    let at = dice.roll(model.loans.len());
                    let size = model.loans[at].0.size();
                    let part = if dice.is_hit(50) { size } else { size / 3 };
                    model.loans[at].0.less(part);
                    if size == part {
                        drop(model.loans.swap_remove(at));
                    }
                }
                8 | 9 => ranks.moved(row as u32, size, now),
                10 if dice.is_hit(30) => {
                    ranks.leave(row as u32);
                    model.leave(row);
                }
                _ => {}
            }
            assert!(ranks.is_short() || model.need().is_none());
            assert_eq!(ranks.is_bare(row as u32), model.held(Some(row)) == [0; 2]);
            let mut is_asked = dice.is_hit(40);
            while is_asked {
                let may = model.next();
                let row = ranks.next(now, READ);
                is_asked = row.is_some();
                match row {
                    Some(row) => {
                        assert!(may.contains(&(row as usize)), "{row} of {may:?}");
                        model.leave(row as usize);
                    }
                    None => assert!(may.is_empty()),
                }
            }
        }
        model.loans.clear();
        assert_eq!(ranks.next(dope_test::Clock::tick(ms), READ), None);
        assert!(!ranks.is_short() && ranks.is_free((pool / 2) as u32));
        assert!(!ranks.is_free((pool / 2) as u32 + 1));
    }
}

/// what an old guest still holds is no debt of the next one on his row
#[test]
fn late() {
    let purse = purse(8_000);
    let ranks = purse.ranks(1);
    let old = ranks.earn(0, 7_500, dope_test::Clock::tick(0));
    assert!(ranks.is_short());
    assert_eq!(ranks.next(dope_test::Clock::tick(1), READ), Some(0));
    assert_eq!(ranks.next(dope_test::Clock::tick(1), READ), None);
    assert!(!ranks.is_short() && !ranks.is_free(600), "on its way");
    let mut new = ranks.earn(0, 100, dope_test::Clock::tick(2));
    drop(old);
    assert!(ranks.is_free(600) && !ranks.is_bare(0));
    let late = ranks.earn(0, 50, dope_test::Clock::tick(2));
    assert!(new.join(late).is_ok());
    assert_eq!(new.size(), 150);
    drop(new);
    assert!(ranks.is_bare(0) && ranks.is_free(4_000));
}

/// loans of two guests, or for two reasons, stay two
#[test]
fn apart() {
    let purse = purse(1 << 20);
    let (ranks, now) = (purse.ranks(2), dope_test::Clock::tick(0));
    let mut one = ranks.earn(0, 10, now);
    let given = ranks.lend(0, 11, now).expect("room");
    use dope_manifold::conn::Ranks;
    for other in [ranks.earn(1, 12, now), given, Ranks::NONE.earn(0, 13, now)] {
        let size = other.size();
        let Err(back) = one.join(other) else {
            panic!("another's")
        };
        assert_eq!(back.size(), size);
    }
    ranks.leave(0);
    assert!(one.join(ranks.earn(0, 14, now)).is_err(), "a new guest");
}

/// the row of another kind that has to go waits until that kind asks
#[test]
fn kinds() {
    let purse = purse(1 << 20);
    let (some, more) = (purse.ranks(3), purse.ranks(2));
    let _held = more.earn(1, 1 << 20, dope_test::Clock::tick(0));
    let now = dope_test::Clock::tick(10_000);
    for _ in 0..2 {
        assert_eq!(some.next(now, READ), None);
        assert!(more.is_short(), "that kind is not asked");
    }
    assert_eq!(more.next(now, READ), Some(1));
    assert_eq!(more.next(now, READ), None);
    assert_eq!(some.next(now, READ), None);
    assert!(!some.is_short());
}

/// the longest still goes first, and nobody who has moved within the span
#[test]
fn still() {
    let purse = purse(16_000);
    let ranks = purse.ranks(9);
    let loans: Vec<_> = (0..8)
        .map(|row| ranks.earn(row, 2_000, dope_test::Clock::tick(row.into())))
        .collect();
    // a sixteenth, and one byte less
    ranks.moved(0, 125, dope_test::Clock::tick(9_000));
    ranks.moved(1, 124, dope_test::Clock::tick(9_000));
    let now = dope_test::Clock::tick(10_001);
    assert_eq!(ranks.next(now, READ), Some(1));
    assert_eq!(ranks.next(now, READ), None, "one was enough");
    drop(loans);
}

/// nobody stands still: one by lot, whatever he holds
#[test]
fn lot() {
    let mut count = [0; 4];
    for seed in 0..=255 {
        let purse = seeded(64_000, seed);
        let (ranks, now) = (purse.ranks(9), dope_test::Clock::tick(0));
        let loans = [(8, 1), (2, 300), (5, 7_000), (3, 50_000)];
        let _held = loans.map(|(row, size)| ranks.earn(row, size, now));
        let row = ranks.next(now, READ).expect("one of them");
        let at = loans.iter().position(|loan| loan.0 == row);
        count[at.expect("who holds something")] += 1;
    }
    assert!(
        count.iter().all(|count| (40..90).contains(count)),
        "{count:?}"
    );
}

/// room with a bound of its own is bought once and for all
#[test]
fn buy() {
    let purse = purse(8_000);
    assert_eq!(purse.buy(300), 300);
    assert_eq!(purse.buy(u64::MAX), 962);
    let ranks = purse.ranks(1);
    assert!(ranks.is_free(3_369) && !ranks.is_free(3_370));
    let _held = ranks.earn(0, 5_900, dope_test::Clock::tick(0));
    assert!(ranks.is_short());
}

/// a gift pushes out gifts before there is no room for one more
#[test]
fn gifts() {
    let purse = purse(160_000);
    let (ranks, now) = (purse.ranks(3), dope_test::Clock::tick(0));
    let _paid = ranks.earn(2, 60_000, now);
    let old = ranks.lend(0, 40_000, now).expect("room");
    let _new = ranks
        .lend(1, 30_000, dope_test::Clock::tick(1))
        .expect("room");
    assert_eq!(ranks.next(dope_test::Clock::tick(1), READ), None);
    let _more = ranks.lend(1, 1, dope_test::Clock::tick(1)).expect("room");
    assert_eq!(ranks.next(dope_test::Clock::tick(10_000), READ), Some(0));
    assert_eq!(ranks.next(dope_test::Clock::tick(10_001), READ), None);
    drop(old);
    assert!(ranks.is_free(49_999) && !ranks.is_free(50_000));
}

/// what a row moves in ten seconds, as long as it holds something
#[test]
fn pace() {
    let purse = purse(1 << 20);
    let ranks = purse.ranks(1);
    ranks.moved(0, 5, dope_test::Clock::tick(0));
    assert_eq!(ranks.pace(0, dope_test::Clock::tick(0), READ), 0);
    let held = ranks.earn(0, 10, dope_test::Clock::tick(0));
    for ms in (0..60_000).step_by(100) {
        ranks.moved(0, 7, dope_test::Clock::tick(ms));
        let pace = ranks.pace(0, dope_test::Clock::tick(ms), READ);
        let right = 7 * (ms / 100 + 1).min(100);
        assert!(pace.abs_diff(right) <= 7, "{pace} for {right} at {ms}");
    }
    assert_eq!(ranks.pace(0, dope_test::Clock::tick(120_000), READ), 350);
    ranks.leave(0);
    assert_eq!(ranks.pace(0, dope_test::Clock::tick(70_000), READ), 0);
    drop(held);
}

/// who stops behind much that he has moved is seen: as long as less than half is free he gets a mark now and then
#[test]
fn stops() {
    let purse = purse(16_000);
    let ranks = purse.ranks(3);
    let _held = [0, 1].map(|row| ranks.earn(row, 4_500, dope_test::Clock::tick(0)));
    ranks.moved(0, 100_000, dope_test::Clock::tick(1));
    for ms in (0..12_600).step_by(100) {
        ranks.moved(1, 40, dope_test::Clock::tick(ms));
        assert_eq!(ranks.next(dope_test::Clock::tick(ms), READ), None);
        assert!(ranks.is_short());
    }
    let _more = ranks.earn(1, 6_000, dope_test::Clock::tick(12_600));
    assert_eq!(ranks.next(dope_test::Clock::tick(12_600), READ), Some(0));
}

/// how wide the kernel holds a row lies in the purse itself; it goes with it, also when the row has not ended
#[test]
fn whole() {
    use dope_test::alloc::Span;
    let span = Span::begin();
    {
        use dope_manifold::io::Seen;
        use dope_test::Turn;
        let turn = Turn::lends(1 << 30);
        let pass = turn.pass(dope_test::Clock::tick(0));
        Seen::from(&pass).tell(1 << 20);
    }
    let used = span.finish();
    assert_ne!(used.bytes, 0);
    assert_eq!((used.allocs, used.bytes), (used.frees, used.released));
}
