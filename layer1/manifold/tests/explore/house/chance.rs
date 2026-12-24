use crate::house::run;

/// how a peer is for a while, in per cent of the ticks
#[derive(Clone, Copy)]
struct Mood {
    sends: usize,
    takes: usize,
    rings: usize,
    ends: usize,
}

/// a life by chance
pub(super) struct Chance {
    dice: dope_test::Dice,
    passes: usize,
}

impl Chance {
    pub(super) const fn new(seed: u64, passes: usize) -> Self {
        Self {
            dice: dope_test::Dice(seed),
            passes,
        }
    }

    fn mood(&mut self) -> Mood {
        Mood {
            sends: self.dice.pick(&[0, 10, 50, 100]),
            takes: self.dice.pick(&[0, 0, 10, 50, 100]),
            rings: self.dice.pick(&[0, 10, 50, 100]),
            ends: self.dice.pick(&[0, 0, 5, 50]),
        }
    }

    /// so many ticks
    pub(super) fn live<const F: bool>(
        mut self,
        run: &mut run::Run<'_, F>,
        work: &mut run::Work<'_, '_, F>,
    ) {
        use crate::house::ROWS;
        let mut moods = [Mood {
            sends: 50,
            takes: 50,
            rings: 50,
            ends: 0,
        }; ROWS];
        for _ in 0..self.passes {
            for mood in &mut moods {
                if self.dice.is_hit(5) {
                    *mood = self.mood();
                }
            }
            use crate::house::{KINDS, Move};
            // twice around, so that somebody may do two things in a tick
            for _ in 0..2 * KINDS {
                let bit = 1 + self.dice.roll(KINDS - 1);
                let action = Move::ALL[bit];
                let mood = moods[action.row()];
                let often = match action {
                    Move::Takes(_) | Move::Sips(_) => mood.takes,
                    Move::Rings(_) => mood.rings,
                    Move::Ends(_) => mood.ends,
                    _ => mood.sends,
                };
                if run.next(work) >> bit & 1 != 0 && self.dice.is_hit(often) {
                    run.act(action, work);
                }
            }
            run.act(Move::Pass, work);
        }
    }
}
