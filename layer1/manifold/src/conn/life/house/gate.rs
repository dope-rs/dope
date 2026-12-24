use crate::{
    conn::{
        self,
        life::{self, house::chairs},
        seat::Seats as _,
    },
    worker,
};
use dope::{timer, wake};
use o3::proof::outcome;

/// where a turn begins: in a house with fewer seats than rows a row needs one, and nobody goes before who stands
pub(crate) enum Gate {}

impl Gate {
    /// whether a row may have its turn now; else it stands, and has it then
    #[inline(always)]
    pub(crate) fn admits<'d, K: conn::Kind<'d>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
        row: u32,
        why: life::Mark,
        now: timer::Tick,
    ) -> Result<(), outcome::Dry> {
        match &conns.stock.house {
            Some(house) if !house.calm => Self::seat(conns, row, why, now),
            _ => Ok(()),
        }
    }

    #[inline(never)]
    fn seat<'d, K: conn::Kind<'d>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
        row: u32,
        why: life::Mark,
        now: timer::Tick,
    ) -> Result<(), outcome::Dry> {
        let (out, at) = (conns.seats.laid(), &mut conns.rows[row as usize]);
        // who leaves says no more than that
        let Some(house) = conns.stock.house.as_mut().filter(|_h| !conns.round.leaves) else {
            return Ok(());
        };
        let sits = at.mark.contains(life::Mark::SITS);
        if !house.line.is_empty() || !sits && !house.bank.is_free(out) {
            house.stands(&mut at.mark, why, row);
            return Err(outcome::Dry);
        }
        if !sits {
            let (word, since) = (at.spoke.word, now);
            house.sit(&mut at.mark, chairs::Sat { row, word, since });
        }
        Ok(())
    }

    /// a row was read, with the seat of its window; `Dry`: somebody stands before it, and its turn comes behind his
    pub(crate) fn lands<'d, K: conn::Kind<'d>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
        row: u32,
        now: timer::Tick,
    ) -> Result<(), outcome::Dry> {
        let at = &mut conns.rows[row as usize];
        // a page that waits for something else is not called for it
        let is_ready = at.is_open() && at.can_take();
        let Some(house) = conns.stock.house.as_mut() else {
            return Ok(());
        };
        let is_next = house.heard(&mut at.mark).is_ok();
        if !at.is_open() {
            return Ok(());
        }
        if !at.mark.contains(life::Mark::SITS) {
            let (word, since) = (at.spoke.word, now);
            house.sit(&mut at.mark, chairs::Sat { row, word, since });
            at.calm();
        }
        if is_next || house.line.is_empty() || !is_ready {
            return Ok(());
        }
        house.stands(&mut at.mark, life::Mark::CAME, row);
        Err(outcome::Dry)
    }

    /// a row's receive has ended, as its peer has if `is_over`; `Dry`: what the row still answers waits for a seat
    #[cold]
    pub(crate) fn ends<'d, K: conn::Kind<'d>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
        (row, is_over): (u32, bool),
        now: timer::Tick,
    ) -> Result<(), outcome::Dry> {
        let at = &mut conns.rows[row as usize];
        if let Some(house) = &mut conns.stock.house {
            let _ = house.heard(&mut at.mark);
        }
        // at rest it goes without a word, and one that waits for something else is not called for it
        let is_asked = is_over && at.is_open() && at.seat().is_some();
        if !is_asked || at.is_going() || !at.can_take() {
            return Ok(());
        }
        Self::admits(conns, row, life::Mark::CAME, now)
    }

    /// a row's receive found no window: it waits for one that comes with a seat, and keeps its place if it was the first
    #[cold]
    pub(crate) fn dries<'d, K: conn::Kind<'d>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
        row: u32,
    ) {
        if let Some(house) = &mut conns.stock.house {
            let mark = &mut conns.rows[row as usize].mark;
            if house.heard(mark).is_ok() && !mark.contains(life::Mark::STANDS) {
                house.line.push_front(row);
                mark.add(life::Mark::STANDS);
            }
            house.stands(mark, life::Mark::DRY, row);
        }
    }

    /// a bell; `Dry`: it is heard when its row has a seat
    pub(crate) fn rings<'d, K: conn::Kind<'d>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
        row: u32,
        (now, bell): (timer::Tick, &'d wake::Bell),
    ) -> Result<(), outcome::Dry> {
        let at = &conns.rows[row as usize];
        if !at.is_open() || !conns.round.pass.is_heard(at.spoke) {
            return Ok(());
        }
        let admits = Self::admits(conns, row, life::Mark::RUNG, now);
        if admits.is_err() {
            use crate::conn::life::Row;
            bell.hush(Row::<K, N>::BELLS, row);
        }
        admits
    }

    /// a due; `Dry`: it comes when its row has a seat. While that stands only the protocol's own due goes on
    pub(crate) fn delays<'d, K: conn::Kind<'d>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
        row: usize,
        now: timer::Tick,
    ) -> Result<(), outcome::Dry> {
        let at = &conns.rows[row];
        // a peer who takes nothing is late wherever its row stands
        if !at.is_open() || at.is_out() {
            return Ok(());
        }
        let is_kept = at.mark.contains(life::Mark::STANDS) && !at.has_due();
        let admits = if is_kept {
            Err(outcome::Dry)
        } else {
            Self::admits(conns, row as u32, life::Mark::LATE, now)
        };
        if admits.is_err() {
            conns.sweep.take(row);
        }
        admits
    }
}
