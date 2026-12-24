use crate::{
    conn::{
        self,
        life::{self, Door as _},
        seat::Seats as _,
    },
    io, worker,
};
use dope::{queue, timer, wake};
use dope_sys::ring;
use o3::proof::outcome;

/// the slow path of a row's bell or due; both fail without room
pub(crate) struct Late<'a, 'd, K: conn::Kind<'d>, N: worker::Nat + 'd> {
    conns: &'a mut conn::Conns<'d, K, N>,
    now: timer::Tick,
    host: &'a mut <K::Protocol as io::Protocol<'d>>::Host,
    bell: &'d wake::Bell,
}

impl<'a, 'd, K: conn::Kind<'d>, N: worker::Nat> Late<'a, 'd, K, N> {
    pub(crate) const fn of(
        conns: &'a mut conn::Conns<'d, K, N>,
        now: timer::Tick,
        host: &'a mut <K::Protocol as io::Protocol<'d>>::Host,
        bell: &'d wake::Bell,
    ) -> Self {
        Self {
            conns,
            now,
            host,
            bell,
        }
    }

    #[inline(never)]
    pub(crate) fn rung<R: ring::raw::Kernel>(
        self,
        row: u32,
        ring: &mut queue::Ring<'d, R>,
    ) -> Result<(), outcome::Dry> {
        let Self { conns, bell, .. } = self;
        use crate::conn::life::Row;
        let (own, bells) = (&conns.rows[row as usize], Row::<K, N>::BELLS);
        if !own.is_open() {
            bell.clear(bells, row);
        } else if !conns.round.pass.is_heard(own.spoke) {
            bell.again(bells, row);
        } else if conns.seats.ready(ring).is_ok()
            && let Ok(slots) = ring.room()
        {
            let event = if conns.round.leaves && conns.rows[row as usize].is_quiet() {
                life::Event::Tell
            } else {
                life::Event::Wake
            };
            conns.step(row, event, self.now, self.host, bell, slots);
        } else {
            bell.again(bells, row);
            return Err(outcome::Dry);
        }
        Ok(())
    }

    #[inline(never)]
    pub(crate) fn due<R: ring::raw::Kernel>(
        self,
        row: usize,
        ring: &mut queue::Ring<'d, R>,
    ) -> Result<(), outcome::Dry> {
        use crate::conn::life::Stage;
        let Self {
            conns, now, host, ..
        } = self;
        conns.seats.ready(ring)?;
        let Ok(slots) = ring.room() else {
            return Err(outcome::Dry);
        };
        conns.sweep.take(row);
        let at = &mut conns.rows[row];
        if K::Door::DIAL && matches!(at.stage, Stage::Await) {
            K::Door::expire(&at.hold, host, now);
            at.stage = Stage::Cut;
            slots.reset(at.slot);
        } else if !conns.round.pass.is_heard(at.spoke) {
            use dope::timer::Span;
            conns.sweep.set(row, now.after(Span::ZERO));
        } else {
            conns.step(row as u32, life::Event::Late, now, host, self.bell, slots);
        }
        Ok(())
    }
}
