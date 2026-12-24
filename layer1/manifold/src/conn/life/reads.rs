use crate::{
    conn::{
        self, life,
        seat::{Seats as _, Turns as _},
    },
    io, worker,
};
use dope::{queue, timer};
use dope_sys::ring;

/// the receives of a pass
pub(crate) enum Reads {}

impl Reads {
    /// submits them after all answers, so what a pass reads arrived before its `now`
    #[inline(never)]
    pub(crate) fn all<'d, P, K, N, R>(
        conns: &mut conn::Conns<'d, K, N>,
        now: timer::Tick,
        ring: &mut queue::Ring<'d, R>,
    ) where
        P: io::Protocol<'d>,
        K: conn::Kind<'d, Protocol = P>,
        N: worker::Nat,
        R: ring::raw::Kernel,
    {
        use crate::io::Pace as _;
        if conns.tally().line.wide().is_some() {
            use crate::conn::purse::Roads;
            Roads::tell(conns, now, ring);
        }
        let most = K::Pace::SHARE.div_ceil(P::RX as u32);
        let tally = conns.tally();
        tally.line.pass();
        let left = most.saturating_sub(tally.used[1]);
        let windows = conns.ranks.choice().windows(P::RX);
        let windows = life::Seats::<'d, K, N>::LIMIT.min(windows);
        let mut left = [windows, left as usize];
        while let Ok(slots) = ring.room()
            && let Some(row) = conns.tally().line.next(&mut left)
        {
            Self::one(conns, row, now, slots);
        }
        if !life::Seats::<'d, K, N>::EAGER {
            conns.tally().used[1] = most - left[1] as u32;
        }
    }

    /// a row that wants a receive gets it
    #[inline(always)]
    pub(crate) fn one<'d, K: conn::Kind<'d>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
        row: u32,
        now: timer::Tick,
        slots: queue::Slots<'_, 'd, queue::One>,
    ) {
        let at = &mut conns.rows[row as usize];
        let mut kept = 0;
        if let Some(seat) = at.seat() {
            let own = &seat.guest.own;
            kept = life::Seats::<'d, K, N>::held(own, &conns.ranks);
            // a peer that has filled a receive while we said nothing sends a long message
            if conns.round.pass.word().wrapping_sub(at.spoke.word) > 1
                && at.is_open()
                && life::Seats::<'d, K, N>::can_take(own)
            {
                conns.ranks.owner(row, now).flows();
            }
        }
        let own = (row, at.slot);
        conns.seats.ask(own, &mut at.wire, kept, slots);
    }
}
