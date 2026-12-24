use crate::{
    conn::{life, seat},
    io::{self, tcp},
};
use dope::queue;
use o3::store::slot;

/// one row and its message during a turn
pub struct Place<'a, 'd, P: io::Protocol<'d>, S: seat::Seats<'d, P>> {
    pub(crate) row: u32,
    pub(crate) slot: queue::Slot<'d>,
    pub(crate) fin: &'a mut tcp::Fin,
    pub(crate) wire: &'a mut S::Wire,
    pub(crate) block: &'a mut slot::Lodge<seat::Guest<S::Own>, P::Work>,
    pub(crate) lane: &'a mut S::Lane,
}

impl<'d, P: io::Protocol<'d>, S: seat::Turns<'d, P>> Place<'_, 'd, P, S> {
    pub(crate) fn arm<'q, const DRAIN: bool, D: life::Door<'d, P>, C: queue::More>(
        &mut self,
        slots: queue::Slots<'q, 'd, C>,
    ) -> queue::Slots<'q, 'd, C::Less> {
        if DRAIN {
            S::drain(&mut self.block.guest.own);
        }
        let kept = S::kept(&self.block.guest.own);
        S::arm::<DRAIN, D, C>(self.wire, self.lane, (self.row, self.slot), kept, slots)
    }
}
