use crate::{
    conn::{self, seat},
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
    pub(crate) fn arm<'q, const DRAIN: bool, K: conn::Kind<'d, Protocol = P>, C: queue::More>(
        &mut self,
        slots: queue::Slots<'q, 'd, C>,
    ) -> queue::Slots<'q, 'd, C::Less> {
        let kept = if DRAIN {
            S::drain(self);
            0
        } else {
            S::kept(&self.block.guest.own)
        };
        S::arm::<DRAIN, K, C>(self.wire, self.lane, (self.row, self.slot), kept, slots)
    }
}
