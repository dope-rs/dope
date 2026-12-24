use crate::{
    conn::{self, seat},
    io::{self, tcp},
};
use dope::queue;
use o3::store::slot;

/// more than a seat has paid for
const WIDE: u64 = 64 << 10;

/// one row and its message during a turn
pub struct Place<'a, 'd, P: io::Protocol<'d>, S: seat::Seats<'d, P>> {
    pub(crate) row: u32,
    pub(crate) slot: queue::Slot<'d>,
    pub(crate) fin: &'a mut tcp::Fin,
    pub(crate) wire: &'a mut S::Wire,
    pub(crate) block: &'a mut slot::Lodge<seat::Guest<S::Own>, P::Work>,
    pub(crate) lane: &'a mut S::Lane,
    pub(crate) pass: &'a io::Pass<'d>,
}

impl<'d, P: io::Protocol<'d>, S: seat::Seats<'d, P>> Place<'_, 'd, P, S> {
    /// who pays for what this turn leaves
    pub(crate) const fn owner(&self) -> conn::Owner<'d> {
        self.pass.owner(self.row)
    }
}

impl<'d, P: io::Protocol<'d>, S: seat::Turns<'d, P>> Place<'_, 'd, P, S> {
    pub(crate) fn arm<'q, const DRAIN: bool, K: conn::Kind<'d, Protocol = P>, C: queue::More>(
        &mut self,
        slots: queue::Slots<'q, 'd, C>,
    ) -> queue::Slots<'q, 'd, C::Less> {
        let held = if DRAIN {
            S::drain(self);
            0
        } else {
            S::held(&self.block.guest.own, &self.pass.purse)
        };
        let at = (self.row, self.slot);
        let slots = S::arm::<DRAIN, K, C>(self.wire, self.lane, at, held, slots);
        if !DRAIN
            && !S::can_hear::<K::Door>(self.wire)
            && S::is_out(self.wire, &self.block.guest.own)
        {
            // nobody reads beside its answer: the kernel at least has room for what its peer says of it
            self.owner().tell(WIDE);
        }
        slots
    }
}
