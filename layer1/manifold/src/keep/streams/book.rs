use crate::{
    io,
    keep::{
        self, live,
        streams::{seat, slot},
    },
};
use dope::timer;

/// which places of a connection are in use, and what is marked at each
pub(crate) struct Book<C: ?Sized> {
    /// whether a stream has sat here since the last guest
    pub(super) used: bool,
    pub(super) base: u32,
    pub(super) open: u128,
    pub(super) live: u128,
    pub(super) paid: seat::Paid,
    pub(crate) marks: live::Marks<C>,
}

impl<const N: usize> Book<[timer::Due; N]> {
    pub(super) const BLANK: Self = Self {
        used: false,
        base: 0,
        open: 0,
        live: 0,
        paid: seat::Paid::FIRST,
        marks: live::Marks::BLANK,
    };
}

impl Book<[timer::Due]> {
    /// stores a guest in its place
    pub(super) fn put<'a, 'd, P: io::Protocol<'d>, X>(
        &'a mut self,
        slots: &'a mut [Option<slot::Held<P::Work, X>>],
        seat: keep::Seat,
        (slot, guest): (keep::Slot<P::Work, X>, slot::Guest<X>),
    ) -> keep::Stream<'a, 'd, P, X> {
        use crate::keep::streams::slot::stream;
        let at = usize::from(seat.0);
        let bit = 1 << at;
        self.used = true;
        self.open |= bit;
        self.live |= bit;
        let held = slots[at].insert(slot.0.write(guest));
        stream(held, &mut self.marks, (at, self.base))
    }
}
