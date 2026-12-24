use crate::{
    io,
    keep::{self, live, streams::slot},
};
use dope::timer;

pub struct Opens<'a, 'd, P: io::Protocol<'d>, X> {
    pub(super) slots: &'a mut [Option<slot::Held<P::Work, X>>],
    pub(super) used: &'a mut bool,
    pub(super) open: &'a mut u128,
    pub(super) live: &'a mut u128,
    pub(super) marks: &'a mut live::Marks<[timer::Due]>,
    pub(super) base: u32,
}

impl<'a, 'd, P: io::Protocol<'d>, X> Opens<'a, 'd, P, X> {
    fn lend(&mut self) -> Opens<'_, 'd, P, X> {
        Opens {
            slots: self.slots,
            used: self.used,
            open: self.open,
            live: self.live,
            marks: self.marks,
            base: self.base,
        }
    }

    pub(super) fn put(
        self,
        seat: keep::Seat,
        slot: keep::Slot<P::Work, X>,
        guest: slot::Guest<X>,
    ) -> keep::Stream<'a, 'd, P, X> {
        use crate::keep::streams::slot::stream;
        let at = usize::from(seat.0);
        let bit = 1 << at;
        *self.used = true;
        *self.open |= bit;
        *self.live |= bit;
        let held = self.slots[at].insert(slot.0.write(guest));
        stream(held, self.marks, (at, self.base))
    }

    pub fn open(&mut self, own: X, host: &mut P::Host) -> Option<keep::Stream<'_, 'd, P, X>>
    where
        P::Host: keep::Lent<keep::Slot<P::Work, X>>,
    {
        use crate::keep::{Message, streams::blank};
        let seat = keep::Seat::new(*self.open, self.slots.len(), host)?;
        let message = Message::default();
        let guest = slot::Guest { message, own };
        Some(self.lend().put(seat, blank(host), guest))
    }

    pub const fn blank(&self) -> u32 {
        self.slots.len() as u32 - self.open.count_ones()
    }

    pub const fn call(&mut self, at: usize) {
        self.marks.ready |= *self.live & 1 << at;
    }
}
