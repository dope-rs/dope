use crate::{
    io,
    keep::{
        self,
        streams::{self, slot},
    },
};
use dope::timer;

/// the places of a connection's streams, however many
pub struct Opens<'a, 'd, P: io::Protocol<'d>, X> {
    pub(super) slots: &'a mut [Option<slot::Held<P::Work, X>>],
    pub(super) book: &'a mut streams::Book<[timer::Due]>,
}

impl<'d, P: io::Protocol<'d>, X> Opens<'_, 'd, P, X> {
    pub fn open(
        &mut self,
        own: X,
        host: &mut P::Host,
        seen: &io::Seen<'_, 'd>,
    ) -> Option<keep::Stream<'_, 'd, P, X>>
    where
        P::Host: keep::Lent<keep::Slot<P::Work, X>>,
    {
        use crate::keep::{
            Message,
            streams::{blank, slot::Guest},
        };
        let most = (self.slots.len(), keep::Slot::<P::Work, X>::SIZE);
        let seat = self.book.paid.seat(self.book.open, most, seen)?;
        let message = Message::default();
        let guest = Guest { message, own };
        Some(self.book.put(self.slots, seat, (blank(host), guest)))
    }

    pub const fn blank(&self) -> u32 {
        self.slots.len() as u32 - self.book.open.count_ones()
    }

    pub const fn call(&mut self, at: usize) {
        self.book.marks.ready |= self.book.live & 1 << at;
    }
}
