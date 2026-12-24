use crate::{
    conn::{self, seat::own},
    worker,
};
use dope::queue;

/// the buffers that a row owns
pub struct Wire<'d, F> {
    pub(crate) rx: own::Rx<'d, F>,
    pub(crate) tx: own::Tx<'d, F>,
    /// wants to receive as soon as its desk gives the page back
    pub(crate) need: bool,
    /// stands in the line for its next receive
    pub(crate) soon: bool,
    /// stands in the line for its next turn
    pub(crate) goes: bool,
}

impl<'d, N: worker::Nat> Wire<'d, conn::At<N>> {
    /// receives behind what its page holds
    pub(crate) fn hear<'q, C: queue::More>(
        &mut self,
        slot: queue::Slot<'d>,
        slots: queue::Slots<'q, 'd, C>,
    ) -> queue::Slots<'q, 'd, C::Less> {
        use dope::queue::Half;
        use std::mem::replace;
        let page = match replace(&mut self.rx, own::Rx::Gone) {
            own::Rx::Home(page) => page,
            other => {
                self.rx = other;
                return slots.skip();
            }
        };
        let (front, tail) = Half::cut(page);
        let (flight, slots) = tail.submit(slots, slot);
        self.rx = own::Rx::Here(front, flight);
        slots
    }
}

const _: () = assert!(size_of::<Wire<'_, conn::At<worker::Zero>>>() == 40);
