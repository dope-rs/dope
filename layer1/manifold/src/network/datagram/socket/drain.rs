use crate::network::datagram::{
    Flight, Tag,
    send::{self, Mode, Outcome, Owner, flights, pending},
};
use dope_core::driver::route::{self, Identity};
use dope_core::{dope_sys::io::reactor::event::kind::Send, driver::retained::flight};
use o3::mem::slot;

pub struct Drain<'turn, 'd, ID: Identity, B, M: Mode> {
    pub(super) pending: &'turn mut pending::Pending<'d, ID, B, M>,
    pub(super) slots: flight::raw::Drain<'turn, 'd, Flight<'d, B, M>>,
    pub(super) live: &'turn mut u32,
    pub(super) space: route::Space<'d, Tag<ID, Send>>,
    pub(super) phase: send::Phase,
}

impl<'d, ID: Identity, B, M: Mode> Drain<'_, 'd, ID, B, M> {
    pub fn pop(
        &mut self,
    ) -> Option<(Owner<'d, ID>, Outcome, slot::Occupied<'_, send::Payload<B>>)> {
        if let Some(front) = self.pending.front() {
            let (owner, queued) = front.pop();
            return Some((
                Owner::Queued(owner),
                self.phase.retirement(),
                queued.split().0,
            ));
        }
        let (slot, epoch, entry) = self.slots.next()?;
        let owner = self.space.bind(slot, epoch).operation::<Send>();
        let (outcome, payload) = flights::retire::<B, M>(entry, self.live, Outcome::Shutdown);
        Some((Owner::Flight(owner), outcome, payload))
    }

    pub fn next_drop(&mut self) -> Option<Outcome> {
        if let Some(front) = self.pending.front() {
            let (_, queued) = front.pop();
            let payload = queued.split().0;
            drop(payload);
            return Some(self.phase.retirement());
        }
        let (_, _, entry) = self.slots.next()?;
        let (outcome, payload) = flights::retire::<B, M>(entry, self.live, Outcome::Shutdown);
        drop(payload);
        Some(outcome)
    }
}
