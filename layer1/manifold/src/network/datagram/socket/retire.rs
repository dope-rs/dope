use std::marker::PhantomData;

use dope_core::{
    driver::{
        life::finish,
        retained::flight,
        route::{self, Identity, kind::Send},
        schedule::{clock, maint},
    },
    io::{self, event::{self, net::send}},
};
use o3::buffer;

use crate::network::datagram::{
    send::{self as delivery, Mode, Outcome, Owner, flights, owners, pending},
    socket::sender::Sender,
};

/// Borrows the quiescent sender until its queued and submitted owners are consumed.
pub struct Drain<'turn, 'd, ID: Identity, B, M: Mode> {
    pending: &'turn mut pending::Pending<'d, ID, B, M>,
    slots: flight::RetainedDrain<'turn, flights::Backing<'d, B, M>>,
    live: &'turn mut u32,
    space: route::Space<'d, <ID as route::Materialize<Send>>::With>,
    phase: delivery::Phase,
    at: clock::Moment<'d>,
}

impl<'d, ID: Identity, B: buffer::Residency + buffer::raw::Source, M: Mode> Sender<'d, ID, B, M> {
    pub(in crate::network::datagram) fn complete<'event>(
        &mut self,
        done: event::Member<'event, 'd, send::Owned<'d>, PhantomData<ID>>,
    ) -> Result<Option<Outcome>, event::Member<'event, 'd, send::Owned<'d>, PhantomData<ID>>> {
        let outcome = done.get().outcome().into();
        let Some(entry) = self.flights.complete(done)? else {
            return Ok(None);
        };
        drop(entry);
        self.live -= 1;
        Ok(Some(outcome))
    }

    pub(in crate::network::datagram) fn settle<'event, 'turn>(
        &mut self,
        done: event::Member<'event, 'd, send::Owned<'d>, PhantomData<ID>>,
        at: clock::Moment<'d>,
    ) -> Result<
        Option<delivery::Settlement<'turn, 'd, ID, B>>,
        event::Member<'event, 'd, send::Owned<'d>, PhantomData<ID>>,
    > {
        let outcome = done.get().outcome().into();
        let Some(entry) = self.flights.complete(done)? else {
            return Ok(None);
        };
        let target = self.space
            .bind(entry.slot(), entry.epoch())
            .operation::<Send>();
        let (addr, hold, result) = flight::Retiring::take(entry).finish(outcome);
        self.live -= 1;
        Ok(Some(hold.retire(
            Owner::Flight(owners::Flight::new(target)), addr, result, at,
        )))
    }

    pub(in crate::network::datagram) fn retire<'turn>(
        &mut self,
        work: maint::Work<'turn, 'd>,
        at: clock::Moment<'d>,
    ) -> Option<delivery::Settlement<'turn, 'd, ID, B>> {
        if self.phase.can_accept() {
            return None;
        }
        let front = self.pending.front()?;
        let _permit = work.permit()?;
        let (owner, queued) = front.pop();
        Some(queued.retained.retire(
            Owner::Queued(owner), queued.addr, self.phase.retirement(), at,
        ))
    }

    pub(in crate::network::datagram) fn finish<'turn>(
        &'turn mut self,
        proof: &finish::Finish<'_, 'd, impl io::Report>,
    ) -> Drain<'turn, 'd, ID, B, M> {
        self.phase.stop();
        Drain {
            pending: &mut self.pending,
            slots: self.flights.finish(proof),
            live: &mut self.live,
            space: self.space,
            phase: self.phase,
            at: proof.clock().now(),
        }
    }
}

impl<'turn, 'd, ID: Identity, B: buffer::Residency + buffer::raw::Source, M: Mode> Iterator
    for Drain<'turn, 'd, ID, B, M>
{
    type Item = delivery::Settlement<'turn, 'd, ID, B>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some((owner, queued)) = self.pending.pop() {
            return Some(queued.retained.retire(
                Owner::Queued(owner), queued.addr, self.phase.retirement(), self.at,
            ));
        }
        let entry = self.slots.next()?;
        let owner = owners::Flight::new(
            self.space.bind(entry.slot(), entry.epoch()).operation::<Send>(),
        );
        let (addr, hold, outcome) = flight::Retiring::take(entry).finish(Outcome::Shutdown);
        *self.live -= 1;
        Some(hold.retire(Owner::Flight(owner), addr, outcome, self.at))
    }
}
