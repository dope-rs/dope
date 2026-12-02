use std::{marker::PhantomData, ops::ControlFlow, pin::Pin};

use dope_core::{
    driver::{
        life::finish,
        retained::flight,
        route::{self, Identity, kind::Send},
        schedule::maint,
    },
    io::{
        self,
        event::{self, net::send},
    },
};
use o3::{buffer, mem::slot};

use crate::network::datagram::{
    send::{self as delivery, Mode, Outcome, Owner, flights, owners, pending},
    socket::{Socket, sender::Sender},
};

pub struct Drain<'turn, 'd, ID: Identity, B, M: Mode> {
    pending: &'turn mut pending::Pending<'d, ID, B, M>,
    slots: flight::RetainedDrain<'turn, flights::Backing<'d, B, M>>,
    live: &'turn mut u32,
    space: route::Space<'d, <ID as route::Materialize<Send>>::With>,
    phase: delivery::Phase,
}

impl<'d, ID: Identity, B: buffer::raw::Source, M: Mode> Socket<'d, ID, B, M> {
    pub fn settle<'slot, 'event>(
        self: Pin<&'slot mut Self>,
        done: event::Member<'event, 'd, send::Owned<'d>, PhantomData<ID>>,
    ) -> ControlFlow<
        event::Dispatch<'event, 'd, PhantomData<ID>>,
        Option<(Outcome, slot::Occupied<'slot, delivery::Payload<B>>)>,
    > {
        let outcome = done.get().outcome().into();
        let sender = self.project().sender;
        let entry = match sender.flights.complete(done) {
            Ok(Some(entry)) => entry,
            Ok(None) => return ControlFlow::Continue(None),
            Err(done) => return ControlFlow::Break(done.into_dispatch()),
        };
        let entry = flight::Retiring::take(entry);
        ControlFlow::Continue(Some(flights::Backing::retire(
            entry,
            &mut sender.live,
            outcome,
        )))
    }

    pub fn retire<'slot>(
        self: Pin<&'slot mut Self>,
        work: maint::Work<'_, 'd>,
    ) -> Option<(
        owners::Queued<'d, ID>,
        Outcome,
        slot::Occupied<'slot, delivery::Payload<B>>,
    )> {
        self.project().sender.retire(work)
    }
}

impl<'d, ID: Identity, B: buffer::raw::Source, M: Mode> Sender<'d, ID, B, M> {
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

    pub(in crate::network::datagram) fn retire<'slot>(
        &'slot mut self,
        work: maint::Work<'_, 'd>,
    ) -> Option<(
        owners::Queued<'d, ID>,
        Outcome,
        slot::Occupied<'slot, delivery::Payload<B>>,
    )> {
        if self.phase.can_accept() {
            return None;
        }
        let front = self.pending.front()?;
        let _permit = work.permit()?;
        let (owner, queued) = front.pop();
        Some((
            owner,
            self.phase.retirement(),
            delivery::Queued::retire(queued),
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
        }
    }
}

impl<'d, ID: Identity, B: buffer::raw::Source, M: Mode> Drain<'_, 'd, ID, B, M> {
    fn next_payload(
        &mut self,
    ) -> Option<(
        Owner<'d, ID>,
        Outcome,
        slot::Occupied<'_, delivery::Payload<B>>,
    )> {
        if let Some((owner, queued)) = self.pending.pop() {
            return Some((
                Owner::Queued(owner),
                self.phase.retirement(),
                delivery::Queued::retire(queued),
            ));
        }
        let entry = self.slots.next()?;
        let owner = self
            .space
            .bind(entry.slot(), entry.epoch())
            .operation::<Send>();
        let (outcome, payload) =
            flights::Backing::retire(flight::Retiring::take(entry), self.live, Outcome::Shutdown);
        Some((Owner::Flight(owner), outcome, payload))
    }

    pub fn next_drop(&mut self) -> Option<Outcome> {
        if let Some((_, queued)) = self.pending.pop() {
            drop(delivery::Queued::retire(queued));
            return Some(self.phase.retirement());
        }
        let entry = self.slots.next()?;
        let (outcome, payload) =
            flights::Backing::retire(flight::Retiring::take(entry), self.live, Outcome::Shutdown);
        drop(payload);
        Some(outcome)
    }
}

impl<'d, ID: Identity, B: buffer::raw::Source, M: Mode> Drain<'_, 'd, ID, B, M> {
    pub fn next(
        &mut self,
    ) -> Option<(
        Owner<'d, ID>,
        Outcome,
        slot::Occupied<'_, delivery::Payload<B>>,
    )> {
        self.next_payload()
    }
}
