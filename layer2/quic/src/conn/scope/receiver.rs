use crate::{
    conn::{
        self,
        output::control,
        stream::{
            Streams, event, id,
            recv::hold::Held,
            resident::{
                self,
                slot::store::recv::map::{self, views::Destination},
            },
            state::streams,
        },
    },
    stream::Recv,
    wire::stream::Id,
};
use o3::base::cell::region::Identity;

pub struct Receiver<'a, 'conn, 'd, B: Recv, const TRACKED: usize> {
    pub(super) streams: &'a mut Streams<'d, B>,
    pub(super) control: &'a mut control::State,
    pub(super) effects: &'a mut conn::Effects<TRACKED>,
    pub(super) closing: bool,
    pub(super) brand: Identity<'conn>,
}

impl<'conn, B: Recv, const TRACKED: usize> Receiver<'_, 'conn, '_, B, TRACKED> {
    pub fn hold(mut self, id: id::Identity<'conn, 1>) -> Option<Held<'conn, B>> {
        self.take(id.id()).0
    }

    pub fn hold_eof(mut self, id: id::Identity<'conn, 1>) -> (Option<Held<'conn, B>>, bool) {
        let (held, eof) = self.take(id.id());
        (held, eof || self.streams.is_recv_done(id.id()))
    }

    pub fn recv<D: Destination<B>>(self, id: id::Identity<'conn, 1>, dst: D) -> D::Output {
        let id = id.id();
        let result = 'read: {
            if self.closing {
                break 'read D::EMPTY;
            }
            let Streams { state, events } = self.streams;
            let base = state
                .receive
                .initial_stream_data
                .credit(streams::Relative::new(id, state.local()));
            let mut slots = state.receive.map.parts();
            let map::Slot::Occupied(mut slot) = slots.entry(id, &state.resident) else {
                break 'read D::EMPTY;
            };
            let (value, free) = dst.transfer(slot.borrow());
            let retired = slot.finish(base, free, self.control, &mut state.resident, events);
            state.finish_recv::<true>(free, retired, self.control);
            value
        };
        self.effects.insert(conn::Effects::STREAMS);
        result
    }

    fn take(&mut self, id: Id) -> (Option<Held<'conn, B>>, bool) {
        let outcome = 'take: {
            if self.closing {
                break 'take (None, false);
            }
            let Streams { state, events } = &mut *self.streams;
            let mut slots = state.receive.map.parts();
            let map::Slot::Occupied(slot) = slots.entry(id, &state.resident) else {
                break 'take (None, false);
            };
            let (held, retired) = slot.hold(self.control, &mut state.resident, events);
            state.finish_recv::<false>(0, retired, self.control);
            held
        };
        self.publish(outcome)
    }

    pub fn try_hold_eof(
        mut self,
        handle: resident::Handle<'conn>,
    ) -> Result<(Option<Held<'conn, B>>, bool), resident::Stale> {
        let outcome = 'take: {
            let Streams { state, events } = &mut *self.streams;
            let mut slots = state.receive.map.parts();
            let map::Slot::Occupied(slot) = slots.try_prepared(handle.local(), &state.resident)?
            else {
                break 'take (None, false);
            };
            if self.closing {
                break 'take (None, false);
            }
            let (held, retired) = slot.hold(self.control, &mut state.resident, events);
            state.finish_recv::<false>(0, retired, self.control);
            held
        };
        let (held, eof) = self.publish(outcome);
        Ok((held, eof || self.streams.is_recv_done(handle.id())))
    }

    fn publish(
        &mut self,
        (held, eof): (Option<map::Held<B>>, bool),
    ) -> (Option<Held<'conn, B>>, bool) {
        self.effects.insert(conn::Effects::STREAMS);
        (held.map(|held| Held::new(held, self.brand)), eof)
    }

    pub fn poll_event(&mut self) -> Option<event::Item<'conn>> {
        if self.closing {
            return None;
        }
        let raw = self.streams.poll_event()?;
        let event = event::Item::bind(self.brand, raw);
        self.effects.insert(conn::Effects::NOTIFY);
        Some(event)
    }
}
