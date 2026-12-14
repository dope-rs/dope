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
use std::ops::ControlFlow;

pub struct Receiver<'a, 'conn, 'd, B: Recv, const TRACKED: usize, Z = ()> {
    pub(super) streams: &'a mut Streams<'d, B>,
    pub(super) control: &'a mut control::State,
    pub(super) effects: &'a mut conn::Effects<TRACKED>,
    pub(super) closing: bool,
    pub(super) brand: Identity<'conn, 0, Z>,
}

impl<'conn, B: Recv, const TRACKED: usize, Z> Receiver<'_, 'conn, '_, B, TRACKED, Z> {
    pub fn hold(mut self, id: id::Identity<'conn, 1, Z>) -> Option<Held<'conn, B, Z>> {
        self.take(id.id()).0
    }

    pub fn hold_eof(mut self, id: id::Identity<'conn, 1, Z>) -> (Option<Held<'conn, B, Z>>, bool) {
        let (held, eof) = self.take(id.id());
        (held, eof || self.streams.is_recv_done(id.id()))
    }

    pub fn recv<D: Destination<B>>(self, id: id::Identity<'conn, 1, Z>, dst: D) -> D::Output {
        self.read::<false, _>(id.id(), dst).0
    }

    pub fn recv_eof(self, id: id::Identity<'conn, 1, Z>) -> (Option<B>, bool) {
        self.read::<true, _>(id.id(), ())
    }

    fn read<const EOF: bool, D: Destination<B>>(self, id: Id, dst: D) -> (D::Output, bool) {
        let Streams { state, events } = self.streams;
        let result = 'read: {
            if self.closing {
                break 'read (D::EMPTY, EOF && state.has_recv_fin(id));
            }
            let local = state.local();
            let Some(mut slot) = state.receive.map.get(id, &state.resident) else {
                break 'read (D::EMPTY, EOF && state.is_recv_done(id));
            };
            let base = state
                .receive
                .initial_stream_data
                .credit(streams::Relative::new(id, local));
            let (value, free) = dst.transfer(slot.borrow());
            let done = slot.finish::<EOF>(base, free, self.control, &mut state.resident, events);
            state.finish_recv::<true>(free, done.break_value(), self.control);
            let eof =
                EOF && (matches!(done, ControlFlow::Continue(true)) || state.is_recv_done(id));
            (value, eof)
        };
        self.effects.insert(conn::Effects::STREAMS);
        result
    }

    fn take(&mut self, id: Id) -> (Option<Held<'conn, B, Z>>, bool) {
        let outcome = 'take: {
            if self.closing {
                break 'take (None, false);
            }
            let Streams { state, events } = &mut *self.streams;
            let Some(slot) = state.receive.map.get(id, &state.resident) else {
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
        handle: resident::Handle<'conn, Z>,
    ) -> Result<(Option<Held<'conn, B, Z>>, bool), resident::Stale> {
        let outcome = 'take: {
            let Streams { state, events } = &mut *self.streams;
            let Some(slot) = state.receive.map.try_get(handle.local(), &state.resident)? else {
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
    ) -> (Option<Held<'conn, B, Z>>, bool) {
        self.effects.insert(conn::Effects::STREAMS);
        (held.map(|held| Held::new(held, self.brand)), eof)
    }

    pub fn poll_event(&mut self) -> Option<event::Item<'conn, Z>> {
        if self.closing {
            return None;
        }
        let raw = self.streams.poll_event()?;
        let event = event::Item::bind(self.brand, raw);
        self.effects.insert(conn::Effects::NOTIFY);
        Some(event)
    }
}
