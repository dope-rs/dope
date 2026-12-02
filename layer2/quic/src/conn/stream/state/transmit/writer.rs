use crate::stream::release;

use crate::errors::detail;
use crate::wire::stream::{Direction, Id, Initiator};
use crate::{conn, stream};
use conn::stream::{
    Access, Error, Streams, abandon, resident,
    state::{streams, transmit},
};
use send::admit;
use stream::send;
use transmit::queue::{self, plan::Target};

impl<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>
    conn::Machine<'d, DOMAIN, B, TRACKED>
{
    pub(in crate::conn) fn can_send_streams(&self) -> bool {
        (self.egress.lifecycle.state == conn::State::Established
            || matches!(self.peer.local, Initiator::Client)
                && self.egress.lifecycle.state == conn::State::Handshaking
                && self.handshake.keys.long.early().is_some()
                && self.peer.transport_params.is_some())
            && !self.is_closing()
    }

    pub(in crate::conn) fn open_stream(
        &mut self,
        dir: Direction,
    ) -> Result<resident::Local, Error> {
        let ready = self.can_send_streams();
        self.streams
            .open_local(dir, self.peer.transport_params.as_ref(), ready)
    }

    pub(in crate::conn) fn send_stream(&mut self, id: Id, data: &[u8]) -> Result<(), Error> {
        let ready = self.can_send_streams();
        self.streams
            .send_bytes(id, data, self.peer.transport_params.as_ref(), ready)
    }

    pub(in crate::conn) fn try_admit_stream<T: Target, W: send::raw::Batch<'d>>(
        &mut self,
        target: T,
        owner: W,
    ) -> admit::Outcome<'_, 'd, W, T::Error, TRACKED> {
        let ready = self.can_send_streams();
        let conn::Machine { streams, peer, .. } = self;
        streams.prepare(
            target,
            owner,
            peer.transport_params.as_ref(),
            ready,
            &mut peer.reconcile,
        )
    }

    pub(in crate::conn) fn try_prepare_stream(
        &mut self,
        resident: resident::Local,
    ) -> Result<(), resident::Error> {
        let ready = self.can_send_streams();
        self.streams
            .try_prepare(resident, self.peer.transport_params.as_ref(), ready)
    }

    pub(in crate::conn) fn finish_stream(&mut self, id: Id) -> Result<(), Error> {
        let ready = self.can_send_streams();
        self.streams
            .send_fin(id, self.peer.transport_params.as_ref(), ready)
    }

    pub(in crate::conn) fn reset_stream<T: Target, E: release::Sink>(
        &mut self,
        target: T,
        code: crate::errors::Code,
        sink: &mut E,
    ) -> Result<(), T::Error> {
        let id = target.id();
        let ready = self.can_send_streams();
        self.streams.validate(id, Access::Send, ready)?;
        if self.streams.is_send_done(id) {
            return Ok(());
        }
        let stream = streams::Relative::new(id, self.streams.local());
        let credit = queue::Entry::limit(self.peer.transport_params.as_ref(), stream);
        let Streams { state, events } = &mut self.streams;
        let (slots, tx) = (&mut state.resident, &mut state.transmit);
        let (log, map) = (&mut tx.deliveries, &mut tx.map);
        let mode = queue::Preparation::new(stream);
        let Some(entry) = target.bind(&mut map.core, slots, credit, mode)? else {
            return Ok(());
        };
        let mut slot = queue::Occupied {
            entry,
            data: &mut map.data,
        };
        slot.reset(
            log,
            &mut self.control,
            code,
            events,
            &mut self.peer.reconcile,
            sink,
            (),
        );
        Ok(())
    }

    pub(in crate::conn) fn abandon_stream<E: release::Sink>(
        &mut self,
        id: Id,
        code: crate::errors::Code,
        sink: &mut E,
    ) -> Result<(), abandon::Error> {
        if !self.can_send_streams() {
            return Err(abandon::Error::Stream(Error::NotEstablished));
        }
        let conn::Machine {
            streams,
            control,
            peer,
            ..
        } = self;
        let impact = streams
            .state
            .plan_stop(id)
            .map_err(|error| abandon::Error::Plan(error.into()))?;
        if !impact.active {
            return Ok(());
        }
        detail::Plan::try_capacity(
            detail::Slot::Send,
            impact.stream_slots,
            streams.state.transmit.map.vacancy(),
        )
        .map_err(abandon::Error::Plan)?;
        detail::Plan::try_capacity(
            detail::Slot::Resident,
            usize::from(impact.key.is_none()),
            streams.state.resident.available(),
        )
        .map_err(abandon::Error::Plan)?;
        let mut events = streams
            .events
            .try_reserve(impact.event_slots)
            .map_err(abandon::Error::Events)?;
        streams
            .state
            .try_stop(
                impact.key,
                id,
                code,
                peer.transport_params.as_ref(),
                control,
                &mut events,
                &mut peer.reconcile,
                sink,
                (),
            )
            .map_err(abandon::Error::Stream)
    }
}
