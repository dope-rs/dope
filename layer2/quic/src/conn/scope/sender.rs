use crate::{
    conn::{
        self,
        output::control,
        stream::{Error, SendOutcome, Streams, abandon, id, resident},
    },
    errors::{self, detail},
    stream::{Recv, release, send},
    wire::stream::{Direction, Initiator},
};
use o3::base::cell::region::Identity;
use send::admit;

pub struct Sender<'a, 'conn, 'd, B: Recv, const TRACKED: usize> {
    pub(super) streams: &'a mut Streams<'d, B>,
    pub(super) control: &'a mut control::State,
    pub(super) peer: &'a mut conn::PeerState<TRACKED>,
    pub(super) ready: bool,
    pub(super) brand: Identity<'conn>,
}

pub(super) fn can_send<const DOMAIN: u8, B: Recv, const TRACKED: usize>(
    machine: &conn::Machine<'_, DOMAIN, B, TRACKED>,
) -> bool {
    match machine.egress.lifecycle.state {
        conn::State::Established => true,
        conn::State::Handshaking => {
            matches!(machine.peer.local, Initiator::Client)
                && machine.handshake.keys.long.early().is_some()
                && machine.peer.transport_params.is_some()
        }
        conn::State::Closing | conn::State::Draining | conn::State::Closed => false,
    }
}

impl<'a, 'conn, 'd, B: Recv, const TRACKED: usize> Sender<'a, 'conn, 'd, B, TRACKED> {
    pub fn open_handle(self, dir: Direction) -> Result<resident::Handle<'conn>, Error> {
        let local =
            self.streams
                .open_local(dir, self.peer.transport_params.as_ref(), self.ready)?;
        let handle = resident::Handle::new(local);
        self.peer.reconcile.insert(conn::Effects::STREAMS);
        Ok(handle)
    }

    pub fn open_bidi(self) -> Result<id::Identity<'conn, 2>, Error> {
        let brand = self.brand;
        self.open_handle(Direction::Bidi)
            .map(|handle| id::Identity::new(brand, handle.id()))
    }

    pub fn open_uni(self) -> Result<id::Identity<'conn, 0>, Error> {
        let brand = self.brand;
        self.open_handle(Direction::Uni)
            .map(|handle| id::Identity::new(brand, handle.id()))
    }

    pub fn send(self, stream: id::Identity<'conn, 0>, data: &[u8]) -> Result<(), Error> {
        self.streams.send_bytes(
            stream.id(),
            data,
            self.peer.transport_params.as_ref(),
            self.ready,
        )?;
        self.peer.reconcile.insert(conn::Effects::STREAMS);
        Ok(())
    }

    pub fn try_send<W: send::raw::Batch<'d>>(
        self,
        stream: id::Identity<'conn, 0>,
        owner: W,
    ) -> SendOutcome<W> {
        match self.try_admit(stream, owner) {
            admit::Outcome::Admitted(admitted) => {
                admitted.commit();
                SendOutcome::Accepted
            }
            admit::Outcome::Discarded(discard) => {
                discard.commit();
                SendOutcome::Accepted
            }
            admit::Outcome::Blocked { owner } => SendOutcome::Blocked(owner),
            admit::Outcome::Failed { owner, error } => SendOutcome::Failed { owner, error },
        }
    }

    pub fn try_admit<W: send::raw::Batch<'d>>(
        self,
        stream: id::Identity<'conn, 0>,
        owner: W,
    ) -> admit::Outcome<'a, 'd, W, Error, TRACKED> {
        self.streams
            .prepare(stream.id(), owner, self.peer, self.ready)
    }

    pub fn finish(self, stream: id::Identity<'conn, 0>) -> Result<(), Error> {
        self.streams
            .send_fin(stream.id(), self.peer.transport_params.as_ref(), self.ready)?;
        self.peer.reconcile.insert(conn::Effects::STREAMS);
        Ok(())
    }

    pub fn reset<E: release::Sink>(
        self,
        stream: id::Identity<'conn, 0>,
        code: errors::Code,
        sink: &mut E,
    ) -> Result<(), Error> {
        self.streams
            .reset(stream.id(), code, sink, self.peer, self.ready, self.control)
    }

    pub fn try_write<W: send::raw::Batch<'d>>(
        self,
        handle: resident::Handle<'conn>,
        owner: W,
    ) -> admit::Outcome<'a, 'd, W, resident::Error, TRACKED> {
        self.streams
            .prepare(handle.local(), owner, self.peer, self.ready)
    }

    pub fn try_reset<E: release::Sink>(
        self,
        handle: resident::Handle<'conn>,
        code: errors::Code,
        proof: &mut E,
    ) -> Result<(), resident::Error> {
        self.streams.reset(
            handle.local(),
            code,
            proof,
            self.peer,
            self.ready,
            self.control,
        )
    }

    pub fn try_prepare(self, handle: resident::Handle<'conn>) -> Result<(), resident::Error> {
        self.streams.try_prepare(
            handle.local(),
            self.peer.transport_params.as_ref(),
            self.ready,
        )?;
        self.peer.reconcile.insert(conn::Effects::STREAMS);
        Ok(())
    }

    pub fn stop(self, id: id::Identity<'conn, 1>, code: errors::Code) -> Result<(), Error> {
        self.streams
            .stop_sending(id.id(), code, self.ready, self.control)?;
        self.peer.reconcile.insert(conn::Effects::STREAMS);
        Ok(())
    }

    pub fn try_stop(
        self,
        handle: resident::Handle<'conn>,
        code: errors::Code,
    ) -> Result<(), resident::Error> {
        let id = self
            .streams
            .state
            .resident
            .try_id(handle.local())
            .map_err(resident::Error::Stale)?;
        let id = id::Identity::new(self.brand, id);
        self.stop(id, code).map_err(resident::Error::Stream)
    }

    pub fn abandon_with<E: release::Sink>(
        self,
        stream: id::Identity<'conn, 0>,
        code: errors::Code,
        sink: &mut E,
    ) -> Result<(), abandon::Error> {
        if !self.ready {
            return Err(abandon::Error::Stream(Error::NotEstablished));
        }
        let id = stream.id();
        let Self {
            streams,
            control,
            peer,
            ..
        } = self;
        let impact = streams
            .state
            .plan_stop(id)
            .map_err(|error| abandon::Error::Plan(error.into()))?;
        if impact.active {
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
                .map_err(abandon::Error::Stream)?;
        }
        peer.reconcile.insert(conn::Effects::STREAMS);
        Ok(())
    }
}
