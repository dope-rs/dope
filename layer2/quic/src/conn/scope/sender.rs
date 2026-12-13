use crate::{
    conn::{
        self,
        output::control,
        stream::{
            Error, SendOutcome, Streams, abandon, id, resident,
            state::{Access, Stop, transmit::emit},
        },
    },
    errors::{self, detail},
    stream::{Recv, release, send},
    wire::stream::{Direction, Id, Initiator},
};
use o3::base::cell::region::Identity;
use send::admit;

pub struct Sender<'a, 'conn, 'd, B: Recv, const TRACKED: usize, Z = ()> {
    pub(super) streams: &'a mut Streams<'d, B>,
    pub(super) control: &'a mut control::State,
    pub(super) peer: &'a mut conn::PeerState<TRACKED>,
    pub(super) ready: bool,
    pub(super) brand: Identity<'conn, 0, Z>,
}

pub(super) fn can_send<const DOMAIN: u8, B: Recv, const TRACKED: usize>(
    machine: &conn::Machine<'_, DOMAIN, B, TRACKED>,
) -> bool {
    match machine.protocol.egress.lifecycle.state {
        conn::State::Established => true,
        conn::State::Handshaking => {
            matches!(machine.peer.local, Initiator::Client)
                && machine.protocol.handshake.keys.long.early().is_some()
                && machine.peer.transport_params.is_some()
        }
        conn::State::Closing | conn::State::Draining | conn::State::Closed => false,
    }
}

impl<'a, 'conn, 'd, B: Recv, const TRACKED: usize, Z> Sender<'a, 'conn, 'd, B, TRACKED, Z> {
    pub fn open_handle(self, dir: Direction) -> Result<resident::Handle<'conn, Z>, Error> {
        let local =
            self.streams
                .open_local(dir, self.peer.transport_params.as_ref(), self.ready)?;
        let handle = resident::Handle::new(local, self.brand);
        self.peer.reconcile.insert(conn::Effects::STREAMS);
        Ok(handle)
    }

    pub fn open_bidi(self) -> Result<id::Identity<'conn, 2, Z>, Error> {
        let brand = self.brand;
        self.open_handle(Direction::Bidi)
            .map(|handle| id::Identity::new(brand, handle.id()))
    }

    pub fn open_uni(self) -> Result<id::Identity<'conn, 0, Z>, Error> {
        let brand = self.brand;
        self.open_handle(Direction::Uni)
            .map(|handle| id::Identity::new(brand, handle.id()))
    }

    pub fn send(self, stream: id::Identity<'conn, 0, Z>, data: &[u8]) -> Result<(), Error> {
        self.streams.send_bytes(
            stream.id(),
            data,
            self.peer.transport_params.as_ref(),
            self.ready,
        )?;
        self.peer.reconcile.insert(conn::Effects::STREAMS);
        Ok(())
    }

    pub fn try_send<W: send::Batch<'d>>(
        self,
        stream: id::Identity<'conn, 0, Z>,
        owner: W,
    ) -> SendOutcome<W::Rejected> {
        match self.try_submit(stream, owner) {
            admit::Outcome::Published | admit::Outcome::Discarded(_) => SendOutcome::Accepted,
            admit::Outcome::Blocked { owner } => SendOutcome::Blocked(owner),
            admit::Outcome::Failed { owner, error } => SendOutcome::Failed { owner, error },
        }
    }

    pub fn try_submit<W: send::Batch<'d>>(
        self,
        stream: id::Identity<'conn, 0, Z>,
        owner: W,
    ) -> admit::Outcome<W::Rejected, Error> {
        emit::submit::<false, false, _, _, _, _, TRACKED>(
            &mut self.streams.state,
            stream.id(),
            owner,
            self.peer,
            self.ready,
        )
    }

    pub fn finish(self, stream: id::Identity<'conn, 0, Z>) -> Result<(), Error> {
        self.streams
            .send_fin(stream.id(), self.peer.transport_params.as_ref(), self.ready)?;
        self.peer.reconcile.insert(conn::Effects::STREAMS);
        Ok(())
    }

    pub fn reset<E: release::Sink>(
        self,
        stream: id::Identity<'conn, 0, Z>,
        code: errors::Code,
        sink: &mut E,
    ) -> Result<(), Error> {
        self.streams
            .reset(stream.id(), code, sink, self.peer, self.ready, self.control)
    }

    pub fn try_write<W: send::Batch<'d>>(
        self,
        handle: resident::Handle<'conn, Z>,
        owner: W,
    ) -> admit::Outcome<W::Rejected, resident::Error> {
        emit::submit::<false, true, _, _, _, _, TRACKED>(
            &mut self.streams.state,
            handle.local(),
            owner,
            self.peer,
            self.ready,
        )
    }

    pub fn try_write_at<W: send::Batch<'d>>(
        self,
        _: resident::Owner<'conn, Z>,
        id: Id,
        key: Option<resident::Key>,
        owner: W,
    ) -> admit::Outcome<W::Rejected, resident::Error> {
        let state = &mut self.streams.state;
        if let Some(key) = key {
            return emit::submit::<true, true, _, _, _, _, TRACKED>(
                state,
                resident::Local::new(id, key),
                owner,
                self.peer,
                self.ready,
            );
        }
        if let Err(error) = Access::Send.check(id, state.local()) {
            return admit::Outcome::Failed {
                owner: owner.into(),
                error: error.into(),
            };
        }
        emit::submit::<false, false, _, _, _, _, TRACKED>(state, id, owner, self.peer, self.ready)
    }

    pub fn try_reset<E: release::Sink>(
        self,
        handle: resident::Handle<'conn, Z>,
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

    pub fn try_prepare(self, handle: resident::Handle<'conn, Z>) -> Result<(), resident::Error> {
        self.streams.try_prepare(
            handle.local(),
            self.peer.transport_params.as_ref(),
            self.ready,
        )?;
        self.peer.reconcile.insert(conn::Effects::STREAMS);
        Ok(())
    }

    pub fn stop(self, id: id::Identity<'conn, 1, Z>, code: errors::Code) -> Result<(), Error> {
        self.streams
            .stop_sending(id.id(), code, self.ready, self.control)?;
        self.peer.reconcile.insert(conn::Effects::STREAMS);
        Ok(())
    }

    pub fn try_stop(
        self,
        handle: resident::Handle<'conn, Z>,
        code: errors::Code,
    ) -> Result<(), resident::Error> {
        self.streams
            .stop_sending(handle.local(), code, self.ready, self.control)?;
        self.peer.reconcile.insert(conn::Effects::STREAMS);
        Ok(())
    }

    pub fn abandon_with<E: release::Sink>(
        self,
        stream: id::Identity<'conn, 0, Z>,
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
        if let Some(impact) = streams
            .state
            .plan_send(id, true)
            .map_err(abandon::Error::Access)?
        {
            detail::Slot::Send
                .check(
                    usize::from(impact.stream),
                    streams.state.transmit.map.vacancy(),
                )
                .map_err(abandon::Error::Capacity)?;
            detail::Slot::Resident
                .check(
                    usize::from(impact.key.is_none()),
                    streams.state.resident.available(),
                )
                .map_err(abandon::Error::Capacity)?;
            let mut events = streams
                .events
                .try_reserve(usize::from(impact.event))
                .map_err(abandon::Error::Events)?;
            Stop {
                code,
                key: impact.key,
            }
            .apply(
                id,
                &mut streams.state,
                control,
                &mut events,
                peer,
                &mut release::Bound::new(sink, ()),
            )
            .map_err(abandon::Error::Stream)?;
        }
        peer.reconcile.insert(conn::Effects::STREAMS);
        Ok(())
    }
}
