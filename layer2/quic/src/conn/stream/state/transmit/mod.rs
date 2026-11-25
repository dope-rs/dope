mod commit;
pub(in crate::conn) mod log;
pub(in crate::conn) mod peer;
pub(in crate::conn) mod queue;
mod state;
mod writer;

pub(in crate::conn) use commit::{Commit, Effects};
pub(in crate::conn) use state::State;
pub(in crate::conn) use writer::Writer;

use crate::stream::release;

use o3::buffer::{self, resident::Shared};

use crate::{conn, errors, proto, stream, wire};

use conn::output::control;
use conn::stream::state::receive::recv;
use conn::stream::{Access, Error, Streams, resident, state::streams};
use proto::param;
use queue::plan;
use recv::map;
use send::admit;
use std::{convert, mem, ops};
use stream::send;
use wire::stream::{Direction, Id};

pub(in crate::conn) struct Sender<'streams, B: stream::Recv, D: buffer::raw::Segment> {
    streams: &'streams mut Streams<B, D>,
}

impl<'streams, B: stream::Recv, D: buffer::raw::Segment> Sender<'streams, B, D> {
    pub(in crate::conn) fn new(streams: &'streams mut Streams<B, D>) -> Self {
        Self { streams }
    }
}

impl<B: stream::Recv, D: buffer::raw::Segment> ops::Deref for Sender<'_, B, D> {
    type Target = Streams<B, D>;

    fn deref(&self) -> &Self::Target {
        self.streams
    }
}

impl<B: stream::Recv, D: buffer::raw::Segment> ops::DerefMut for Sender<'_, B, D> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.streams
    }
}

impl<B: stream::Recv, D: buffer::raw::Segment> Sender<'_, B, D> {
    pub(in crate::conn) fn release_all<E: release::Sink>(
        &mut self,
        cause: release::Cause,
        proof: &mut E,
    ) {
        let Streams { state, events } = &mut *self.streams;
        let transmit = &mut state.transmit;
        let result = transmit
            .map
            .try_for_each::<convert::Infallible>(|mut occupied| {
                let (released, _) =
                    occupied.stop::<E>(&mut transmit.deliveries, errors::Code::ZERO);
                released.commit(cause, events, proof);
                Ok(())
            });
        match result {
            Ok(()) => {}
            Err(never) => match never {},
        }
    }

    fn validate(&self, id: Id, access: Access, ready: bool) -> Result<(), Error> {
        if !ready {
            return Err(Error::NotEstablished);
        }
        if !self.can_access(id, access) {
            return Err(Error::InvalidStream);
        }
        Ok(())
    }

    pub(in crate::conn) fn send_bytes(
        &mut self,
        id: Id,
        data: &[u8],
        params: Option<&param::Set>,
        ready: bool,
    ) -> Result<(), Error> {
        self.validate(id, Access::Send, ready)?;
        if data.is_empty() {
            return Ok(());
        }
        if self.is_send_done(id) {
            return Err(Error::Discarded(admit::Cause::PeerRetired));
        }
        let stream = streams::Relative::new(id, self.state.local());
        let state = &mut self.streams.state;
        let (registry, transmit) = (&mut state.resident, &mut state.transmit);
        if let Some((_, mut occupied)) = transmit.map.bind(id, registry) {
            return occupied.copy(data);
        }
        if stream.is_local() {
            return Err(Error::Discarded(admit::Cause::Retired));
        }
        plan::check_copy(&mut transmit.map, data)?;
        let credit = queue::Entry::limit(params, stream);
        let Some((_, entry)) = transmit.map.core.try_prepared(
            queue::Id::new(id),
            None,
            credit,
            queue::Preparation::Create,
            registry,
        )?
        else {
            return Err(Error::Discarded(admit::Cause::Retired));
        };
        queue::Occupied { entry, data: &mut transmit.map.data }.copy(data)
    }

    pub(in crate::conn) fn try_prepare(
        &mut self,
        local: resident::Local,
        params: Option<&param::Set>,
        ready: bool,
    ) -> Result<(), resident::Error> {
        let id = local.id();
        self.validate(id, Access::Send, ready)
            .map_err(resident::Error::Stream)?;
        if self.is_send_done(id) {
            return Ok(());
        }
        let stream = streams::Relative::new(id, self.state.local());
        let credit = queue::Entry::limit(params, stream);
        let state = &mut self.streams.state;
        let (registry, transmit) = (&mut state.resident, &mut state.transmit);
        let _ = transmit
            .map
            .core
            .try_live(local, credit, queue::Preparation::new(stream), registry)?;
        Ok(())
    }

    pub(in crate::conn) fn send_fin(
        &mut self,
        id: Id,
        params: Option<&param::Set>,
        ready: bool,
    ) -> Result<(), Error> {
        self.validate(id, Access::Send, ready)?;
        if self.is_send_done(id) {
            return Ok(());
        }
        let stream = streams::Relative::new(id, self.state.local());
        let credit = queue::Entry::limit(params, stream);
        let mode = queue::Preparation::new(stream);
        let state = &mut self.streams.state;
        let (registry, transmit) = (&mut state.resident, &mut state.transmit);
        if let Some((_, entry)) = transmit.map.core.try_prepared(
            queue::Id::new(id),
            None,
            credit,
            mode,
            registry,
        )? {
            queue::Occupied { entry, data: &mut transmit.map.data }.mark_fin();
        }
        Ok(())
    }

    pub(in crate::conn) fn stop_sending(
        &mut self,
        id: Id,
        error: errors::Code,
        ready: bool,
        control: &mut control::Pending,
    ) -> Result<(), Error> {
        self.validate(id, Access::Receive, ready)?;
        if !self.streams.state.is_recv_done(id) {
            let state = &mut self.streams.state;
            let (registry, receive) = (&mut state.resident, &mut state.receive);
            let mut slots = receive.map.parts();
            let Some(mut occupied) = slots.entry(map::Id::new(id), registry).insert(registry)
            else {
                return Err(Error::Capacity);
            };
            occupied.stop(control, error);
        }
        Ok(())
    }

    /// The admitted peer count prevents reusing the final valid ID.
    pub(in crate::conn) fn open_local(
        &mut self,
        dir: Direction,
        params: Option<&param::Set>,
        ready: bool,
    ) -> Result<resident::Local, Error> {
        if !ready || params.is_none() {
            return Err(Error::NotEstablished);
        }
        let local = &self.state.local_initiated;
        let id = *dir.bind(&local.next);
        let raw = id.get();
        let opened = *dir.bind(&local.opened);
        if opened >= *dir.bind(&local.peer_max) {
            return Err(Error::PeerLimit);
        }
        if dir.bind(&local.active) >= dir.bind(&local.capacity) {
            return Err(Error::Capacity);
        }
        let active = dir
            .bind(&local.active)
            .checked_add(1)
            .ok_or(Error::Capacity)?;
        let opened = opened + 1;
        let next = Id::new(raw + 4).unwrap_or(id);
        let stream = streams::Relative::new(id, self.state.local());
        let credit = queue::Entry::limit(params, stream);
        let state = &mut self.streams.state;
        let (registry, transmit) = (&mut state.resident, &mut state.transmit);
        let Some((key, _)) = transmit.map.core.try_prepared(
            queue::Id::new(id),
            None,
            credit,
            queue::Preparation::Create,
            registry,
        )?
        else {
            return Err(Error::Capacity);
        };
        let local = &mut self.state.local_initiated;
        *dir.bind_mut(&mut local.next) = next;
        *dir.bind_mut(&mut local.opened) = opened;
        *dir.bind_mut(&mut local.active) = active;
        Ok(resident::Local::new(id, key))
    }
}

const _: () = assert!(mem::size_of::<Sender<'_, Vec<u8>, Shared<'_>>>() == mem::size_of::<usize>());
