use crate::wire::stream::Direction;

pub(in crate::conn) mod control;
pub(in crate::conn) mod credits;
pub(in crate::conn) mod input;
pub(in crate::conn) mod planner;
use crate::conn::stream::resident::slot::store::recv;
mod state;
mod update;

pub(in crate::conn) use state::{State, Status};

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::conn) struct Limits([varint::VarInt; 3]);

impl Limits {
    pub(in crate::conn) const fn new(values: [varint::VarInt; 3]) -> Self {
        Self(values)
    }

    pub(in crate::conn) const fn credit(self, stream: streams::Relative) -> varint::VarInt {
        match (stream.direction(), stream.is_local()) {
            (Direction::Uni, true) => varint::VarInt::ZERO,
            (Direction::Uni, false) => self.0[2],
            (Direction::Bidi, true) => self.0[0],
            (Direction::Bidi, false) => self.0[1],
        }
    }
}

const _: () = {
    assert!(core::mem::size_of::<Limits>() == 3 * core::mem::size_of::<varint::VarInt>());
    assert!(core::mem::align_of::<Limits>() == core::mem::align_of::<varint::VarInt>());
};

use std::mem;

use crate::conn;
use crate::conn::stream;
use crate::errors;
use crate::stream::{Capacity, Recv};
use crate::wire::stream::Id;
use crate::wire::varint;
use conn::stream::{Error, Streams, resident, state::streams};
use recv::map;

/// The single unbranded receive kernel used by the branded public API.
#[repr(transparent)]
pub(in crate::conn) struct Receive<'conn, 'd, const DOMAIN: u8, B: Recv> {
    connection: &'conn mut conn::Machine<'d, DOMAIN, B>,
}

impl<'conn, 'd, const DOMAIN: u8, B: Recv> Receive<'conn, 'd, DOMAIN, B> {
    pub(in crate::conn) fn new(conn: &'conn mut conn::Machine<'d, DOMAIN, B>) -> Self {
        Self { connection: conn }
    }

    pub(in crate::conn::stream) fn finish<const CONNECTION: bool>(
        &mut self,
        free: u64,
        retired: Option<Id>,
    ) {
        let ctrl = &mut self.connection.control;
        let state = &mut self.connection.streams.state;
        if CONNECTION && free != 0 {
            state.receive.connection_window.release(free);
        }
        if let Some(id) = retired {
            state.close_recv(id, ctrl);
        }
    }

    pub(in crate::conn) fn recv(&mut self, id: Id, dst: &mut Vec<u8>) -> Result<usize, Capacity> {
        if self.connection.is_closing() {
            return Ok(0);
        }
        let ctrl = &mut self.connection.control;
        let Streams { state, events } = &mut self.connection.streams;
        let local = state.local();
        let base = state
            .receive
            .initial_stream_data
            .credit(streams::Relative::new(id, local));
        let mut slots = state.receive.map.parts();
        let map::Slot::Occupied(mut slot) = slots.entry(map::Id::new(id), &state.resident) else {
            return Ok(0);
        };
        let value = slot.borrow().read(dst);
        let free = match &value {
            Ok(count) => *count as u64,
            Err(_) => 0,
        };
        let retired = slot.finish(base, free, ctrl, &mut state.resident, events);
        self.finish::<true>(free, retired);
        value
    }

    pub(in crate::conn) fn recv_owned(&mut self, id: Id) -> Result<Option<Vec<u8>>, Capacity> {
        if self.connection.is_closing() {
            return Ok(None);
        }
        let ctrl = &mut self.connection.control;
        let Streams { state, events } = &mut self.connection.streams;
        let local = state.local();
        let base = state
            .receive
            .initial_stream_data
            .credit(streams::Relative::new(id, local));
        let mut slots = state.receive.map.parts();
        let map::Slot::Occupied(mut slot) = slots.entry(map::Id::new(id), &state.resident) else {
            return Ok(None);
        };
        let value = slot.borrow().read_owned();
        let free = match &value {
            Ok(Some(bytes)) => bytes.len() as u64,
            Ok(None) | Err(_) => 0,
        };
        let retired = slot.finish(base, free, ctrl, &mut state.resident, events);
        self.finish::<true>(free, retired);
        value
    }

    pub(in crate::conn) fn recv_buffer(&mut self, id: Id) -> Option<B> {
        if self.connection.is_closing() {
            return None;
        }
        let ctrl = &mut self.connection.control;
        let Streams { state, events } = &mut self.connection.streams;
        let local = state.local();
        let base = state
            .receive
            .initial_stream_data
            .credit(streams::Relative::new(id, local));
        let mut slots = state.receive.map.parts();
        let map::Slot::Occupied(mut slot) = slots.entry(map::Id::new(id), &state.resident) else {
            return None;
        };
        let (value, free) = match slot.borrow().read_buffer() {
            Some((buffer, count)) => (Some(buffer), count as u64),
            None => (None, 0),
        };
        let retired = slot.finish(base, free, ctrl, &mut state.resident, events);
        self.finish::<true>(free, retired);
        value
    }

    pub(in crate::conn) fn hold_parts(&mut self, id: Id) -> (Option<map::Held<B>>, bool) {
        if self.connection.is_closing() {
            return (None, false);
        }
        let value;
        let retired = {
            let ctrl = &mut self.connection.control;
            let Streams { state, events } = &mut self.connection.streams;
            let stream::State {
                resident: table,
                receive: recv,
                ..
            } = state;
            let mut slots = recv.map.parts();
            let map::Slot::Occupied(mut slot) = slots.entry(map::Id::new(id), table) else {
                return (None, false);
            };
            value = slot.hold();
            if value.0.is_none() && value.1 {
                slot.finish(varint::VarInt::ZERO, 0, ctrl, table, events)
            } else {
                None
            }
        };
        self.finish::<false>(0, retired);
        value
    }

    pub(in crate::conn) fn try_hold(
        &mut self,
        local: resident::Local,
    ) -> Result<(Option<map::Held<B>>, bool), resident::Stale> {
        let closing = self.connection.is_closing();
        let value;
        let retired = {
            let ctrl = &mut self.connection.control;
            let Streams { state, events } = &mut self.connection.streams;
            let stream::State {
                resident: table,
                receive: recv,
                ..
            } = state;
            let mut slots = recv.map.parts();
            let slot = slots.try_prepared(local, table)?;
            if closing {
                return Ok((None, false));
            }
            let map::Slot::Occupied(mut slot) = slot else {
                return Ok((None, false));
            };
            value = slot.hold();
            if value.0.is_none() && value.1 {
                slot.finish(varint::VarInt::ZERO, 0, ctrl, table, events)
            } else {
                None
            }
        };
        self.finish::<false>(0, retired);
        Ok(value)
    }

    pub(in crate::conn) fn stop(&mut self, id: Id, code: errors::Code) -> Result<(), Error> {
        let avail = self.connection.can_send_streams();
        self.connection
            .streams
            .stop_sending(id, code, avail, &mut self.connection.control)
    }

    pub(in crate::conn) fn try_stop(
        &mut self,
        local: resident::Local,
        code: errors::Code,
    ) -> Result<(), resident::Error> {
        let id = self
            .connection
            .streams
            .state
            .resident
            .try_id(local)
            .map_err(resident::Error::Stale)?;
        self.stop(id, code).map_err(resident::Error::Stream)
    }
}

const _: () = {
    assert!(mem::size_of::<Receive<'_, '_, 0, Vec<u8>>>() == mem::size_of::<usize>());
    assert!(mem::align_of::<Receive<'_, '_, 0, Vec<u8>>>() == mem::align_of::<usize>());
    assert!(usize::BITS <= u64::BITS);
};
