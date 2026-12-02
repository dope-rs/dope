mod commit;
pub(in crate::conn) mod log;
pub(in crate::conn) mod peer;
pub(in crate::conn) mod queue;
mod state;
mod writer;

pub(in crate::conn) use state::State;

use crate::stream::release;

use crate::{conn, errors, proto, stream, wire};

use conn::output::control;
use conn::stream::resident::slot::store::recv;
use conn::stream::{Access, Error, Streams, resident, state::streams};
use proto::param;
use queue::plan;
use recv::map;
use send::admit;
use stream::send;
use wire::stream::{Direction, Id};

impl<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>
    conn::Machine<'d, DOMAIN, B, TRACKED>
{
    pub(crate) fn cancel_application<I: Copy, E: release::Sink<I>>(
        &mut self,
        proof: &mut E,
        identity: I,
    ) {
        let Streams { state, events } = &mut self.streams;
        let transmit = &mut state.transmit;
        for index in (0..transmit.map.core.slot_count()).rev() {
            let Some(entry) = transmit.map.core.bind_at(index) else {
                continue;
            };
            queue::Occupied {
                entry,
                data: &mut transmit.map.data,
            }
            .close(
                &mut transmit.deliveries,
                release::Cause::Closed,
                events,
                &mut self.peer.reconcile,
                proof,
                identity,
            );
        }
    }
}

impl<'d, B: stream::Recv> Streams<'d, B> {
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
        let state = &mut self.state;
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
        queue::Occupied {
            entry,
            data: &mut transmit.map.data,
        }
        .copy(data)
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
        let state = &mut self.state;
        let (registry, transmit) = (&mut state.resident, &mut state.transmit);
        let _ =
            transmit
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
        let state = &mut self.state;
        let (registry, transmit) = (&mut state.resident, &mut state.transmit);
        if let Some((_, entry)) =
            transmit
                .map
                .core
                .try_prepared(queue::Id::new(id), None, credit, mode, registry)?
        {
            queue::Occupied {
                entry,
                data: &mut transmit.map.data,
            }
            .mark_fin();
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
        if !self.state.is_recv_done(id) {
            let state = &mut self.state;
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
        let state = &mut self.state;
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

struct Prepared<'source, 'd> {
    cursor: &'source mut queue::Cursor,
    chunks: o3::depot::queue::pool::View<'source, crate::stream::outbound::chunk::Node<'d>>,
    range: crate::stream::outbound::Range,
    start: u64,
}

// SAFETY: the only issuers are the original Entry's fresh prefix and the
// same State's active journal node after its owner-generation lookup.
// Their exclusive loan retains the exact initialized lane until this write.
unsafe impl o3::buffer::raw::Initializer for Prepared<'_, '_> {
    fn len(&self) -> usize {
        self.range.len_usize()
    }

    unsafe fn initialize(self, target: &mut [std::mem::MaybeUninit<u8>]) {
        use crate::stream::outbound::chunk;
        use o3::buffer::{raw::Chunks as _, segments::scatter};
        use o3::depot::{index::Initialized, raw::Proof};

        let length = target.len();
        let mut left = length;
        if left == 0 {
            return;
        }
        let mut target = target.as_mut_ptr();
        let offset = self.range.offset();
        let (mut nodes, mut start) = match self.cursor.index {
            Some(index) if self.cursor.start <= offset => {
                // SAFETY: the original cursor still names a member of this lane.
                let nodes =
                    unsafe { Proof::<_, Initialized<()>>::new((self.chunks, index)) }.into();
                (nodes, self.cursor.start)
            }
            _ => (self.chunks.iter(), self.start),
        };
        let mut skip = (offset - start) as usize;
        while let Some((index, segment)) = nodes.next_entry() {
            let len = segment.len();
            if skip >= len {
                skip -= len;
                start += len as u64;
                continue;
            }
            let first = left == length;
            if first && self.cursor.index != Some(index) {
                self.cursor.segments = scatter::raw::Position::new();
                self.cursor.index = Some(index);
                self.cursor.start = start;
            }
            let take = left.min(len - skip);
            let bytes = match segment {
                chunk::Node::Inline(bytes) => Some(bytes.as_ref()),
                chunk::Node::Copied(bytes) => Some(bytes.as_slice()),
                chunk::Node::Owned(bytes) => Some(bytes.as_slice()),
                chunk::Node::Allocated(bytes) => Some(bytes.as_ref()),
                chunk::Node::Complete(bytes) => Some(bytes.as_ref()),
                chunk::Node::Retained(source) => {
                    // SAFETY: this source retains the original rebased checkpoint.
                    let mut cursor = if first {
                        unsafe { source.resume(&mut self.cursor.segments, skip) }
                    } else {
                        source.chunks()
                    };
                    for bytes in scatter::Take::<_>::new(&mut cursor, take) {
                        let bytes = bytes.bytes();
                        // SAFETY: the admitted destination and selected source
                        // retain disjoint initialized intervals of this exact length.
                        unsafe {
                            std::ptr::copy_nonoverlapping(
                                bytes.as_ptr(),
                                target.cast(),
                                bytes.len(),
                            );
                            target = target.add(bytes.len());
                        }
                    }
                    None
                }
            };
            if let Some(bytes) = bytes {
                // SAFETY: skip < len and take <= len - skip; the original Node
                // owns this initialized interval and the target admits all remaining bytes.
                unsafe {
                    std::ptr::copy_nonoverlapping(bytes.as_ptr().add(skip), target.cast(), take);
                    target = target.add(take);
                }
            }
            left -= take;
            if left == 0 {
                return;
            }
            skip = 0;
            start += len as u64;
        }
    }
}

impl Prepared<'_, '_> {
    /// The same packet issuer admitted the header and this source interval.
    unsafe fn write<W: control::encode::Transaction>(
        self,
        id: Id,
        out: &mut W,
    ) -> Result<(), W::ExactError> {
        // SAFETY: the original fresh or active journal range retains its
        // source, and its complete wire length fits this unchanged packet suffix.
        unsafe {
            wire::frame::write_stream(out, id, self.range)?;
            if self.range.len() != 0 {
                out.initialize(self)?;
            }
        }
        Ok(())
    }
}
