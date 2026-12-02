use crate::conn::stream::recv::credit;
use crate::conn::stream::resident::slot::store::recv::map::{Handle, Occupied};
use crate::conn::stream::state::streams;
use crate::conn::stream::{State, Streams};
use crate::conn::{self, scope::Access};
use crate::stream::Recv;
use o3::depot;
use std::num::NonZero;

/// The delivered owner and the occupied epoch charged for its bytes.
pub(in crate::conn) struct Held<B: Recv> {
    pub(super) buffer: B,
    pub(super) handle: Handle,
    pub(super) bytes: usize,
}

impl<B: Recv> Held<B> {
    pub(in crate::conn) fn into_parts(self) -> (B, Credit) {
        (
            self.buffer,
            Credit {
                handle: self.handle,
                bytes: self.bytes,
            },
        )
    }

    pub(in crate::conn) const fn len(&self) -> usize {
        self.bytes
    }
}

impl<B: Recv> AsRef<[u8]> for Held<B> {
    fn as_ref(&self) -> &[u8] {
        self.buffer.as_ref()
    }
}

/// An affine balance derived only from a delivered owner or an existing balance.
#[derive(Debug)]
pub(in crate::conn) struct Credit {
    handle: Handle,
    bytes: usize,
}

impl Credit {
    pub(in crate::conn) const fn len(&self) -> usize {
        self.bytes
    }

    pub(in crate::conn) fn take_prefix(&mut self, bytes: NonZero<usize>) -> Option<Self> {
        let bytes = bytes.get();
        let remain = self.bytes.checked_sub(bytes)?;
        self.bytes = remain;
        Some(Self {
            handle: self.handle,
            bytes,
        })
    }

    pub(in crate::conn) fn try_merge(&mut self, other: Self) -> Result<(), Self> {
        self.try_admit(other).map(Merge::commit)
    }

    pub(in crate::conn) fn try_admit(&mut self, incoming: Self) -> Result<Merge<'_>, Self> {
        if self.handle != incoming.handle {
            return Err(incoming);
        }
        let Some(bytes) = self.bytes.checked_add(incoming.bytes) else {
            return Err(incoming);
        };
        Ok(Merge {
            target: self,
            incoming,
            bytes,
        })
    }
}

/// The original target and incoming reservation remain owned until commitment.
pub(in crate::conn) struct Merge<'target> {
    target: &'target mut Credit,
    incoming: Credit,
    bytes: usize,
}

impl Merge<'_> {
    pub(in crate::conn) const fn incoming_len(&self) -> usize {
        self.incoming.len()
    }

    pub(in crate::conn) fn into_input(self) -> Credit {
        self.incoming
    }

    pub(in crate::conn) fn commit(self) {
        self.target.bytes = self.bytes;
    }
}

fn settle<'conn, 'd, const DOMAIN: u8, B: Recv, const TRACKED: usize, const CONNECTION: bool, K>(
    access: &mut Access<'conn, 'd, DOMAIN, B, TRACKED>,
    credit: credit::Credit<'conn, K>,
) {
    let credit = credit.credit;
    if let Some(bytes) = NonZero::new(credit.bytes) {
        let conn = &mut access.machine;
        let ctrl = &mut conn.control;
        let Streams { state, events } = &mut conn.streams;
        let local = state.local();
        let State {
            resident: table,
            receive: recv,
            ..
        } = state;
        let starts = recv.initial_stream_data;
        let map = &mut recv.map;
        // SAFETY: Access and credit retain the same invariant connection brand.
        // This positive debt prevents the original occupied epoch's reclamation.
        let entry =
            unsafe { depot::raw::Project::project(&mut map.core, *credit.handle.0.value()) };
        let slot = Occupied {
            entry,
            arena: &map.ranges,
        };
        let id = slot.id();
        let base = starts.credit(streams::Relative::new(id, local));
        let free = bytes.get() as u64;
        let retired = slot.finish(base, free, ctrl, table, events);
        state.finish_receive::<CONNECTION>(free, retired, ctrl);
    }
    access.machine.mark(conn::Effects::STREAMS);
}

impl<'conn> credit::Credit<'conn> {
    pub fn release<'d, const DOMAIN: u8, B: Recv, const TRACKED: usize>(
        self,
        access: &mut Access<'conn, 'd, DOMAIN, B, TRACKED>,
    ) {
        settle::<DOMAIN, B, TRACKED, true, _>(access, self);
    }
}

impl<'conn> credit::Credit<'conn, credit::Local> {
    pub fn release<'d, const DOMAIN: u8, B: Recv, const TRACKED: usize>(
        self,
        access: &mut Access<'conn, 'd, DOMAIN, B, TRACKED>,
    ) {
        settle::<DOMAIN, B, TRACKED, false, _>(access, self);
    }
}
