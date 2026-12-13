mod origin;
mod owner;
pub(crate) mod slot;
mod tag;

pub use origin::Origin;
pub use owner::Owner;
pub use tag::Tag;

use std::{hash, marker, num};

use o3::{
    base::{cell::region, marker::ThreadBound},
    depot::map::keyed::Grip,
};

use crate::{
    conn::{
        scope::Access,
        stream::{Row, state},
    },
    stream::Recv,
    wire::stream,
};
use state::resident::{node, table};

pub(in crate::conn::stream) const MAX_GENERATION: u32 = u32::MAX >> 1;

/// A generational coordinate in one connection's resident registry.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Key(pub(in crate::conn::stream) Grip<MAX_GENERATION>);

impl Key {
    #[doc(hidden)]
    pub const fn from_raw(raw: num::NonZero<u64>) -> Option<Self> {
        match Grip::from_raw(raw) {
            Some(key) => Some(Self(key)),
            None => None,
        }
    }

    #[doc(hidden)]
    pub const fn raw(self) -> num::NonZero<u64> {
        self.0.raw()
    }
}

/// Inert resident coordinates. The connection [`Origin`] is retained once by the owner.
#[repr(C)]
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Local {
    id: stream::Id,
    key: Key,
    thread: marker::PhantomData<ThreadBound>,
}

impl Local {
    #[doc(hidden)]
    pub const fn new(id: stream::Id, key: Key) -> Self {
        Self {
            id,
            key,
            thread: marker::PhantomData,
        }
    }

    pub const fn id(self) -> stream::Id {
        self.id
    }

    #[doc(hidden)]
    pub const fn key(self) -> Key {
        self.key
    }
}

impl From<Local> for stream::Id {
    fn from(local: Local) -> Self {
        local.id
    }
}

/// Resident stream auth branded to one lexical connection scope.
#[repr(C)]
pub struct Handle<'conn, Z = ()> {
    local: Local,
    invariant: marker::PhantomData<*mut (&'conn (), Z)>,
}

impl<Z> Clone for Handle<'_, Z> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<Z> Copy for Handle<'_, Z> {}

impl<Z> PartialEq for Handle<'_, Z> {
    fn eq(&self, other: &Self) -> bool {
        self.local == other.local
    }
}

impl<Z> Eq for Handle<'_, Z> {}

impl<Z> hash::Hash for Handle<'_, Z> {
    fn hash<H: hash::Hasher>(&self, state: &mut H) {
        self.local.hash(state);
    }
}

impl<'conn, Z> Handle<'conn, Z> {
    pub(in crate::conn) const fn new(local: Local, _: region::Identity<'conn, 0, Z>) -> Self {
        Self {
            local,
            invariant: marker::PhantomData,
        }
    }

    pub const fn id(self) -> stream::Id {
        self.local.id()
    }

    #[doc(hidden)]
    pub const fn local(self) -> Local {
        self.local
    }

    pub fn try_attach<'d, const DOMAIN: u8, B: Recv, const TRACKED: usize>(
        self,
        conn: &mut Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
    ) -> Result<Attach, Stale> {
        let mut entry = conn.machine.streams.state.resident.exact(self.local)?;
        if entry.get().binding != node::BINDING_NONE {
            return Ok(Attach::Present);
        }
        entry.get_mut().binding = node::BINDING_UNBOUND;
        Ok(Attach::Added)
    }

    pub fn try_slot<'d, const DOMAIN: u8, B: Recv, const TRACKED: usize>(
        self,
        conn: &Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
    ) -> Result<Option<u32>, Stale> {
        let node = conn.machine.streams.state.resident.try_node(self.local)?;
        Ok(match node.binding {
            node::BINDING_NONE | node::BINDING_UNBOUND => None,
            slot => Some(slot),
        })
    }

    pub fn try_bind<'d, const DOMAIN: u8, B: Recv, const TRACKED: usize>(
        self,
        conn: &mut Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
        slot: u32,
    ) -> Result<Bind, Fault> {
        if slot >= node::BINDING_UNBOUND {
            return Err(Fault::Slot { slot });
        }
        let mut entry = conn
            .machine
            .streams
            .state
            .resident
            .exact(self.local)
            .map_err(Fault::Stale)?;
        match entry.get().binding {
            node::BINDING_NONE | node::BINDING_UNBOUND => {
                entry.get_mut().binding = slot;
                Ok(Bind::Added)
            }
            actual if actual == slot => Ok(Bind::Present),
            actual => Err(Fault::Bound {
                local: self.local,
                expected: slot,
                actual,
            }),
        }
    }

    pub fn try_release<'d, const DOMAIN: u8, B: Recv, const TRACKED: usize>(
        self,
        conn: &mut Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
    ) -> Result<Release, Stale> {
        let mut entry = conn.machine.streams.state.resident.exact(self.local)?;
        let result = match entry.get().binding {
            node::BINDING_NONE => return Ok(Release::Vacant),
            node::BINDING_UNBOUND => Release::Unbound,
            slot => Release::Bound(slot),
        };
        entry.get_mut().binding = node::BINDING_NONE;
        table::retire_idle(entry);
        Ok(result)
    }
}

pub struct Bound<'a> {
    entry: Row<'a>,
}

impl<'a> Bound<'a> {
    pub fn try_new<'conn, 'd, const DOMAIN: u8, B: Recv, const TRACKED: usize, Z>(
        conn: &'a mut Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
        handle: Handle<'conn, Z>,
        slot: u32,
    ) -> Result<Self, Fault> {
        let local = handle.local();
        let entry = conn
            .machine
            .streams
            .state
            .resident
            .exact(local)
            .map_err(Fault::Stale)?;
        match entry.get().binding {
            node::BINDING_NONE => Err(Fault::Vacant(local)),
            node::BINDING_UNBOUND => Err(Fault::Unbound(local)),
            actual if actual == slot => Ok(Self { entry }),
            actual => Err(Fault::Bound {
                local,
                expected: slot,
                actual,
            }),
        }
    }

    pub fn unbind(mut self) {
        self.entry.get_mut().binding = node::BINDING_UNBOUND;
    }

    pub fn retire(mut self) {
        self.entry.get_mut().binding = node::BINDING_NONE;
        table::retire_idle(self.entry);
    }
}

/// A retained resident origin belongs to another connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Foreign {
    expected: Origin,
    found: Origin,
}

impl Foreign {
    pub(in crate::conn) const fn new(owner: Origin, found: Origin) -> Self {
        Self {
            expected: owner,
            found,
        }
    }

    pub const fn expected(self) -> Origin {
        self.expected
    }

    pub const fn found(self) -> Origin {
        self.found
    }
}

/// A retained resident coordinate no longer names its original generation.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Stale {
    local: Local,
    actual: Option<Key>,
}

impl Stale {
    pub(in crate::conn) const fn new(local: Local, actual: Option<Key>) -> Self {
        Self { local, actual }
    }

    pub const fn local(self) -> Local {
        self.local
    }

    pub const fn actual(self) -> Option<Key> {
        self.actual
    }
}

/// A recoverable failure while operating on a resident stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Stream(super::Error),
    Stale(Stale),
}

impl From<super::Error> for Error {
    fn from(error: super::Error) -> Self {
        Self::Stream(error)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Exhausted {
    pub(super) next: u64,
    pub(super) maximum: u64,
}

impl Exhausted {
    pub const fn next(self) -> u64 {
        self.next
    }

    pub const fn maximum(self) -> u64 {
        self.maximum
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Attach {
    Added,
    Present,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Bind {
    Added,
    Present,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Release {
    Vacant,
    Unbound,
    Bound(u32),
}

impl Release {
    pub const fn slot(self) -> Option<u32> {
        match self {
            Self::Vacant | Self::Unbound => None,
            Self::Bound(slot) => Some(slot),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    Stale(Stale),
    Vacant(Local),
    Unbound(Local),
    Bound {
        local: Local,
        expected: u32,
        actual: u32,
    },
    Slot {
        slot: u32,
    },
}

const _: () = assert!(size_of::<Key>() == size_of::<u64>());
const _: () = assert!(size_of::<Option<Key>>() == size_of::<u64>());
const _: () = assert!(size_of::<Local>() == 2 * size_of::<u64>());
const _: () = assert!(size_of::<Handle<'static>>() == size_of::<Local>());
const _: () = assert!(size_of::<Option<Handle<'static>>>() == size_of::<Handle<'static>>());
const _: () = assert!(size_of::<Origin>() == size_of::<u64>());
const _: () = assert!(size_of::<Owner<'static>>() == 0);
