use crate::codec;
use dope_manifold::io;

mod cap;
mod come;
mod credit;
mod flow;
mod go;
mod table;

pub(crate) use cap::Cap;
pub(crate) use come::Come;
pub(crate) use credit::Credit;
pub use flow::Flow;
pub(crate) use go::Go;
pub(crate) use table::Table;

/// the datagram that brings bytes, and who sent it
pub(crate) type Came<'a, 'w, 'd> = (&'a io::Input<'w>, &'a io::Seen<'a, 'd>);

/// the peer's next stream, not yet counted: finish it at once or give it a slot
#[must_use]
pub(crate) struct First<'t> {
    next: &'t mut u64,
    total: &'t mut u64,
    slots: &'t mut [u64],
    id: Id,
}

impl First<'_> {
    pub(crate) fn over(self) {
        *self.next += 1;
        *self.total += 1;
    }

    pub(crate) fn stay(self, at: usize) {
        *self.next += 1;
        self.slots[at] = self.id.into();
    }
}

/// who opened the stream or connection
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Side {
    Client,
    Server,
}

/// bidirectional or unidirectional
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Dir {
    Bi,
    Uni,
}

/// a stream ID: side, direction and index (RFC 9000, 2.1)
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Id(codec::Varint);

impl Id {
    pub(crate) const MOST: u64 = 1 << 60;

    pub const fn new(side: Side, dir: Dir, index: u64) -> Option<Self> {
        if index >= Self::MOST {
            return None;
        }
        match codec::Varint::new(index << 2 | (dir as u64) << 1 | side as u64) {
            Some(number) => Some(Self(number)),
            None => None,
        }
    }

    pub const fn index(self) -> u64 {
        self.0.get() >> 2
    }

    pub const fn side(self) -> Side {
        if self.0.get() & 1 == 0 {
            Side::Client
        } else {
            Side::Server
        }
    }

    pub const fn dir(self) -> Dir {
        if self.0.get() & 2 == 0 {
            Dir::Bi
        } else {
            Dir::Uni
        }
    }
}

impl From<codec::Varint> for Id {
    fn from(value: codec::Varint) -> Self {
        Self(value)
    }
}

impl From<Id> for codec::Varint {
    fn from(id: Id) -> Self {
        id.0
    }
}

impl From<Id> for u64 {
    fn from(id: Id) -> Self {
        id.0.get()
    }
}

/// what a received piece adds
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum News {
    Old,
    Next { skip: usize },
    Later,
}

/// state of our sending side
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum End {
    Open,
    Last,
    Over,
    Cut(u64),
}

/// the stream a frame refers to
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Heard {
    Slot(usize),
    /// lowest index this frame opens
    New(u64),
    Old,
}
