use std::ptr::NonNull;

use dope_sys::{
    io::{reactor::read, socket::addr},
    table::{change::Id as _, registry},
};

use crate::reactor::input::{File, Key, Kind};

#[derive(Clone, Copy)]
pub struct Slot<C: read::Context> {
    pub(in crate::reactor::input) file: File<C>,
    pub(in crate::reactor::input) key: C::Key,
    pub(in crate::reactor::input) kind: Kind<(Option<NonNull<addr::Storage>>, C::Flow)>,
}

impl<C: read::Context> registry::Entry for Slot<C> {
    type Id = Key;
    type Echo = C::Key;
    type File = File<C>;
    type Family = read::Family;
    type Call = Self;

    fn id(&self) -> Key {
        Key {
            key: self.key.into(),
            kind: self.kind.tag(),
        }
    }

    fn echo(&self) -> C::Key {
        self.key
    }

    fn file(&self) -> File<C> {
        self.file
    }

    fn index(&self) -> u32 {
        self.file.slot().into()
    }

    fn family(&self) -> read::Family {
        self.kind.family()
    }

    fn operation(&self) -> Self {
        *self
    }

    fn key(id: Key) -> usize {
        id.key
    }
}

impl<C: read::Context> read::Call for Slot<C> {
    type File = File<C>;
    type Key = C::Key;

    fn file(self) -> Self::File {
        self.file
    }
    fn key(self) -> Self::Key {
        self.key
    }
    fn family(self) -> read::Family {
        self.kind.family()
    }
}

impl<C: read::Context> read::raw::Entry<C> for Slot<C> {
    fn accept(
        file: File<C>,
        key: C::Key,
        addr: Option<NonNull<addr::Storage>>,
        flow: C::Flow,
    ) -> Self {
        Self {
            file,
            key,
            kind: Kind::Accept((addr, flow)),
        }
    }

    fn recv(file: File<C>, key: C::Key) -> Self {
        Self {
            file,
            key,
            kind: Kind::Recv,
        }
    }

    fn message(file: File<C>, key: C::Key) -> Self {
        Self {
            file,
            key,
            kind: Kind::Message,
        }
    }
}
