use o3::base::cell::region;

use std::mem;

use crate::wire::stream::Id;

#[repr(C)]
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Identity<'conn, const ROLE: u8>(Id, region::Identity<'conn>);

impl<'conn, const ROLE: u8> Identity<'conn, ROLE> {
    pub(in crate::conn) const fn new(brand: region::Identity<'conn>, id: Id) -> Self {
        Self(id, brand)
    }

    pub const fn get(self) -> u64 {
        self.0.get()
    }

    pub const fn id(self) -> Id {
        self.0
    }
}

/// Authority for a send half in one connection scope.
pub type Send<'conn> = Identity<'conn, 0>;

/// Authority for a receive half in one connection scope.
pub type Receive<'conn> = Identity<'conn, 1>;

/// Authority for both halves of a bidirectional stream in one scope.
pub type Bidi<'conn> = Identity<'conn, 2>;

impl<'conn> Bidi<'conn> {
    pub const fn send(self) -> Send<'conn> {
        Identity(self.0, self.1)
    }

    pub const fn receive(self) -> Receive<'conn> {
        Identity(self.0, self.1)
    }
}

const _: () = {
    assert!(mem::size_of::<Send<'static>>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Receive<'static>>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Bidi<'static>>() == mem::size_of::<u64>());
};
