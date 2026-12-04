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

impl<'conn> Identity<'conn, 2> {
    pub const fn send(self) -> Identity<'conn, 0> {
        Identity(self.0, self.1)
    }

    pub const fn receive(self) -> Identity<'conn, 1> {
        Identity(self.0, self.1)
    }
}

const _: () = {
    assert!(mem::size_of::<Identity<'static, 0>>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Identity<'static, 1>>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Identity<'static, 2>>() == mem::size_of::<u64>());
};
