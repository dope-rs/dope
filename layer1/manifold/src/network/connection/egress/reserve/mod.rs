pub mod demand;
pub mod error;
pub mod exact;
pub(crate) mod geometry;

pub use demand::Capacity;
pub use geometry::{Geometry, Prefix};

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u32)]
pub enum Entries {
    Zero,
    One,
    Two,
}

impl Entries {
    pub(crate) const fn into_credit(self) -> dope_net::link::egress::Entries {
        dope_net::link::egress::Entries::new(self as u32)
    }
}

const _: () = assert!(std::mem::size_of::<Entries>() == std::mem::size_of::<u32>());
