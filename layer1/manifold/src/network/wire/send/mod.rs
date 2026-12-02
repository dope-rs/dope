use dope_core::{
    driver::{retained::flight, route::kind},
    io::transfer,
};
use o3::mem::slot;

pub use crate::network::connection::slot::transmit::outcome::{Handoff, Progress};
pub use sources::plain::Plain;

pub mod progress;
pub mod raw;
pub mod reclaim;
mod sources;

pub trait Consume: Store {
    fn consume_max(&mut self, max: transfer::Len);
}

pub trait Store: Sized {
    fn as_slice(&self) -> &[u8];
    fn release(storage: slot::Occupied<'_, Self>) -> Availability;
}

impl Store for () {
    fn as_slice(&self) -> &[u8] {
        &[]
    }
    fn release(_: slot::Occupied<'_, Self>) -> Availability {
        Availability::Unchanged
    }
}

#[derive(Clone, Copy, Default)]
pub struct Empty;

pub trait Source<'a>: raw::Payload<'a> + sources::Shape<'a> {
    const VECTORED: bool;
    fn bytes(&self) -> transfer::Len;
    fn is_empty(&self) -> bool {
        self.bytes().is_zero()
    }
}

#[must_use]
#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Availability {
    Unchanged = 0,
    Released = 1 << 1,
}

pub struct Submitted<'d> {
    pub bytes: transfer::NonZero,
    pub flight: flight::Flight<'d, kind::Send>,
}
