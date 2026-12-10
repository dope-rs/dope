use crate::io::reactor::ready::{Driver, Key, delivery::Decoded};

pub trait Decode: Driver {
    /// # Safety
    /// The value was returned by this driver's registered kernel queue.
    unsafe fn decode(raw: usize) -> Decoded<Key<Self>>;
}
