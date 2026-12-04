#![allow(unsafe_code)]

use crate::wire::packet::long::retry::Suffix;
use o3::buffer;
use o3::buffer::bytes::bounded::{self, Value};

// SAFETY: AsMut lends the same initialized suffix; the slice cannot resize or replace it.
unsafe impl buffer::raw::Mutable for Suffix {}

/// # Safety
/// start selects the completed nonempty packet in this fully initialized allocation.
pub(crate) unsafe fn suffix(storage: Value<Vec<u8>>, start: usize) -> Value<Suffix> {
    let suffix = Suffix {
        storage: storage.into_inner(),
        start,
    };
    // SAFETY: this suffix is no longer than the same admitted Value prefix.
    Value::from_raw(unsafe { bounded::raw::Input::new(suffix) })
}
