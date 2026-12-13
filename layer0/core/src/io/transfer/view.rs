use dope_sys::io::socket::msg::Message;
use o3::{
    base::Either,
    buffer::{self, bytes::bounded::Value},
};

use crate::io::{socket::msg::Payload, transfer};

/// Borrowed byte prefix whose length fits every backend completion ABI.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct View<'a, const NONEMPTY: bool = false>(Value<&'a [u8]>);

impl<'a> View<'a> {
    pub const fn from_prefix(bytes: Value<&'a [u8]>) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub fn prefix(bytes: &'a [u8]) -> Self {
        Self(Value::prefix(bytes))
    }
}

impl<'a> View<'a, true> {
    pub fn from_chunk(chunk: buffer::raw::Chunk<'a, { transfer::MAX_BYTES }>) -> Self {
        Self(Value::from(chunk))
    }
}

impl<'a, const NONEMPTY: bool> View<'a, NONEMPTY> {
    pub fn nonempty(self) -> Option<View<'a, true>> {
        if NONEMPTY || !self.len().is_zero() {
            Some(View(self.0))
        } else {
            None
        }
    }

    pub const fn into_prefix(self) -> Value<&'a [u8]> {
        self.0
    }

    #[must_use]
    pub const fn len(&self) -> transfer::Len {
        transfer::Len::from_bound(self.0.len())
    }

    #[must_use]
    pub const fn as_slice(&self) -> &'a [u8] {
        self.0.as_slice()
    }
}

impl<'a, const NONEMPTY: bool> Payload<'a> for View<'a, NONEMPTY> {
    fn nonzero(&self) -> Option<transfer::NonZero> {
        self.len().nonzero()
    }

    fn prepare(self) -> Either<Value<&'a [u8]>, Message<'a>> {
        Either::Left(self.0)
    }
}

const _: () = {
    assert!(std::mem::size_of::<View<'static>>() == std::mem::size_of::<&'static [u8]>());
    assert!(std::mem::size_of::<View<'static, true>>() == std::mem::size_of::<View<'static>>());
};
