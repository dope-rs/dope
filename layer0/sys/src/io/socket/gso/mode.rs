use o3::{base::num::bounded, buffer::bytes::bounded::MAX};
use std::{convert, num};

/// Segmentation capability and its borrowed ancillary storage.
pub trait Mode: Sized {
    type Capability: Copy;

    const CAPABILITY: Option<Self::Capability>;
    fn max_bytes(cap: Self::Capability) -> bounded::raw::U32<1, { MAX as u32 }>;
    fn segments(cap: Self::Capability) -> bounded::raw::U32<2, { u16::MAX as u32 }>;
    fn control(cap: Self::Capability, size: num::NonZero<u16>) -> Self;
    fn release(self) -> (Self::Capability, num::NonZero<u16>);
    fn bytes(&mut self) -> &[u8];
}

impl Mode for convert::Infallible {
    type Capability = Self;

    const CAPABILITY: Option<Self::Capability> = None;

    fn max_bytes(cap: Self::Capability) -> bounded::raw::U32<1, { MAX as u32 }> {
        match cap {}
    }

    fn segments(cap: Self::Capability) -> bounded::raw::U32<2, { u16::MAX as u32 }> {
        match cap {}
    }

    fn control(cap: Self::Capability, _: num::NonZero<u16>) -> Self {
        match cap {}
    }

    fn release(self) -> (Self::Capability, num::NonZero<u16>) {
        match self {}
    }

    fn bytes(&mut self) -> &[u8] {
        match *self {}
    }
}
