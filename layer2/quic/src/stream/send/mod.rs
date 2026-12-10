//! Retransmittable stream storage tied to its retained owner lifetime.

use std::{convert::Infallible, mem::MaybeUninit, num::NonZero};

use o3::buffer::{
    self, hold, segments,
    storage::{self, inline},
    write::consume,
};

pub mod admit;
mod copied;
pub mod raw;
pub use copied::Copied;

/// Absolute capacity of a connection's stream send queue.
pub struct Limit {
    pub(crate) wire: NonZero<usize>,
    pub(crate) resident: NonZero<usize>,
    pub(crate) segments: NonZero<usize>,
}

impl Limit {
    pub const fn fits(&self, charge: crate::stream::Charge) -> bool {
        charge.wire_bytes <= self.wire.get()
            && charge.resident_bytes <= self.resident.get()
            && charge.segments <= self.segments.get()
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum Boundary {
    #[default]
    More,
    End,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Overflow {
    Wire { left: usize, right: usize },
    Resident { left: usize, right: usize },
}

impl From<Infallible> for Overflow {
    fn from(error: Infallible) -> Self {
        match error {}
    }
}

const _: () = {
    assert!(size_of::<Boundary>() == size_of::<bool>());
    assert!(align_of::<Boundary>() == align_of::<bool>());
};

/// Retransmittable stream storage with exact retained-owner lifetime.
pub enum Buffer<'d> {
    Inline(inline::Bytes),
    /// Connection-owned allocation eligible for internal cache recycling.
    #[doc(hidden)]
    Copied(Copied),
    Owned(Vec<u8>),
    Allocated(storage::Owned),
    Complete(storage::Exact),
    Retained(segments::raw::Data<'d, (), Infallible>),
}

impl Buffer<'_> {
    pub fn inline(bytes: &[u8]) -> Result<Self, consume::Error> {
        inline::Bytes::from_slice(bytes).map(Self::Inline)
    }

    pub fn write_inline(slot: &mut MaybeUninit<Self>, input: &inline::Bytes) {
        let output = Self::init_inline(slot);
        *output = *input;
    }

    pub fn init_inline(slot: &mut MaybeUninit<Self>) -> &mut inline::Bytes {
        let Self::Inline(output) = slot.write(Self::Inline(inline::Bytes::new())) else {
            unreachable!("inline");
        };
        output
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Inline(bytes) => bytes.len(),
            Self::Copied(bytes) => bytes.as_slice().len(),
            Self::Owned(bytes) => bytes.len(),
            Self::Allocated(bytes) => bytes.len(),
            Self::Complete(bytes) => buffer::Residency::resident(bytes),
            Self::Retained(bytes) => bytes.len().get(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn segments(&self) -> usize {
        match self {
            Self::Retained(source) => source.count().get() as usize,
            _ => usize::from(!self.is_empty()),
        }
    }

    pub fn resident(&self) -> usize {
        match self {
            Self::Inline(_) => 0,
            Self::Copied(bytes) => bytes.resident(),
            Self::Owned(bytes) => bytes.capacity(),
            Self::Allocated(bytes) => bytes.capacity(),
            Self::Complete(bytes) => buffer::Residency::resident(bytes),
            Self::Retained(bytes) => buffer::Residency::resident(bytes),
        }
    }
}

impl<'d> From<segments::raw::Data<'d, (), Infallible>> for Buffer<'d> {
    fn from(body: segments::raw::Data<'d, (), Infallible>) -> Self {
        Self::Retained(body)
    }
}

impl From<storage::Owned> for Buffer<'_> {
    fn from(body: storage::Owned) -> Self {
        Self::Allocated(body)
    }
}

impl From<storage::Exact> for Buffer<'_> {
    fn from(body: storage::Exact) -> Self {
        Self::Complete(body)
    }
}

impl Buffer<'_> {
    pub fn write_charge<'out>(
        &self,
        out: &'out mut MaybeUninit<hold::Charge>,
    ) -> &'out mut hold::Charge {
        use hold::Charge;
        let charge = match self {
            Self::Inline(_) => Charge::default(),
            Self::Copied(body) => Charge::from_owner(body.as_slice().len(), body.resident()),
            Self::Owned(body) => Charge::from_owner(body.len(), body.capacity()),
            Self::Allocated(body) => Charge::from_owner(body.len(), body.capacity()),
            Self::Complete(body) => {
                let resident = buffer::Residency::resident(body);
                Charge::from_owner(resident, resident)
            }
            Self::Retained(body) => return body.write_charge(out),
        };
        out.write(charge)
    }
}

const _: () = assert!(size_of::<Option<Buffer<'static>>>() == size_of::<Buffer<'static>>());
