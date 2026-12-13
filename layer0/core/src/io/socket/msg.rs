use std::{io, mem::MaybeUninit, ops::ControlFlow};

use dope_sys::io::socket::{
    self,
    msg::{Header, Message},
};
use o3::{
    base::Either,
    buffer::{self, bytes::bounded::Value, segments::scatter},
};

use crate::{
    Backend,
    io::{socket::Sealed, transfer},
};

/// Maximum number of scatter/gather entries accepted by one socket message.
pub const MAX_IOVECS: usize = <Backend as socket::Socket>::MAX_IOVECS;

/// Address-stable storage for a send's header and positive native extents.
pub struct Storage<const N: usize> {
    extents: scatter::Storage<N>,
    header: MaybeUninit<Header>,
}

impl<const N: usize> Default for Storage<N> {
    fn default() -> Self {
        Self {
            extents: scatter::Storage::default(),
            header: MaybeUninit::uninit(),
        }
    }
}

impl<const N: usize> Storage<N> {
    pub fn prefix(&mut self, limit: transfer::Len) -> Prefix<'_, N> {
        const { assert!(N <= MAX_IOVECS) };
        Prefix {
            extents: self.extents.prefix(limit.into()),
            header: &mut self.header,
        }
    }
}

/// One initialized prefix, with its exclusive storage and remaining transfer budget.
pub struct Prefix<'a, const N: usize> {
    extents: scatter::Prefix<'a, N>,
    header: &'a mut MaybeUninit<Header>,
}

impl<'a, const N: usize> Prefix<'a, N> {
    pub const fn left(&self) -> transfer::Len {
        transfer::Len::from_bound(self.extents.left())
    }

    pub fn append<'d: 'a>(&mut self, mut cursor: impl buffer::raw::Scatter<'d>) -> ControlFlow<()> {
        self.extents.append(&mut cursor)
    }

    pub fn body<'d: 'a>(
        &mut self,
        mut cursor: impl buffer::raw::Scatter<'d>,
        direct: bool,
    ) -> Option<transfer::View<'a, true>> {
        self.extents
            .body(&mut cursor, direct)
            .map(transfer::View::from_chunk)
    }

    pub fn finish(self) -> Vectored<'a, N> {
        Vectored {
            extents: self.extents.finish(),
            header: self.header,
        }
    }
}

/// The initialized extents and admitted byte total of one retained native send.
pub struct Vectored<'a, const N: usize = MAX_IOVECS> {
    extents: scatter::Vectors<'a, N>,
    header: &'a mut MaybeUninit<Header>,
}

pub trait Payload<'a>: Sealed {
    fn nonzero(&self) -> Option<transfer::NonZero>;
    fn prepare(self) -> Either<Value<&'a [u8]>, Message<'a>>;
}

impl<'a, const N: usize> Payload<'a> for Vectored<'a, N> {
    fn nonzero(&self) -> Option<transfer::NonZero> {
        self.bytes().nonzero()
    }

    fn prepare(self) -> Either<Value<&'a [u8]>, Message<'a>> {
        match self.contiguous() {
            Some(bytes) => Either::Left(bytes.into_prefix()),
            None => Either::Right(Message::from_vectors::<Backend, N>(
                self.header,
                self.extents,
            )),
        }
    }
}

impl<'a, const N: usize> Vectored<'a, N> {
    #[must_use]
    pub const fn bytes(&self) -> transfer::Len {
        transfer::Len::from_bound(self.extents.bytes())
    }

    pub fn contiguous(&self) -> Option<transfer::View<'a>> {
        Some(transfer::View::from_prefix(
            self.extents.contiguous()?.into(),
        ))
    }
}

impl<'a, const N: usize> buffer::raw::Chunks for Vectored<'a, N> {
    type Cursor<'data>
        = scatter::VectorCursor<'a, N>
    where
        Self: 'data;

    fn len(&self) -> usize {
        self.extents.len()
    }

    fn chunks(&self) -> Self::Cursor<'_> {
        self.extents.chunks()
    }
}

const _: () = {
    let state = size_of::<&[io::IoSlice<'_>]>() + 2 * size_of::<u32>();
    let align = align_of::<scatter::VectorCursor<'_, MAX_IOVECS>>();
    assert!(size_of::<scatter::VectorCursor<'_, MAX_IOVECS>>() == state.div_ceil(align) * align);
};
