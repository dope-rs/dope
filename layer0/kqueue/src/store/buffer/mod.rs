mod sealed;

use std::{marker, mem};

use dope_sys::memory::{self, buffer::Pool};
use o3::buffer::{
    self,
    pool::{self, owners, state},
};
use sealed::context::Context;

#[repr(transparent)]
pub struct ReceivePool<L> {
    inner: pool::Pool<state::Initialized>,
    layout: marker::PhantomData<fn() -> L>,
}

impl<L: memory::raw::Layout> Pool for ReceivePool<L> {
    type Layout = L;
    type Buffer = Buffer;
    type Context = Context<L>;

    fn try_new(layout: L) -> Result<(Self, Self::Context), pool::CreateError> {
        let entries = usize::from(layout.entries().get());
        let capacity = layout.capacity().get() as usize;
        let inner = pool::Pool::try_new(entries, capacity)?;
        Ok((
            Self {
                inner,
                layout: marker::PhantomData,
            },
            Context(layout),
        ))
    }

    fn take(&self) -> Option<Buffer> {
        self.inner.acquire().map(Buffer)
    }
}

/// Initialized storage issued only by an ABI-bounded receive pool.
#[repr(transparent)]
pub struct Buffer(pool::Span<owners::Plain, pool::Owned, state::Initialized>);

impl dope_sys::Buffer for Buffer {
    fn output(&mut self) -> buffer::raw::Output<'_> {
        buffer::raw::Output::from(&mut self.0)
    }

    fn len(&self) -> usize {
        self.0.len()
    }
}

const _: () = {
    assert!(
        mem::size_of::<Buffer>()
            == mem::size_of::<pool::Span<owners::Plain, pool::Owned, state::Initialized>>()
    );
    assert!(
        mem::align_of::<Buffer>()
            == mem::align_of::<pool::Span<owners::Plain, pool::Owned, state::Initialized>>()
    );
    assert!(
        mem::size_of::<Option<Buffer>>()
            == mem::size_of::<Option<pool::Span<owners::Plain, pool::Owned, state::Initialized>>>()
    );
};
