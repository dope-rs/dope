use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::Chunk;
use o3::buffer::write::consume;
use std::marker;
use std::ops;
/// A retained cursor that exclusively borrows its `Io` until it is dropped.
#[must_use = "dropping a read lease discards unread bytes and returns receive credit"]
pub struct Lease<'io, 'w, 'd: 'w, W: wire::Spec + 'w> {
    cursor: Chunk<'w, 'd, W>,
    _io: marker::PhantomData<&'io mut ()>,
}

impl<'io, 'w, 'd: 'w, W: wire::Spec + 'w> Lease<'io, 'w, 'd, W> {
    pub(crate) fn new(cursor: Chunk<'w, 'd, W>) -> Self {
        Self {
            cursor,
            _io: marker::PhantomData,
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'w> ops::Deref for Lease<'_, 'w, 'd, W> {
    type Target = Chunk<'w, 'd, W>;

    fn deref(&self) -> &Self::Target {
        &self.cursor
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'w> consume::Consume for Lease<'_, 'w, 'd, W>
where
    Chunk<'w, 'd, W>: consume::Consume,
{
    fn remaining(&self) -> usize {
        self.cursor.remaining()
    }

    fn try_consume(&mut self, amount: usize) -> Result<(), consume::Error> {
        self.cursor.try_consume(amount)
    }

    fn consume_max(&mut self, max: usize) -> usize {
        self.cursor.consume_max(max)
    }
}
