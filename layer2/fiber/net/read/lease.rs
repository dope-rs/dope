use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::Chunk;
use o3::buffer::storage::provided;
use o3::buffer::write::consume;
use std::marker;
use std::ops;
/// A retained cursor that exclusively borrows its `Io` until it is dropped.
#[must_use = "dropping a read lease discards unread bytes and returns receive credit"]
pub struct Lease<'io, 'w, 'd: 'w, W: wire::Spec + 'w> {
    cursor: Chunk<'w, 'd, W, provided::raw::Open>,
    _io: marker::PhantomData<&'io mut ()>,
}

impl<'io, 'w, 'd, W: wire::Spec + 'w> Lease<'io, 'w, 'd, W> {
    pub(crate) fn new(cursor: Chunk<'w, 'd, W, provided::raw::Open>) -> Self {
        Self {
            cursor,
            _io: marker::PhantomData,
        }
    }
}

impl<'w, 'd, W: wire::Spec + 'w> ops::Deref for Lease<'_, 'w, 'd, W> {
    type Target = Chunk<'w, 'd, W, provided::raw::Open>;

    fn deref(&self) -> &Self::Target {
        &self.cursor
    }
}

impl<W: wire::Spec> consume::Consume for Lease<'_, '_, '_, W> {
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
